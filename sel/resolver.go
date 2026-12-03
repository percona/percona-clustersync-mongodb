package sel

import (
	"maps"
	"slices"
	"strings"

	"github.com/percona/percona-clustersync-mongodb/config"
	"github.com/percona/percona-clustersync-mongodb/errors"
)

// maxDatabaseNameBytes is the longest database name MongoDB accepts.
const maxDatabaseNameBytes = 63

// The longest namespaces MongoDB accepts, database, dot and collection name
// together.
const (
	// MaxNamespaceBytes limits an unsharded collection or a view.
	MaxNamespaceBytes = 255
	// MaxShardedNamespaceBytes limits a sharded collection.
	MaxShardedNamespaceBytes = 235
)

const (
	// portableForbidden holds the characters no database name can contain on
	// any platform.
	portableForbidden = "\x00/\\. \"$"

	// admissionSourceForbidden adds the asterisk, which a mapping entry would
	// only hold as a mistaken wildcard.
	admissionSourceForbidden = portableForbidden + "*"

	// admissionTargetForbidden adds the characters a database name cannot
	// contain on Windows. A source on Linux can hold them, so a source key may
	// contain them; a target may not, because the target's platform is unknown
	// here.
	admissionTargetForbidden = admissionSourceForbidden + "<>:|?"
)

// Resolver performs namespace resolution for one run: whether a source
// namespace is selected, and which target database a source database is
// replicated into. It is stateless and never reads MongoDB.
//
// The zero value selects every namespace and maps no database.
type Resolver struct {
	include filterMap
	exclude filterMap
	// mapping is keyed by source database. It is nil when the run has no
	// mapping.
	mapping map[string]string
}

// mappingRules is the set of checks a constructor applies to a mapping.
type mappingRules struct {
	// sourceForbidden and targetForbidden list the characters a source key
	// and a target must not contain.
	sourceForbidden string
	targetForbidden string
	// selectedSources requires the filter to select every source key.
	selectedSources bool
}

// NewResolver admits the namespace filter and the namespace mapping of a new
// run. The mapping is keyed by source database.
//
// The checks run in this order, each over the source keys in sorted order,
// and the first failure is returned:
//
//   - the source key is one database name: 1 to 63 bytes, without NUL, slash,
//     backslash, dot, space, double quote, dollar sign or asterisk;
//   - the target is one database name on every platform: the same rule, and
//     none of less-than, greater-than, colon, vertical bar, question mark;
//   - the target is not admin, config, local or the PCSM database, ASCII case
//     ignored;
//   - no two source keys have the same target, ASCII case ignored;
//   - the filter selects the source database.
//
// An entry that maps a database to itself is accepted and changes nothing.
// A mapping is not refused because its target could also be selected as a
// source database: that mapping collision fails the run when it happens.
func NewResolver(include, exclude []string, mapping map[string]string) (Resolver, error) {
	r, err := makeResolver(include, exclude, mapping, mappingRules{
		sourceForbidden: admissionSourceForbidden,
		targetForbidden: admissionTargetForbidden,
		selectedSources: true,
	})
	if err != nil {
		return Resolver{}, errors.Wrap(err, "invalid namespace mapping")
	}

	return r, nil
}

// RestoreResolver rebuilds the resolver of a run from its checkpoint.
//
// It checks only what makes a stored mapping unsafe to route by: every source
// key and every target is one database name on every platform (1 to 63 bytes,
// without NUL, slash, backslash, dot, space, double quote or dollar sign), no
// target is a reserved database, and no two source keys have the same target.
// The rules only a new run must pass are not checked again, so every mapping
// [NewResolver] admits restores.
func RestoreResolver(include, exclude []string, mapping map[string]string) (Resolver, error) {
	r, err := makeResolver(include, exclude, mapping, mappingRules{
		sourceForbidden: portableForbidden,
		targetForbidden: portableForbidden,
	})
	if err != nil {
		return Resolver{}, errors.Wrap(err, "invalid stored namespace mapping")
	}

	return r, nil
}

// Selected reports whether the namespace filter selects the source namespace.
// It gives the verdict of [MakeFilter] for every input, the empty collection
// name included.
func (r Resolver) Selected(db, coll string) bool {
	return selects(r.include, r.exclude, db, coll)
}

// Target returns the target database a source database is replicated into:
// its mapping entry, or its own name when it is unmapped. It resolves one hop
// only, so sourceDB must be a source database, never an already resolved name.
func (r Resolver) Target(sourceDB string) string {
	target, ok := r.mapping[sourceDB]
	if !ok {
		return sourceDB
	}

	return target
}

// CheckTargetNamespace reports the target namespace of source namespace
// db.coll when it is longer than limit bytes. Only a mapped database can make
// a target namespace longer than its source namespace, which the source
// already holds, so an unmapped database always passes.
func (r Resolver) CheckTargetNamespace(db, coll string, limit int) error {
	target := r.Target(db)
	if target == db {
		return nil
	}

	if n := len(target) + 1 + len(coll); n > limit {
		return errors.Errorf("target namespace %q of source namespace %q is %d bytes long, the limit is %d",
			target+"."+coll, db+"."+coll, n, limit)
	}

	return nil
}

// Mapping returns a copy of the namespace mapping, keyed by source database.
// It is nil when the run has no mapping.
func (r Resolver) Mapping() map[string]string {
	return maps.Clone(r.mapping)
}

func makeResolver(include, exclude []string, mapping map[string]string, rules mappingRules) (Resolver, error) {
	r := Resolver{
		include: doMakeFilter(include),
		exclude: doMakeFilter(exclude),
	}

	if len(mapping) > 0 {
		r.mapping = maps.Clone(mapping)
	}

	err := r.checkMapping(rules)
	if err != nil {
		return Resolver{}, err
	}

	if len(include) > 0 || len(exclude) > 0 {
		logFilter(include, exclude)
	}

	return r, nil
}

// checkMapping runs the checks rules asks for, one check at a time over the
// source keys in sorted order, and returns the first failure.
func (r Resolver) checkMapping(rules mappingRules) error {
	sources := slices.Sorted(maps.Keys(r.mapping))

	for _, source := range sources {
		err := checkDatabaseName(source, rules.sourceForbidden)
		if err != nil {
			return errors.Wrapf(err, "source database %q", source)
		}
	}

	for _, source := range sources {
		target := r.mapping[source]

		err := checkDatabaseName(target, rules.targetForbidden)
		if err != nil {
			return errors.Wrapf(err, "target database %q of source database %q", target, source)
		}
	}

	for _, source := range sources {
		target := r.mapping[source]

		if isReservedDatabase(target) {
			return errors.Errorf("target database %q of source database %q: name is reserved", target, source)
		}
	}

	// users maps a target, ASCII lowercased, to the first source key using it.
	users := make(map[string]string, len(sources))

	for _, source := range sources {
		target := r.mapping[source]
		folded := asciiLower(target)

		other, used := users[folded]
		if !used {
			users[folded] = source

			continue
		}

		if otherTarget := r.mapping[other]; otherTarget != target {
			return errors.Errorf("source databases %q and %q resolve to target databases %q and %q, "+
				"which differ only in ASCII case", other, source, otherTarget, target)
		}

		return errors.Errorf("source databases %q and %q resolve to the same target database %q",
			other, source, target)
	}

	if !rules.selectedSources {
		return nil
	}

	for _, source := range sources {
		if !r.selectsDatabase(source) {
			return errors.Errorf("source database %q is not selected by the namespace filter", source)
		}
	}

	return nil
}

// selectsDatabase reports whether the filter selects the source database: an
// include list that names it, with at least one included collection left after
// exclusion.
//
// It is not the dispatcher's database-level question, Selected(db, ""), which
// asks about the database's own events: include "db.coll" selects db here and
// does not select its dropDatabase event there.
func (r Resolver) selectsDatabase(db string) bool {
	excluded, ok := r.exclude[db]
	if ok && len(excluded) == 0 {
		return false // the whole database is excluded
	}

	if len(r.include) == 0 {
		return true
	}

	included, ok := r.include[db]
	if !ok {
		return false
	}

	if len(included) == 0 {
		return true // the whole database is included
	}

	// A bare include "db" is listed here as the empty collection name.
	return slices.ContainsFunc(included, func(coll string) bool {
		return !slices.Contains(excluded, coll)
	})
}

// checkDatabaseName reports why name is not one database name: empty, longer
// than [maxDatabaseNameBytes], or holding one of the forbidden characters,
// which must all be ASCII.
func checkDatabaseName(name, forbidden string) error {
	if name == "" {
		return errors.New("name is empty")
	}

	if len(name) > maxDatabaseNameBytes {
		return errors.Errorf("name is %d bytes long, the limit is %d", len(name), maxDatabaseNameBytes)
	}

	if i := strings.IndexAny(name, forbidden); i >= 0 {
		return errors.Errorf("name contains forbidden character %q", rune(name[i]))
	}

	return nil
}

// isReservedDatabase reports whether a target names a database PCSM never
// replicates into, ASCII case ignored: the target server folds case on some
// platforms.
func isReservedDatabase(target string) bool {
	switch asciiLower(target) {
	case "admin", "config", "local", asciiLower(config.PCSMDatabase):
		return true
	}

	return false
}

// asciiLower lowercases the ASCII letters of s and leaves every other byte
// unchanged. Unicode case folding is not applied on purpose.
func asciiLower(s string) string {
	b := []byte(s)

	for i, c := range b {
		if 'A' <= c && c <= 'Z' {
			b[i] = c + ('a' - 'A')
		}
	}

	return string(b)
}
