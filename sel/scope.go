package sel

import (
	"regexp"
	"slices"
)

// Scope determines which source namespaces are eligible for replication in a
// migration. It is built once from the namespace filter and scope options,
// reads no cluster and does not map source names to target names.
type Scope struct {
	include filterMap
	exclude filterMap
	// temporaryInScope selects a server temporary collection unless explicitly
	// excluded, when its database can hold a selected collection.
	temporaryInScope bool
}

// ScopeOption configures a [Scope].
type ScopeOption func(*Scope)

// WithServerTemporaryCollections selects a server temporary collection, such
// as the one $out builds its result in, when its database can hold a selected
// collection and its generated name is not explicitly excluded. The
// failing collision resolutions use it: a temporary collection renamed onto a
// selected name is then a rename inside the scope, not one into it.
func WithServerTemporaryCollections() ScopeOption {
	return func(s *Scope) {
		s.temporaryInScope = true
	}
}

// NewScope builds a scope from the namespace filter and scope options.
func NewScope(include, exclude []string, opts ...ScopeOption) *Scope {
	s := &Scope{
		include: doMakeFilter(include),
		exclude: doMakeFilter(exclude),
	}

	if len(include) != 0 || len(exclude) != 0 {
		logFilter(include, exclude)
	}

	for _, opt := range opts {
		opt(s)
	}

	return s
}

// AllowAll is the scope of a migration without a namespace filter.
func AllowAll() *Scope {
	return NewScope(nil, nil)
}

// Selected reports whether source collection db.coll is in scope. An
// explicit exclusion always wins: a collection named like a server temporary
// one may be the application's own.
func (s *Scope) Selected(db, coll string) bool {
	if s.temporaryInScope && IsServerTemporary(coll) && !s.exclude.Has(db, coll) {
		return s.HasSelectedCollection(db)
	}

	return selects(s.include, s.exclude, db, coll)
}

// DatabaseSelected reports whether a database-level event of db, a source
// dropDatabase, is selected. It asks the namespace lists with an empty
// collection name, so db.* and an exact db select the database while a
// collection-level include such as db.orders does not.
func (s *Scope) DatabaseSelected(db string) bool {
	return selects(s.include, s.exclude, db, "")
}

// HasSelectedCollection reports whether db can hold a selected collection:
// it is not excluded as a whole and, with an include list, the list names it
// or a collection of it the exclusions leave.
func (s *Scope) HasSelectedCollection(db string) bool {
	if list, ok := s.exclude[db]; ok && len(list) == 0 {
		return false
	}

	if len(s.include) == 0 {
		return true
	}

	list, ok := s.include[db]
	if !ok {
		return false
	}

	return len(list) == 0 || slices.ContainsFunc(list, func(coll string) bool { return !s.exclude.Has(db, coll) })
}

// RenameKind is how a source rename relates to the migration's scope.
type RenameKind int

const (
	// RenameInside renames a selected collection to a selected name.
	RenameInside RenameKind = iota
	// RenameOutside renames an unselected collection to an unselected name.
	RenameOutside
	// RenameOutOfScope renames a selected collection to an unselected name.
	RenameOutOfScope
	// RenameIntoScope renames an unselected collection to a selected name.
	RenameIntoScope
)

func (k RenameKind) String() string {
	switch k {
	case RenameInside:
		return "inside the scope"
	case RenameOutside:
		return "outside the scope"
	case RenameOutOfScope:
		return "out of scope"
	case RenameIntoScope:
		return "into scope"
	}

	return "unknown rename kind"
}

// Rename classifies the rename of fromDB.from to toDB.to.
func (s *Scope) Rename(fromDB, from, toDB, to string) RenameKind {
	oldSelected := s.Selected(fromDB, from)
	newSelected := s.Selected(toDB, to)

	switch {
	case oldSelected && newSelected:
		return RenameInside
	case oldSelected:
		return RenameOutOfScope
	case newSelected:
		return RenameIntoScope
	default:
		return RenameOutside
	}
}

// serverTemporaryNames match the collections a source server creates under a
// generated name and renames into place: $out and mapReduce's replace output
// (tmp.agg_out.<UUID>), convertToCapped (tmp<5>.convertToCapped.<coll>) and a
// rename across databases (tmp<5>.renameCollection).
//
//nolint:gochecknoglobals // compiled once; read-only.
var serverTemporaryNames = regexp.MustCompile(
	`^(tmp\.agg_out\.[0-9A-Fa-f-]+|tmp[0-9A-Za-z]{5}\.convertToCapped\..+|tmp[0-9A-Za-z]{5}\.renameCollection)$`,
)

// IsServerTemporary reports whether coll is a name a source server generates
// for a server temporary collection.
func IsServerTemporary(coll string) bool {
	return serverTemporaryNames.MatchString(coll)
}
