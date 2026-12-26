package pcsm

import (
	"fmt"
	"maps"
	"slices"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"

	"github.com/percona/percona-clustersync-mongodb/config"
	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/pcsm/clone"
	"github.com/percona/percona-clustersync-mongodb/pcsm/repl"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

// migrationSettings is what a migration keeps from its start to its end: the target
// data-write concern, the namespace lists, the resolver built from them and
// from the namespace mapping, the collision resolution and the requested
// clone and repl tuning. Start admits them from the request (newMigrationSettings)
// and Recover decodes them from the checkpoint (checkpoint.settings);
// newComponents builds the migration's components from them. The checkpoint stores
// the namespace lists and the mapping, never the resolver, which is the only
// holder of the mapping. pauseOnInitialSync is not one of them: the migration
// clears it once it pauses.
type migrationSettings struct {
	writeConcern          *writeconcern.WriteConcern
	nsInclude             []string
	nsExclude             []string
	resolver              sel.Resolver
	nsCollisionResolution catalog.CollisionResolution
	// clone and repl are the tuning as requested, without a write concern.
	// Zero values stay auto, so a checkpoint never pins the values resolved
	// for one host.
	clone clone.Options
	repl  repl.Options
}

// newMigrationSettings admits the settings of a start request. A rule only a new
// migration must pass belongs here, not in checkpoint.settings: a migration restores,
// finalized or failed too, without passing such a rule again, and the start
// checks of the namespace mapping are such rules. The namespace lists are
// copied, and the resolver copies the mapping: the writer may install the migration
// after the caller has stopped waiting.
func newMigrationSettings(opts *StartOptions) (migrationSettings, error) {
	wc, err := config.ParseTargetWriteConcern(opts.TargetWriteConcern)
	if err != nil {
		return migrationSettings{}, errors.Wrap(err, "start target write concern")
	}

	resolution, err := catalog.ParseCollisionResolution(string(opts.NSCollisionResolution))
	if err != nil {
		return migrationSettings{}, errors.Wrap(err, "start")
	}

	nsInclude := slices.Clone(opts.IncludeNamespaces)
	nsExclude := slices.Clone(opts.ExcludeNamespaces)

	resolver, err := sel.NewResolver(nsInclude, nsExclude, opts.NamespaceMapping, scopeOptions(resolution)...)
	if err != nil {
		return migrationSettings{}, errors.Wrap(err, "start")
	}

	s := migrationSettings{
		writeConcern:          wc,
		nsInclude:             nsInclude,
		nsExclude:             nsExclude,
		resolver:              resolver,
		nsCollisionResolution: resolution,
		clone:                 opts.Clone,
		repl:                  opts.Repl,
	}
	// The components take writeConcern, and a checkpoint never stores these.
	s.clone.WriteConcern = nil
	s.repl.WriteConcern = nil

	return s, nil
}

// settings decodes the settings the checkpointed migration was started with. The
// write concern and the collision resolution are parsed as at start: their
// rules are the same for both. A checkpoint written before options were
// persisted restores auto tuning. A stored namespace mapping is checked for
// what makes it unsafe to route by, not for the rules of a start; one that
// cannot be read as written is an error, never a migration without a mapping.
func (cp *checkpoint) settings() (migrationSettings, error) {
	wc, err := config.ParseTargetWriteConcern(cp.TargetWriteConcern)
	if err != nil {
		return migrationSettings{}, errors.Wrap(err, "recover target write concern")
	}

	resolution, err := catalog.ParseCollisionResolution(string(cp.NSCollisionResolution))
	if err != nil {
		return migrationSettings{}, errors.Wrap(err, "recover namespace collision resolution")
	}

	mapping, err := decodeNSMapping(cp.NSMapping)
	if err != nil {
		return migrationSettings{}, errors.Wrap(err, "recover namespace mapping")
	}

	resolver, err := sel.RestoreResolver(cp.NSInclude, cp.NSExclude, mapping, scopeOptions(resolution)...)
	if err != nil {
		return migrationSettings{}, errors.Wrap(err, "recover")
	}

	var tuning migrationOptions
	if cp.Options != nil {
		tuning = *cp.Options
	}

	return migrationSettings{
		writeConcern:          wc,
		nsInclude:             cp.NSInclude,
		nsExclude:             cp.NSExclude,
		resolver:              resolver,
		nsCollisionResolution: resolution,
		clone:                 tuning.cloneOptions(),
		repl:                  tuning.replOptions(),
	}, nil
}

// decodeNSMapping reads the checkpoint value of a namespace mapping, as it
// was written or not at all (see [mdb.DecodeStringMap]). An absent field is
// no mapping, an empty map. A present one must be a document of strings that
// holds each source database once: a mapping that is lost or altered sends
// the migration's writes and drops to another database.
func decodeNSMapping(stored bson.RawValue) (map[string]string, error) {
	mapping, err := mdb.DecodeStringMap(stored)
	if err != nil {
		return nil, err //nolint:wrapcheck // The caller names the field.
	}

	if mapping == nil {
		mapping = make(map[string]string)
	}

	return mapping, nil
}

// checkpoint returns a checkpoint of a migration with these settings in state,
// without component progress. A majority write concern is not stored, and
// neither is the zero settings' nil one. It is the only writer of the
// namespace mapping, so every checkpoint of a mapped migration holds it.
func (s *migrationSettings) checkpoint(state State, pauseOnInitialSync bool) *checkpoint {
	cp := &checkpoint{
		NSInclude:             s.nsInclude,
		NSExclude:             s.nsExclude,
		NSMapping:             encodeNSMapping(s.resolver.Mapping()),
		NSCollisionResolution: s.nsCollisionResolution,
		Options:               newRunOptions(pauseOnInitialSync, &s.clone, &s.repl),
		State:                 state,
	}
	if s.writeConcern != nil && s.writeConcern.W != "majority" {
		cp.TargetWriteConcern = fmt.Sprint(s.writeConcern.W)
	}

	return cp
}

// encodeNSMapping returns the checkpoint value of a namespace mapping: a
// document of source database to target database, in sorted order, or the
// zero value, which the checkpoint omits, when there is no mapping. The names
// come from a resolver, so none holds the NUL a BSON key cannot.
func encodeNSMapping(mapping map[string]string) bson.RawValue {
	if len(mapping) == 0 {
		return bson.RawValue{}
	}

	doc := bsoncore.NewDocumentBuilder()
	for _, source := range slices.Sorted(maps.Keys(mapping)) {
		doc.AppendString(source, mapping[source])
	}

	return bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: doc.Build()}
}

// Keys of the checkpoint fields the migration is routed by. A stored checkpoint
// must hold each at most once (see [unmarshalCheckpoint]).
const (
	nsMappingField = "nsMapping"
	catalogField   = "catalog"
)

// unmarshalCheckpoint reads a stored checkpoint. One that holds the namespace
// mapping or the catalog more than once is refused before anything is decoded
// from it: the driver keeps the last value of a repeated field, so the migration
// would restore with whichever mapping or target database claims came last.
// A field is repeated under every key the driver reads into it, which for the
// catalog includes "Catalog" (see [mdb.RepeatedStructField]). No writer
// stores such a checkpoint.
func unmarshalCheckpoint(data []byte, cp *checkpoint) error {
	repeated, err := mdb.RepeatedStructField(data, nsMappingField, catalogField)
	if err != nil {
		return errors.Wrap(err, "unmarshal")
	}

	if repeated != "" {
		return errors.Errorf("recover: field %q is repeated", repeated)
	}

	err = bson.Unmarshal(data, cp)

	return errors.Wrap(err, "unmarshal")
}

// scopeOptions are the options of the scope of a migration under resolution. Under
// a failing resolution a server temporary collection is in scope when its
// database can hold a selected collection, unless its name is explicitly
// excluded: $out into a selected collection under an exact include renames it
// inside the scope instead of into it.
func scopeOptions(resolution catalog.CollisionResolution) []sel.ScopeOption {
	if resolution.Fails() {
		return []sel.ScopeOption{sel.WithServerTemporaryCollections()}
	}

	return nil
}
