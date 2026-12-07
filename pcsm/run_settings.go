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

// runSettings is what a run keeps from its start to its end: the target
// data-write concern, the namespace lists, the resolver built from them and
// from the namespace mapping, the collision resolution and the requested
// clone and repl tuning. Start admits them from the request (newRunSettings)
// and Recover decodes them from the checkpoint (checkpoint.settings);
// newComponents builds the run's components from them. The checkpoint stores
// the namespace lists and the mapping, never the resolver, which is the only
// holder of the mapping. pauseOnInitialSync is not one of them: the run
// clears it once it pauses.
type runSettings struct {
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

// newRunSettings admits the settings of a start request. A rule only a new
// run must pass belongs here, not in checkpoint.settings: a run restores,
// finalized or failed too, without passing such a rule again, and the start
// checks of the namespace mapping are such rules. The namespace lists are
// copied, and the resolver copies the mapping: the writer may install the run
// after the caller has stopped waiting.
func newRunSettings(opts *StartOptions) (runSettings, error) {
	wc, err := config.ParseTargetWriteConcern(opts.TargetWriteConcern)
	if err != nil {
		return runSettings{}, errors.Wrap(err, "start target write concern")
	}

	resolution, err := catalog.ParseCollisionResolution(string(opts.NSCollisionResolution))
	if err != nil {
		return runSettings{}, errors.Wrap(err, "start")
	}

	nsInclude := slices.Clone(opts.IncludeNamespaces)
	nsExclude := slices.Clone(opts.ExcludeNamespaces)

	resolver, err := sel.NewResolver(nsInclude, nsExclude, opts.NamespaceMapping, scopeOptions(resolution)...)
	if err != nil {
		return runSettings{}, errors.Wrap(err, "start")
	}

	s := runSettings{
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

// scopeOptions are the options of the scope of a run under resolution. Under
// a failing resolution a server temporary collection is in scope when its
// database has a selected collection: $out into a selected collection under
// an exact include renames it inside the scope instead of into it.
func scopeOptions(resolution catalog.CollisionResolution) []sel.ScopeOption {
	if resolution.Fails() {
		return []sel.ScopeOption{sel.WithServerTemporaryCollections()}
	}

	return nil
}

// settings decodes the settings the checkpointed run was started with. The
// write concern and the collision resolution are parsed as at start: their
// rules are the same for both. A checkpoint written before options were
// persisted restores auto tuning. A stored namespace mapping is checked for
// what makes it unsafe to route by, not for the rules of a start; one that
// cannot be read as written is an error, never a run without a mapping.
func (cp *checkpoint) settings() (runSettings, error) {
	wc, err := config.ParseTargetWriteConcern(cp.TargetWriteConcern)
	if err != nil {
		return runSettings{}, errors.Wrap(err, "recover target write concern")
	}

	resolution, err := catalog.ParseCollisionResolution(string(cp.NSCollisionResolution))
	if err != nil {
		return runSettings{}, errors.Wrap(err, "recover namespace collision resolution")
	}

	mapping, err := decodeNSMapping(cp.NSMapping)
	if err != nil {
		return runSettings{}, errors.Wrap(err, "recover namespace mapping")
	}

	resolver, err := sel.RestoreResolver(cp.NSInclude, cp.NSExclude, mapping, scopeOptions(resolution)...)
	if err != nil {
		return runSettings{}, errors.Wrap(err, "recover")
	}

	var tuning runOptions
	if cp.Options != nil {
		tuning = *cp.Options
	}

	return runSettings{
		writeConcern:          wc,
		nsInclude:             cp.NSInclude,
		nsExclude:             cp.NSExclude,
		resolver:              resolver,
		nsCollisionResolution: resolution,
		clone:                 tuning.cloneOptions(),
		repl:                  tuning.replOptions(),
	}, nil
}

// checkpoint returns a checkpoint of a run with these settings in state,
// without component progress. A majority write concern is not stored, and
// neither is the zero settings' nil one. It is the only writer of the
// namespace mapping, so every checkpoint of a mapped run holds it.
func (s *runSettings) checkpoint(state State, pauseOnInitialSync bool) *checkpoint {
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

// Keys of the checkpoint fields the run is routed by. A stored checkpoint
// must hold each at most once (see [unmarshalCheckpoint]).
const (
	nsMappingField = "nsMapping"
	catalogField   = "catalog"
)

// unmarshalCheckpoint reads a stored checkpoint. One that holds the namespace
// mapping or the catalog more than once is refused before anything is decoded
// from it: the driver keeps the last value of a repeated field, so the run
// would restore with whichever mapping or target database records came last.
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

	return errors.Wrap(bson.Unmarshal(data, cp), "unmarshal")
}

// decodeNSMapping reads the checkpoint value of a namespace mapping. An
// absent field is no mapping. A present one must be a document whose every
// value is a BSON string: it is read element by element, because decoding
// into a map reads null as no mapping and turns binary and symbol values
// into strings, and a mapping that is lost or altered sends the run's writes
// and drops to another database. A source database stored twice is refused
// for the same reason: a map would keep the target stored last.
func decodeNSMapping(stored bson.RawValue) (map[string]string, error) {
	mapping := make(map[string]string)
	if stored.IsZero() {
		return mapping, nil
	}

	doc, ok := stored.DocumentOK()
	if !ok {
		return nil, errors.New("not a document")
	}

	elems, err := doc.Elements()
	if err != nil {
		return nil, errors.Wrap(err, "read entries")
	}

	for _, elem := range elems {
		target, ok := elem.Value().StringValueOK()
		if !ok {
			return nil, errors.Errorf("entry %q is not a string", elem.Key())
		}

		if _, ok := mapping[elem.Key()]; ok {
			return nil, errors.Errorf("entry %q is repeated", elem.Key())
		}

		mapping[elem.Key()] = target
	}

	return mapping, nil
}
