// Package catalog manages the MongoDB catalog for the target cluster.
// It handles collection and index creation, modification, and tracking.
package catalog

import (
	"cmp"
	"context"
	"encoding/hex"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
	"golang.org/x/sync/errgroup"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/log"
	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

// ErrTimeseriesUnsupported is returned when a timeseries collection is encountered.
var ErrTimeseriesUnsupported = errors.New("timeseries is not supported")

// IDIndex is the name of the "_id" index.
const IDIndex = "_id_"

const (
	majorityWriteConcern = "majority"
	writeConcernOption   = "writeConcern"
	createCommand        = "create"
	collectionUUIDOption = "collectionUUID"
	pipelineOption       = "pipeline"
	inOperator           = "$in"
	// SystemPrefix is the prefix for system collections.
	SystemPrefix = "system."
	// TimeseriesPrefix is the prefix for timeseries buckets.
	TimeseriesPrefix = "system.buckets."
)

// Namespace is the namespace (database and/or collection) affected by the event.
type Namespace struct {
	// Database is the name of the database where the event occurred.
	Database string `bson:"db"`

	// Collection is the name of the collection where the event occurred.
	Collection string `bson:"coll"`

	// Sharded indicates whether the collection is sharded.
	Sharded bool

	// ShardKey is the shard key used for the collection.
	ShardKey bson.D

	// Capped indicates whether the collection is capped.
	Capped bool
}

// String returns the string representation of the namespace.
func (ns Namespace) String() string {
	var rv string

	if ns.Collection != "" {
		rv = ns.Database + "." + ns.Collection
	} else {
		rv = ns.Database
	}

	return rv
}

// ParseNamespace parses a namespace string into a Namespace struct.
func ParseNamespace(ns string) (Namespace, error) {
	db, coll, ok := strings.Cut(ns, ".")
	if !ok {
		return Namespace{}, errors.Errorf("invalid namespace %q", ns)
	}

	return Namespace{
		Database:   db,
		Collection: coll,
	}, nil
}

// UUIDMap is mapping of hex string of a collection UUID to its namespace.
type UUIDMap map[string]Namespace

// CreateCollectionOptions represents the options that can be used to create a collection.
type CreateCollectionOptions struct {
	// ClusteredIndex is the clustered index for the collection.
	ClusteredIndex bson.D `bson:"clusteredIndex,omitempty"`

	// Capped  is if the collection is capped.
	Capped *bool `bson:"capped,omitempty"`
	// Size is the maximum size, in bytes, for a capped collection.
	Size *int64 `bson:"size,omitempty"`
	// Max is the maximum number of documents allowed in a capped collection.
	Max *int32 `bson:"max,omitempty"`

	// ViewOn is the source collection or view for a view.
	ViewOn string `bson:"viewOn,omitempty"`
	// Pipeline is the aggregation pipeline for a view.
	Pipeline bson.A `bson:"pipeline,omitempty"`

	// Collation is the collation options for the collection.
	Collation bson.Raw `bson:"collation,omitempty"`

	ChangeStreamPreAndPostImages *struct {
		Enabled bool `bson:"enabled"`
	} `bson:"changeStreamPreAndPostImages,omitempty"`

	Validator        *bson.Raw `bson:"validator,omitempty"`
	ValidationLevel  *string   `bson:"validationLevel,omitempty"`
	ValidationAction *string   `bson:"validationAction,omitempty"`

	// StorageEngine is the storage engine options for the collection.
	StorageEngine bson.Raw `bson:"storageEngine,omitempty"`
	// IndexOptionDefaults is the default options for indexes on the collection.
	IndexOptionDefaults bson.Raw `bson:"indexOptionDefaults,omitempty"`
}

// ModifyIndexOption represents options for modifying an index in MongoDB.
type ModifyIndexOption struct {
	// Name is the name of the index.
	Name string `bson:"name"`
	// Hidden indicates whether the index is hidden.
	Hidden *bool `bson:"hidden,omitempty"`
	// Unique indicates whether the index enforces a unique constraint.
	Unique *bool `bson:"unique,omitempty"`
	// PrepareUnique indicates whether the index is being prepared to enforce a unique constraint.
	PrepareUnique *bool `bson:"prepareUnique,omitempty"`
	// ExpireAfterSeconds specifies the time to live for documents in the collection.
	ExpireAfterSeconds *int64 `bson:"expireAfterSeconds,omitempty"`
}

// BaseCatalog defines the shared collection-level operations used by clone and repl packages.
type BaseCatalog interface {
	CollectionExists(db, coll string) bool
	CollectionUUID(db, coll string) (*bson.Binary, bool)
	DropCollection(ctx context.Context, db, coll string) error
	CreateCollection(ctx context.Context, db, coll string, opts *CreateCollectionOptions) error
	CreateIndexes(ctx context.Context, db, coll string, indexes []*mdb.IndexSpecification) error
	ShardCollection(ctx context.Context, db, coll string, shardKey bson.D, unique bool) error
	SetCollectionUUID(ctx context.Context, db, coll string, uuid *bson.Binary)
}

var _ BaseCatalog = (*Catalog)(nil)

// Catalog manages the MongoDB catalog.
type Catalog struct {
	lock       sync.RWMutex
	source     *mongo.Client
	target     *mongo.Client
	sourceVer  mdb.ServerVersion
	resolution CollisionResolution
	// resolver is the migration's namespace resolver.
	resolver sel.Resolver
	// policy is what resolution does before the migration acts on the target, and
	// port is how it reads and drops target databases itself.
	policy collisionPolicy
	port   targetPort
	// Databases holds the migration's collection entries, keyed by source database.
	Databases map[string]databaseCatalog
	// targetDBs maps each claimed target database to its source database.
	// Unlike Databases, which is keyed by source database, it keeps a claim
	// without collections. It does not describe target occupancy.
	targetDBs targetClaims
	// targetColls claims, under failColls, each target collection or view
	// the migration created, by its target namespace db.coll: the target UUID it
	// read right after the create, or the view's definition.
	targetColls map[string]CollectionClaim
	// unreadCreates are target namespaces this process created under
	// failColls without reading their UUID back; never checkpointed.
	unreadCreates map[string]struct{}
	// claimSaver saves a checkpoint of the migration; see [Catalog.SetClaimSaver].
	claimSaver func(ctx context.Context) error
}

type databaseCatalog struct {
	Collections map[string]collectionCatalog
}

type collectionCatalog struct {
	AddedAt  bson.Timestamp
	UUID     *bson.Binary
	Indexes  []indexCatalogEntry
	Sharded  bool
	ShardKey bson.D
	Capped   bool
}

type indexCatalogEntry struct {
	*mdb.IndexSpecification

	Incomplete   bool `bson:"incomplete"`
	Failed       bool `bson:"failed"`
	Inconsistent bool `bson:"inconsistent"`
}

func (i indexCatalogEntry) Unsuccessful() bool {
	return i.Failed || i.Incomplete || i.Inconsistent
}

// NewCatalog creates a new Catalog.
func NewCatalog(
	source, target *mongo.Client,
	sourceVer mdb.ServerVersion,
	resolution CollisionResolution,
	resolver sel.Resolver,
) *Catalog {
	return &Catalog{
		source:      source,
		target:      target,
		sourceVer:   sourceVer,
		resolution:  resolution,
		resolver:    resolver,
		policy:      policyFor(resolution),
		port:        newMongoTarget(target),
		Databases:   make(map[string]databaseCatalog),
		targetDBs:   make(targetClaims),
		targetColls: make(map[string]CollectionClaim),
	}
}

// Checkpoint is the checkpoint data for the catalog as part of the recovery mechanism.
type Checkpoint struct {
	Catalog map[string]databaseCatalog `bson:"catalog"`
	// TargetDatabases maps each claimed target database to its source database.
	TargetDatabases map[string]string `bson:"targetDatabases,omitempty"`
	// TargetCollections holds a failColls migration's collection and view claims,
	// keyed by their target namespace db.coll.
	TargetCollections map[string]CollectionClaim `bson:"targetCollections,omitempty"`
}

// checkpointDoc is [Checkpoint] as it is read. It has every field of
// Checkpoint under the same key; TargetDatabases is kept raw for
// [mdb.DecodeStringMap].
type checkpointDoc struct {
	Catalog           map[string]databaseCatalog `bson:"catalog"`
	TargetDatabases   bson.RawValue              `bson:"targetDatabases"`
	TargetCollections map[string]CollectionClaim `bson:"targetCollections"`
}

// Keys of [Checkpoint.Catalog], [Checkpoint.TargetDatabases] and
// [Checkpoint.TargetCollections]. A stored checkpoint must hold each at most
// once (see [Checkpoint.UnmarshalBSONValue]).
const (
	catalogField           = "catalog"
	targetDatabasesField   = "targetDatabases"
	targetCollectionsField = "targetCollections"
)

// UnmarshalBSONValue reads a checkpoint. The rules it is read by are those of
// stored migration state in mdb; the fields they apply to are named here.
//
// A checkpoint that holds the entries or the claims more than once is
// refused before anything is decoded from it: the driver would otherwise
// combine the values of a repeated field or replace one with another, so the
// migration would restore with a mix of them or with whichever came last. A field
// is repeated under every key the driver reads into it, which for the entries
// includes "Catalog" (see [mdb.RepeatedStructField]).
//
// The target database claims are read as they were written or not at all
// (see [mdb.DecodeStringMap]): an absent field is no claims, and a present
// one must be a document of strings that holds each target database once. A
// claim that is lost lets the migration meet its own target database as an
// occupied one, and drop it under [CollisionDropDatabases], and a map would
// keep the source database stored last.
func (cp *Checkpoint) UnmarshalBSONValue(typ byte, data []byte) error {
	// The driver reports type zero for a document that is not a value of
	// another one, as when a checkpoint is unmarshaled on its own.
	if t := bson.Type(typ); t != bson.TypeEmbeddedDocument && t != 0 {
		return errors.Errorf("catalog checkpoint: not a document but %s", t)
	}

	repeated, err := mdb.RepeatedStructField(data, targetDatabasesField, targetCollectionsField, catalogField)
	if err != nil {
		return errors.Wrap(err, "catalog checkpoint")
	}

	if repeated != "" {
		return errors.Errorf("catalog checkpoint: field %q is repeated", repeated)
	}

	var stored checkpointDoc

	err = bson.Unmarshal(data, &stored)
	if err != nil {
		return err //nolint:wrapcheck // The driver's error has the path of the field.
	}

	records, err := mdb.DecodeStringMap(stored.TargetDatabases)
	if err != nil {
		return errors.Wrap(err, "target databases")
	}

	cp.Catalog = stored.Catalog
	cp.TargetDatabases = records
	cp.TargetCollections = stored.TargetCollections

	return nil
}

// LockWrite takes the read lock to prevent catalog mutations while a checkpoint
// reads the maps, including during BSON marshaling.
func (c *Catalog) LockWrite() {
	c.lock.RLock()
}

// UnlockWrite releases the checkpoint's read lock and allows catalog mutations.
func (c *Catalog) UnlockWrite() {
	c.lock.RUnlock()
}

// Checkpoint returns [Checkpoint] as a part of recovery mechanism.
//
// The [Catalog.LockWrite] must be called before the function is called and
// [Catalog.UnlockWrite] must be called only after the returned maps are no
// longer being read, including during BSON marshaling.
func (c *Catalog) Checkpoint() *Checkpoint {
	// do not call [sync.RWMutex.RLock] to avoid deadlock through recursive read-locking
	// that may happen during clone or change replication
	if len(c.Databases) == 0 && len(c.targetDBs) == 0 && len(c.targetColls) == 0 {
		return nil
	}

	return &Checkpoint{Catalog: c.Databases, TargetDatabases: c.targetDBs, TargetCollections: c.targetColls}
}

// Recover restores the catalog from a checkpoint. It installs nothing from a
// checkpoint that holds a collection claim without a guard (see
// [checkCollectionClaims]) or that contradicts the migration's resolver (see
// [Catalog.checkClaims]).
func (c *Catalog) Recover(cp *Checkpoint) error {
	c.lock.Lock()
	defer c.lock.Unlock()

	if len(c.Databases) != 0 || len(c.targetDBs) != 0 || len(c.targetColls) != 0 {
		return errors.New("cannot restore")
	}

	err := checkCollectionClaims(cp.TargetCollections)
	if err != nil {
		return err
	}

	err = c.checkClaims(cp)
	if err != nil {
		return err
	}

	if cp.Catalog != nil {
		c.Databases = cp.Catalog
	}

	if cp.TargetDatabases != nil {
		c.targetDBs = cp.TargetDatabases
	}

	if cp.TargetCollections != nil {
		c.targetColls = cp.TargetCollections
	}

	return nil
}

// checkCollectionClaims refuses stored failColls claims a migration never writes:
// a key that isn't db.coll, or a claim without exactly one guard. Restoring
// one would let a destructive command go out unguarded.
func checkCollectionClaims(records map[string]CollectionClaim) error {
	for key, rec := range records {
		db, coll, ok := strings.Cut(key, ".")
		if !ok || db == "" || coll == "" {
			return errors.Errorf("target collection claim %q: not a db.coll name", key)
		}

		if !rec.identified() {
			return errors.Errorf("target collection claim %q: no collection UUID or view definition to guard it", key)
		}
	}

	return nil
}

// checkClaims checks the target database claims of a checkpoint against the
// migration's resolver, claims and entries in sorted order, and returns the first
// contradiction:
//
//   - a claim on a target database for a source database that does not
//     resolve to it: the checkpoint belongs to another namespace mapping;
//   - when the migration has a namespace mapping, an entry of a source database
//     that holds a collection while its target database is not claimed for
//     it. A mapped migration claims a target database before its first write into
//     it, so the claim is lost, and without it the migration would meet its own
//     target database as one it never used.
//
// A claim without collections is sound: the claim outlives the entry. So
// is, in a migration without a mapping, an entry without a claim: a checkpoint
// written before the claims existed holds such entries.
func (c *Catalog) checkClaims(cp *Checkpoint) error {
	records := targetClaims(cp.TargetDatabases)

	for _, target := range slices.Sorted(maps.Keys(records)) {
		source := records[target]

		resolved := c.targetDatabase(source)
		if resolved != target {
			return errors.Errorf("target database %q is claimed for source database %q, which resolves to %q",
				target, source, resolved)
		}
	}

	if len(c.resolver.Mapping()) == 0 {
		return nil
	}

	for _, source := range slices.Sorted(maps.Keys(cp.Catalog)) {
		if len(cp.Catalog[source].Collections) == 0 {
			continue
		}

		p := c.pair(source)

		switch records.class(p) {
		case claimSame:
		case claimNone:
			return errors.Errorf("source database %q has collections, but its target database %q is not claimed",
				p.source, p.target)
		case claimOther:
			return errors.Errorf("source database %q has collections, but its target database %q is claimed "+
				"for source database %q", p.source, p.target, records[p.target])
		}
	}

	return nil
}

// CreateCollection creates a collection in the target MongoDB.
func (c *Catalog) CreateCollection(
	ctx context.Context,
	db string,
	coll string,
	opts *CreateCollectionOptions,
) error {
	if strings.HasPrefix(opts.ViewOn, TimeseriesPrefix) {
		return errors.New("timeseries is not supported: " + db + "." + coll)
	}

	if opts.ViewOn != "" {
		return c.doCreateView(ctx, db, coll, opts)
	}

	return c.doCreateCollection(ctx, db, coll, opts)
}

// doCreateView creates a new view in the target MongoDB.
func (c *Catalog) doCreateView(
	ctx context.Context,
	db string,
	view string,
	opts *CreateCollectionOptions,
) error {
	cmd := bson.D{
		{createCommand, view},
		{writeConcernOption, bson.D{{"w", majorityWriteConcern}}},
		{"viewOn", opts.ViewOn},
		{pipelineOption, opts.Pipeline},
	}

	if opts.Collation != nil {
		cmd = append(cmd, bson.E{"collation", opts.Collation})
	}

	ns := Namespace{Database: db, Collection: view}
	if c.ownsCollections() {
		_, err := c.createOwned(ctx, ns, cmd[2:])
		if err != nil {
			return err
		}

		log.Ctx(ctx).Debugf("Created view %s.%s", db, view)

		return nil
	}

	create := func(ctx context.Context, targets []*mongo.Database) error {
		err := targets[0].RunCommand(ctx, cmd).Err()

		return errors.Wrapf(err, "create view %s.%s", db, view)
	}

	err := c.runAdmitted(ctx, []Namespace{ns}, create)
	if err != nil && (IsTargetDatabaseError(err) || !mdb.IsNamespaceExists(err)) {
		return err
	}

	log.Ctx(ctx).Debugf("Created view %s.%s", db, view)

	return nil
}

// doCreateCollection creates a new collection in the target MongoDB.
func (c *Catalog) doCreateCollection(
	ctx context.Context,
	db string,
	coll string,
	opts *CreateCollectionOptions,
) error {
	options := createCollectionOptions(opts)
	ns := Namespace{Database: db, Collection: coll}
	if c.ownsCollections() {
		_, err := c.createOwned(ctx, ns, options)
		if err != nil {
			return err
		}
	} else {
		cmd := append(bson.D{
			{createCommand, coll},
			{writeConcernOption, bson.D{{"w", majorityWriteConcern}}},
		}, options...)

		create := func(ctx context.Context, targets []*mongo.Database) error {
			err := targets[0].RunCommand(ctx, cmd).Err()

			return errors.Wrapf(err, "create collection %s.%s", db, coll)
		}

		err := c.runAdmitted(ctx, []Namespace{ns}, create)
		if err != nil && (IsTargetDatabaseError(err) || !mdb.IsNamespaceExists(err)) {
			return err
		}
	}

	log.Ctx(ctx).Debugf("Created collection %s.%s", db, coll)

	c.lock.Lock()
	c.addCollectionToCatalog(ctx, db, coll, opts.Capped != nil && *opts.Capped)
	c.lock.Unlock()

	return nil
}

// createCollectionOptions returns the options of the create command that are set
// in opts.
func createCollectionOptions(opts *CreateCollectionOptions) bson.D {
	var options bson.D

	add := func(name string, isSet bool, value any) {
		if isSet {
			options = append(options, bson.E{name, value})
		}
	}

	capped := opts.Capped != nil

	add("clusteredIndex", opts.ClusteredIndex != nil, opts.ClusteredIndex)
	add("capped", capped, opts.Capped)
	add("size", capped && opts.Size != nil, opts.Size)
	add("max", capped && opts.Max != nil, opts.Max)
	add("collation", opts.Collation != nil, opts.Collation)
	add("changeStreamPreAndPostImages",
		opts.ChangeStreamPreAndPostImages != nil, opts.ChangeStreamPreAndPostImages)
	add("validator", opts.Validator != nil, opts.Validator)
	add("validationLevel", opts.ValidationLevel != nil, opts.ValidationLevel)
	add("validationAction", opts.ValidationAction != nil, opts.ValidationAction)
	add("storageEngine", opts.StorageEngine != nil, opts.StorageEngine)
	add("indexOptionDefaults", opts.IndexOptionDefaults != nil, opts.IndexOptionDefaults)

	return options
}

// DropCollection drops a collection in the target MongoDB. Under failColls
// it drops only a claimed collection or view, with its guard, and an
// unclaimed name must be absent.
func (c *Catalog) DropCollection(ctx context.Context, db, coll string) error {
	ns := Namespace{Database: db, Collection: coll}
	if c.ownsCollections() {
		err := c.dropOwned(ctx, ns)
		if err != nil {
			return err
		}

		log.Ctx(ctx).Debugf("Dropped collection %s.%s", db, coll)

		return nil
	}

	drop := func(ctx context.Context, targets []*mongo.Database) error {
		err := targets[0].Collection(coll).Drop(ctx)

		return errors.Wrapf(err, "drop collection %s.%s", db, coll)
	}

	err := c.runAdmitted(ctx, []Namespace{ns}, drop)
	if err != nil {
		return err
	}

	log.Ctx(ctx).Debugf("Dropped collection %s.%s", db, coll)

	c.lock.Lock()
	c.deleteCollectionFromCatalog(ctx, db, coll)
	c.lock.Unlock()

	return nil
}

// dropDatabaseCollections drops every collection of the target database of p
// and removes the catalog entry of its source database. It does not ask
// whose the target database is: its caller, [Catalog.ApplySourceDropDatabase],
// has decided that by the claims.
func (c *Catalog) dropDatabaseCollections(ctx context.Context, p databasePair) error {
	lg := log.Ctx(ctx)

	colls, err := mdb.ListCollectionNames(ctx, c.target, p.target)
	if err != nil {
		return errors.Wrap(err, "list collection names")
	}

	target := c.targetHandle(p)
	eg, grpCtx := errgroup.WithContext(ctx)

	for _, coll := range colls {
		eg.Go(func() error {
			drop := func(ctx context.Context) error {
				dropErr := target.Collection(coll).Drop(ctx)

				return errors.Wrapf(dropErr, "drop namespace %s.%s", p.target, coll)
			}

			//nolint:forbidigo // Legacy source database drops do not acquire a database claim.
			dropErr := mdb.RunWithRetry(grpCtx, drop, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)
			if dropErr != nil {
				return dropErr //nolint:wrapcheck // The send closure wraps the command error.
			}

			lg.Debugf("Dropped collection %s.%s", p.target, coll)

			return nil
		})
	}

	err = eg.Wait()
	if err != nil {
		// The entries stay: a retry or a replay must still know the
		// collections that were not dropped.
		return err //nolint:wrapcheck // The send closure wraps the command error.
	}

	lg.Debugf("Dropped database %s", p.target)

	c.deleteDatabaseFromCatalog(ctx, p.source)

	return nil
}

func (c *Catalog) deleteDatabaseFromCatalog(ctx context.Context, db string) {
	c.lock.Lock()
	defer c.lock.Unlock()

	delete(c.Databases, db)
	log.Ctx(ctx).Debugf("Database deleted from catalog %s", db)
}

// CreateIndexes creates indexes in the target MongoDB.
func (c *Catalog) CreateIndexes(
	ctx context.Context,
	db string,
	coll string,
	indexes []*mdb.IndexSpecification,
) error {
	lg := log.Ctx(ctx)

	if len(indexes) == 0 {
		lg.Error(nil, "No indexes to create")

		return nil
	}

	idxs := make([]*mdb.IndexSpecification, 0, len(indexes))

	for _, index := range indexes {
		if index.Name == IDIndex {
			continue // already created
		}

		idxs = append(idxs, deferIndexOptions(lg, index))
	}

	if len(idxs) == 0 {
		return nil
	}

	ns := Namespace{Database: db, Collection: coll}

	// createIndexes creates a collection implicitly: a failColls migration makes
	// the name its own first.
	err := c.ClaimCollection(ctx, ns, false)
	if err != nil {
		return err
	}

	failures, err := c.sendCreateIndexes(ctx, ns, idxs)
	if err != nil {
		return err
	}

	c.addCreatedIndexes(ctx, ns, indexes, failures)

	return nil
}

// deferIndexOptions returns a copy of index with the options that only finalize
// applies left out.
func deferIndexOptions(lg log.Logger, index *mdb.IndexSpecification) *mdb.IndexSpecification {
	spec := *index

	switch { // unique and prepareUnique are mutually exclusive.
	case isSet(index.Unique):
		spec.Unique = nil
		lg.Info("Create unique index as non-unique: " + index.Name)

	case isSet(index.PrepareUnique):
		spec.PrepareUnique = nil
		lg.Info("Create prepareUnique index as non-unique: " + index.Name)
	}

	if index.ExpireAfterSeconds != nil {
		spec.ExpireAfterSeconds = new(int64(math.MaxInt32))
		lg.Info("Create TTL index with modified expireAfterSeconds value: " + index.Name)
	}

	if isSet(index.Hidden) {
		spec.Hidden = nil
		lg.Info("Create hidden index as unhidden: " + index.Name)
	}

	return &spec
}

// sendCreateIndexes creates indexes on the target one by one and returns the
// outcome of each by index name, nil for a created one. It stops at an error about the
// target database, which fails the migration.
func (c *Catalog) sendCreateIndexes(
	ctx context.Context,
	ns Namespace,
	indexes []*mdb.IndexSpecification,
) (map[string]error, error) {
	p := c.pair(ns.Database)
	failures := make(map[string]error)

	// NOTE: [mongo.IndexView.CreateMany] uses [mongo.IndexModel]
	// which does not support `prepareUnique`.
	for _, index := range indexes {
		// The catalog keeps index as the source returned it; see targetIndexSpec.
		sent := p.targetIndexSpec(index, ns.Collection)

		err := c.runAdmitted(ctx, []Namespace{ns}, func(ctx context.Context, targets []*mongo.Database) error {
			result := targets[0].RunCommand(ctx, bson.D{
				{"createIndexes", ns.Collection},
				{writeConcernOption, bson.D{{"w", majorityWriteConcern}}},
				{"indexes", bson.A{sent}},
			})

			return errors.Wrapf(result.Err(), "create index %s.%s", ns, index.Name)
		})
		if IsTargetDatabaseError(err) {
			return nil, err
		}

		failures[index.Name] = err
	}

	return failures, nil
}

// addCreatedIndexes adds indexes to the catalog, those with an error in failures
// as failed.
func (c *Catalog) addCreatedIndexes(
	ctx context.Context,
	ns Namespace,
	indexes []*mdb.IndexSpecification,
	failures map[string]error,
) {
	lg := log.Ctx(ctx)

	var (
		created      []indexCatalogEntry
		createdNames []string
		failed       []*mdb.IndexSpecification
		errs         []error
	)

	for _, index := range indexes {
		err := failures[index.Name]
		if err != nil {
			failed = append(failed, index)
			errs = append(errs, errors.Wrap(err, "create index: "+index.Name))

			continue
		}

		created = append(created, indexCatalogEntry{IndexSpecification: index})
		createdNames = append(createdNames, index.Name)
	}

	lg.Debugf("Created indexes on %s: %s", ns, strings.Join(createdNames, ", "))

	c.lock.Lock()
	c.addIndexesToCatalog(ctx, ns.Database, ns.Collection, created)
	c.lock.Unlock()

	if len(errs) > 0 {
		c.AddFailedIndexes(ctx, ns.Database, ns.Collection, failed)

		lg.Errorf(errors.Join(errs...), "One or more indexes failed to create on %s", ns)
	}
}

// RetryShardKeyIndexes creates the indexes of db.coll again that failed to create
// and start with shardKey: the index that one of them conflicted with can be gone.
// One that fails again stays failed.
func (c *Catalog) RetryShardKeyIndexes(ctx context.Context, db, coll string, shardKey bson.D) error {
	var failed []*mdb.IndexSpecification

	c.lock.RLock()
	for _, index := range c.Databases[db].Collections[coll].Indexes {
		if index.Failed && startsWithFields(index.KeysDocument, shardKey) {
			failed = append(failed, index.IndexSpecification)
		}
	}
	c.lock.RUnlock()

	if len(failed) == 0 {
		return nil
	}

	return c.CreateIndexes(ctx, db, coll, failed)
}

// startsWithFields reports whether the keys of an index start with the fields of
// shardKey, in their order.
func startsWithFields(keys bson.Raw, shardKey bson.D) bool {
	elements, err := keys.Elements()
	if err != nil || len(elements) < len(shardKey) {
		return false
	}

	for i, field := range shardKey {
		if elements[i].Key() != field.Key {
			return false
		}
	}

	return true
}

// AddIncompleteIndexes adds indexes in the catalog but do not create them on the target cluster.
// The indexes have set [indexCatalogEntry.Incomplete] flag.
func (c *Catalog) AddIncompleteIndexes(
	ctx context.Context,
	db string,
	coll string,
	indexes []*mdb.IndexSpecification,
) {
	lg := log.Ctx(ctx)

	if len(indexes) == 0 {
		lg.Error(nil, "No incomplete indexes to add")

		return
	}

	indexEntries := make([]indexCatalogEntry, len(indexes))
	for i, index := range indexes {
		indexEntries[i] = indexCatalogEntry{
			IndexSpecification: index,
			Incomplete:         true,
		}

		lg.Debugf("Added incomplete index %q for %s.%s to catalog", index.Name, db, coll)
	}

	c.lock.Lock()
	c.addIndexesToCatalog(ctx, db, coll, indexEntries)
	c.lock.Unlock()
}

// AddFailedIndexes adds indexes in the catalog that failed to create on the target cluster.
// The indexes have set [indexCatalogEntry.Failed] flag.
func (c *Catalog) AddFailedIndexes(
	ctx context.Context,
	db string,
	coll string,
	indexes []*mdb.IndexSpecification,
) {
	lg := log.Ctx(ctx)

	if len(indexes) == 0 {
		lg.Error(nil, "No failed indexes to add")

		return
	}

	indexEntries := make([]indexCatalogEntry, len(indexes))
	for i, index := range indexes {
		indexEntries[i] = indexCatalogEntry{
			IndexSpecification: index,
			Failed:             true,
		}

		lg.Tracef("Added failed index %q for %s.%s to catalog", index.Name, db, coll)
	}

	c.lock.Lock()
	c.addIndexesToCatalog(ctx, db, coll, indexEntries)
	c.lock.Unlock()
}

// AddInconsistentIndexes adds indexes in the catalog that are inconsistent across shards on the source cluster.
// The indexes have set [indexCatalogEntry.Inconsistent] flag.
func (c *Catalog) AddInconsistentIndexes(
	ctx context.Context,
	db string,
	coll string,
	indexes []*mdb.IndexSpecification,
) {
	lg := log.Ctx(ctx)

	if len(indexes) == 0 {
		lg.Error(nil, "No inconsistent indexes to add")

		return
	}

	indexEntries := make([]indexCatalogEntry, len(indexes))
	for i, index := range indexes {
		indexEntries[i] = indexCatalogEntry{
			IndexSpecification: index,
			Inconsistent:       true,
		}

		lg.Debugf("Added inconsistent index %q for %s.%s to catalog", index.Name, db, coll)
	}

	c.lock.Lock()
	c.addIndexesToCatalog(ctx, db, coll, indexEntries)
	c.lock.Unlock()
}

// ModifyCappedCollection modifies a capped collection in the target MongoDB.
func (c *Catalog) ModifyCappedCollection(
	ctx context.Context,
	db string,
	coll string,
	sizeBytes *int64,
	maxDocs *int64,
) error {
	cmd := bson.D{{"collMod", coll}, {writeConcernOption, bson.D{{"w", majorityWriteConcern}}}}
	if sizeBytes != nil {
		cmd = append(cmd, bson.E{"cappedSize", sizeBytes})
	}

	if maxDocs != nil {
		cmd = append(cmd, bson.E{"cappedMax", maxDocs})
	}

	modify := func(ctx context.Context, target *mongo.Database) error {
		err := target.RunCommand(ctx, cmd).Err()

		return errors.Wrapf(err, "modify capped collection %s.%s", db, coll)
	}

	return c.runModify(ctx, Namespace{Database: db, Collection: coll}, modify)
}

// ModifyView modifies a view in the target MongoDB.
func (c *Catalog) ModifyView(ctx context.Context, db, view, viewOn string, pipeline any) error {
	cmd := bson.D{
		{"collMod", view},
		{writeConcernOption, bson.D{{"w", majorityWriteConcern}}},
		{"viewOn", viewOn},
		{pipelineOption, pipeline},
	}

	ns := Namespace{Database: db, Collection: view}
	send := func(ctx context.Context, target *mongo.Database) error {
		err := target.RunCommand(ctx, cmd).Err()

		return errors.Wrapf(err, "modify view %s.%s", db, view)
	}

	if !c.ownsCollections() {
		return c.runModify(ctx, ns, send)
	}

	// A replayed collMod may already be on the target: the view then holds
	// the definition this migration's collMod would produce.
	reflected, err := c.viewReflects(ctx, ns, viewOn, pipeline)
	if err != nil || reflected {
		if err == nil {
			err = c.refreshViewClaim(ctx, ns)
		}

		return err
	}

	err = c.runModify(ctx, ns, send)
	if err != nil {
		return err
	}

	return c.refreshViewClaim(ctx, ns)
}

// viewReflects reports whether the target of source namespace ns already holds
// the view definition a collMod to viewOn and pipeline would produce.
// Only a replayed or retried collMod may find its own outcome there; on a
// first delivery the claim's definition is required. A collMod keeps the
// collation, so the claim's collation must hold too.
func (c *Catalog) viewReflects(ctx context.Context, ns Namespace, viewOn string, pipeline any) (bool, error) {
	if !isReplay(ctx) {
		return false, nil
	}

	rec, ok := c.collectionClaim(ns)
	if !ok || rec.View == nil {
		return false, nil
	}

	state, err := c.listNamespace(ctx, ns)
	if err != nil || !state.View || state.Definition == nil || state.Definition.ViewOn != viewOn ||
		string(state.Definition.Collation) != string(rec.View.Collation) {
		return false, err
	}

	wrapped, err := bson.Marshal(bson.D{{pipelineOption, pipeline}})
	if err != nil {
		return false, errors.Wrap(err, "marshal view pipeline")
	}

	want := bson.Raw(wrapped).Lookup(pipelineOption).Value

	return string(want) == string(state.Definition.Pipeline), nil
}

// ModifyChangeStreamPreAndPostImages modifies the changeStreamPreAndPostImages option for a collection.
func (c *Catalog) ModifyChangeStreamPreAndPostImages(
	ctx context.Context,
	db string,
	coll string,
	enabled bool,
) error {
	cmd := bson.D{
		{"collMod", coll},
		{writeConcernOption, bson.D{{"w", majorityWriteConcern}}},
		{"changeStreamPreAndPostImages", bson.D{{"enabled", enabled}}},
	}

	modify := func(ctx context.Context, target *mongo.Database) error {
		err := target.RunCommand(ctx, cmd).Err()

		return errors.Wrapf(err, "modify changeStreamPreAndPostImages %s.%s", db, coll)
	}

	return c.runModify(ctx, Namespace{Database: db, Collection: coll}, modify)
}

// ModifyValidation modifies a capped collection in the target MongoDB.
func (c *Catalog) ModifyValidation(
	ctx context.Context,
	db string,
	coll string,
	validator *bson.Raw,
	validationLevel *string,
	validationAction *string,
) error {
	cmd := bson.D{{"collMod", coll}, {writeConcernOption, bson.D{{"w", majorityWriteConcern}}}}
	if validator != nil {
		cmd = append(cmd, bson.E{"validator", validator})
	}

	if validationLevel != nil {
		cmd = append(cmd, bson.E{"validationLevel", validationLevel})
	}

	if validationAction != nil {
		cmd = append(cmd, bson.E{"validationAction", validationAction})
	}

	modify := func(ctx context.Context, target *mongo.Database) error {
		err := target.RunCommand(ctx, cmd).Err()

		return errors.Wrapf(err, "modify validation %s.%s", db, coll)
	}

	return c.runModify(ctx, Namespace{Database: db, Collection: coll}, modify)
}

// ModifyIndex modifies an index in the target MongoDB. The change of an index the
// target doesn't have goes to the catalog only, which finalize creates it from.
func (c *Catalog) ModifyIndex(ctx context.Context, db, coll string, mods *ModifyIndexOption) error {
	index := c.getIndexFromCatalog(db, coll, mods.Name)

	if mods.ExpireAfterSeconds != nil {
		err := c.sendMaxIndexTTL(ctx, db, coll, mods.Name)
		if index != nil && mdb.IsIndexNotFound(err) {
			log.Ctx(ctx).Warn(err.Error())

			err = nil
		}

		if err != nil {
			return err
		}
	}

	if index == nil {
		log.Ctx(ctx).Errorf(nil, "index %q not found", mods.Name)

		return nil
	}

	// The spec is shared with the catalog entry: edit it under the lock a
	// checkpoint reads it with.
	c.lock.Lock()
	defer c.lock.Unlock()

	if mods.PrepareUnique != nil {
		index.PrepareUnique = mods.PrepareUnique
	}

	if mods.Unique != nil {
		index.PrepareUnique = nil
		index.Unique = mods.Unique
	}

	if mods.Hidden != nil {
		index.Hidden = mods.Hidden
	}

	if mods.ExpireAfterSeconds != nil {
		index.ExpireAfterSeconds = mods.ExpireAfterSeconds
	}

	return nil
}

// sendMaxIndexTTL makes an index of the target a TTL index with the highest
// expireAfterSeconds; finalize sets the source's.
func (c *Catalog) sendMaxIndexTTL(ctx context.Context, db, coll, index string) error {
	cmd := bson.D{
		{"collMod", coll},
		{writeConcernOption, bson.D{{"w", majorityWriteConcern}}},
		{"index", bson.D{
			{"name", index},
			{"expireAfterSeconds", math.MaxInt32},
		}},
	}

	modify := func(ctx context.Context, target *mongo.Database) error {
		err := target.RunCommand(ctx, cmd).Err()

		return errors.Wrapf(err, "modify index %s.%s.%s", db, coll, index)
	}

	return c.runModify(ctx, Namespace{Database: db, Collection: coll}, modify)
}

// Rename applies a source collection rename on the target MongoDB. The old
// and new names are each addressed in the target database of their source
// database. Under a failing resolution the caller sends only renames inside
// the migration's scope, and the rename replaces its destination only when the
// migration claims its database (failDbs) or its name (failColls); otherwise
// an existing destination is a namespace collision.
func (c *Catalog) Rename(ctx context.Context, db, coll, toDB, toColl string) error {
	lg := log.Ctx(ctx)

	from := Namespace{Database: db, Collection: coll}
	to := Namespace{Database: toDB, Collection: toColl}

	if c.ownsCollections() {
		err := c.renameOwned(ctx, from, to)
		if err != nil {
			return err
		}

		lg.Debugf("Renamed collection %s.%s to %s", db, coll, to)

		return nil
	}

	dropTarget := c.policy.overwritesOnRename(c, to)

	send := func(ctx context.Context, targets []*mongo.Database) error {
		// Each endpoint is named by the target database of its own source
		// database.
		cmd := bson.D{
			{"renameCollection", targets[0].Name() + "." + coll},
			{writeConcernOption, bson.D{{"w", majorityWriteConcern}}},
			{"to", targets[1].Name() + "." + toColl},
			{"dropTarget", dropTarget},
		}

		//nolint:forbidigo // renameCollection is an admin command; the admitted databases are in its payload.
		err := c.target.Database("admin").RunCommand(ctx, cmd).Err()

		return errors.Wrapf(err, "rename collection %s.%s to %s.%s", db, coll, toDB, toColl)
	}

	// targets[0] is the old name's target database, targets[1] the new name's.
	err := c.runAdmitted(ctx, []Namespace{from, to}, send)
	if err != nil {
		if IsTargetDatabaseError(err) {
			return err
		}

		if !dropTarget && (mdb.IsNamespaceExists(err) || mdb.IsCommandNotSupportedOnView(err)) {
			collision := NamespaceCollisionError{Namespaces: []string{c.targetNS(to).String()}}

			return &TargetDatabaseError{Err: errors.Wrapf(collision, "rename %s.%s", db, coll)}
		}

		// NamespaceNotFound is returned as is: the old name absent can be the
		// rename itself, applied by an attempt whose reply was lost, which
		// only the caller's saved target state tells apart.
		return err
	}

	lg.Debugf("Renamed collection %s.%s to %s.%s", db, coll, toDB, toColl)

	c.renameCollectionInCatalog(ctx, db, coll, toDB, toColl)

	return nil
}

// TargetNamespaceStates reads what the target lists under the names colls in
// the target database of source database db, in one listing that is complete
// or fails. An absent name maps to the zero state.
func (c *Catalog) TargetNamespaceStates(
	ctx context.Context, db string, colls ...string,
) (map[string]mdb.NamespaceState, error) {
	return c.port.listCollections(ctx, c.targetDatabase(db), colls)
}

// ReconcileRename updates the catalog after confirming a rename already took
// effect on the target. It moves the entry and any failColls claim to the new
// source name. A rename across databases reads back the new target UUID;
// a rename within a database keeps the existing UUID. It sends no target write.
func (c *Catalog) ReconcileRename(ctx context.Context, db, coll, targetDB, targetColl string) error {
	from := Namespace{Database: db, Collection: coll}
	to := Namespace{Database: targetDB, Collection: targetColl}

	if rec, ok := c.collectionClaim(from); ok {
		if db == targetDB {
			c.setCollectionClaim(to, rec)
		} else {
			err := c.claimCreated(ctx, to)
			if err != nil {
				return err
			}
		}

		c.deleteCollectionClaim(from)
	}

	c.renameCollectionInCatalog(ctx, db, coll, targetDB, targetColl)

	return nil
}

// DropIndex drops an index in the target MongoDB.
func (c *Catalog) DropIndex(ctx context.Context, db, coll, index string) error {
	lg := log.Ctx(ctx)

	ns := Namespace{Database: db, Collection: coll}

	var err error
	if c.ownsCollections() {
		err = c.dropOwnedIndex(ctx, ns, index)
	} else {
		err = c.runAdmitted(ctx, []Namespace{ns}, func(ctx context.Context, targets []*mongo.Database) error {
			dropErr := targets[0].Collection(coll).Indexes().DropOne(ctx, index)

			return errors.Wrapf(dropErr, "drop index %s.%s.%s", db, coll, index)
		})
	}
	if err != nil {
		if IsTargetDatabaseError(err) || (!mdb.IsNamespaceNotFound(err) && !mdb.IsIndexNotFound(err)) {
			return err
		}

		lg.Warn(err.Error())
	}

	lg.Debugf("Dropped index %s.%s.%s", db, coll, index)

	c.removeIndexFromCatalog(ctx, db, coll, index)

	return nil
}

// removeIndexFromCatalog removes an index from the catalog.
func (c *Catalog) removeIndexFromCatalog(ctx context.Context, db, coll, index string) {
	c.lock.Lock()
	defer c.lock.Unlock()

	lg := log.Ctx(ctx)

	databaseEntry, ok := c.Databases[db]
	if !ok {
		lg.Warnf("remove index: database %q is not found", db)

		return
	}

	collectionEntry, ok := databaseEntry.Collections[coll]
	if !ok {
		lg.Warnf("remove index: namespace %q is not found", db+"."+coll)

		return
	}

	if len(collectionEntry.Indexes) == 0 {
		lg.Warnf("remove index: no indexes for namespace %q", db+"."+coll)

		return
	}

	i := slices.IndexFunc(collectionEntry.Indexes, func(entry indexCatalogEntry) bool {
		return entry.Name == index
	})
	if i < 0 {
		lg.Warnf("remove index: index %q not found in namespace %q", index, db+"."+coll)

		return
	}

	indexes := slices.Delete(collectionEntry.Indexes, i, i+1)
	if len(indexes) == 0 {
		indexes = nil
	}

	collectionEntry.Indexes = indexes
	databaseEntry.Collections[coll] = collectionEntry
	c.Databases[db] = databaseEntry

	lg.Debugf("Index %q removed from catalog %s.%s", index, db, coll)
}

// SetCollectionTimestamp sets the timestamp for a collection in the catalog.
func (c *Catalog) SetCollectionTimestamp(ctx context.Context, db, coll string, ts bson.Timestamp) {
	c.lock.Lock()
	defer c.lock.Unlock()

	lg := log.Ctx(ctx)

	databaseEntry, ok := c.Databases[db]
	if !ok {
		lg.Warnf("set collection ts: database %q is not found", db)

		return
	}

	collectionEntry, ok := databaseEntry.Collections[coll]
	if !ok {
		lg.Warnf("set collection ts: namespace %q is not found", db+"."+coll)

		return
	}

	collectionEntry.AddedAt = ts
	databaseEntry.Collections[coll] = collectionEntry
	c.Databases[db] = databaseEntry
}

// CollectionExists checks whether a collection is tracked in the catalog.
func (c *Catalog) CollectionExists(db, coll string) bool {
	c.lock.RLock()
	defer c.lock.RUnlock()

	dbEntry, ok := c.Databases[db]
	if !ok {
		return false
	}

	_, ok = dbEntry.Collections[coll]

	return ok
}

// CollectionAddedAt returns the source cluster time the clone captured right
// before it copied db.coll; zero for a collection change replication created.
func (c *Catalog) CollectionAddedAt(db, coll string) bson.Timestamp {
	c.lock.RLock()
	defer c.lock.RUnlock()

	return c.Databases[db].Collections[coll].AddedAt
}

// CollectionUUID returns collection UUID from catalog when collection entry exists.
// The returned pointer is catalog-owned; callers must not mutate it or its Data.
func (c *Catalog) CollectionUUID(db, coll string) (*bson.Binary, bool) {
	c.lock.RLock()
	defer c.lock.RUnlock()

	dbEntry, ok := c.Databases[db]
	if !ok {
		return nil, false
	}

	collectionEntry, ok := dbEntry.Collections[coll]
	if !ok {
		return nil, false
	}

	return collectionEntry.UUID, true
}

// CollectionSharded reports whether the catalog holds source namespace db.coll
// and whether the migration sharded that collection on the target.
func (c *Catalog) CollectionSharded(db, coll string) (bool, bool) {
	c.lock.RLock()
	defer c.lock.RUnlock()

	collectionEntry, ok := c.Databases[db].Collections[coll]

	return collectionEntry.Sharded, ok
}

// SetCollectionUUID sets the UUID for a collection in the catalog.
func (c *Catalog) SetCollectionUUID(ctx context.Context, db, coll string, uuid *bson.Binary) {
	c.lock.Lock()
	defer c.lock.Unlock()

	databaseEntry, ok := c.Databases[db]
	if !ok {
		log.Ctx(ctx).Warnf("set collection UUID: database %q is not found", db)

		return
	}

	collectionEntry, ok := databaseEntry.Collections[coll]
	if !ok {
		log.Ctx(ctx).Warnf("set collection UUID: namespace %q is not found", db+"."+coll)

		return
	}

	collectionEntry.UUID = uuid
	databaseEntry.Collections[coll] = collectionEntry
	c.Databases[db] = databaseEntry
}

// UUIDMap returns a map of collection UUIDs to their namespaces.
func (c *Catalog) UUIDMap() UUIDMap {
	c.lock.RLock()
	defer c.lock.RUnlock()

	uuidMap := make(UUIDMap)

	for db, dbCat := range c.Databases {
		for coll, collCat := range dbCat.Collections {
			if collCat.UUID != nil {
				uuidMap[hex.EncodeToString(collCat.UUID.Data)] = Namespace{
					Database:   db,
					Collection: coll,
					Sharded:    collCat.Sharded,
					ShardKey:   collCat.ShardKey,
					Capped:     collCat.Capped,
				}
			}
		}
	}

	return uuidMap
}

// finalizeTarget is one catalog index finalize acts on.
type finalizeTarget struct {
	ns    Namespace
	index indexCatalogEntry
}

// Finalize finalizes the indexes in the target MongoDB.
//
// It returns the list of indexes that did not finalize cleanly. The report is
// assembled from two sources observed at finalize time:
//
//  1. Modify-option failures during the per-index pass (e.g. a collMod call
//     that did not succeed) — surfaced as Type=IndexFailed with the wrapped
//     error as the reason.
//
//  2. Recreate failures and unrecoverable leftovers from
//     finalizeUnsuccessfulIndexes.
//
//     - Existing catalog entries marked Failed
//     after target index-creation failures are recreated unconditionally.
//     - Incomplete and Inconsistent entries are rechecked against the source.
//     They are recreated only when the source index is neither building nor
//     inconsistent and still exists, using its current source specification.
//     Source-check failures, unresolved or missing indexes, and target
//     recreation failures are reported with the corresponding reason.
//
// The indexes are collected under the catalog read lock and acted on after
// it is released. A namespace collision or a failed guard, never an index
// outcome, is returned as the error and stops finalization; under failColls
// only claimed collections are finalized.
func (c *Catalog) Finalize(ctx context.Context) ([]UnsuccessfulIndex, error) {
	lg := log.Ctx(ctx)

	var (
		idxErrors    []error
		report       []UnsuccessfulIndex
		unsuccessful []finalizeTarget
	)

	for _, target := range c.finalizeTargets() {
		index := target.index
		db, coll := target.ns.Database, target.ns.Collection
		// db keys the catalog and names the source; the sends below resolve
		// it themselves.
		p := c.pair(db)
		nsLg := p.withTargetNS(lg.With(log.NS(db, coll)), coll)

		if index.Unsuccessful() {
			unsuccessful = append(unsuccessful, target)

			continue
		}

		if index.IsClustered() {
			nsLg.Warn("Clustered index with TTL is not supported")

			continue
		}

		err := c.finalizeIndexOptions(ctx, nsLg, target)
		if IsTargetDatabaseError(err) {
			return nil, err
		}

		if err != nil {
			idxErrors = append(idxErrors, err)
			report = append(report, UnsuccessfulIndex{
				Namespace:       db + "." + coll,
				TargetNamespace: p.targetNSForReport(coll),
				Name:            index.Name,
				Keys:            index.KeysDocument,
				Type:            IndexFailed,
				Reason:          err.Error(),
			})
		}
	}

	if len(unsuccessful) != 0 {
		report = append(report, c.finalizeUnsuccessfulIndexes(ctx, unsuccessful)...)
	}

	if len(idxErrors) > 0 {
		lg.Errorf(errors.Join(idxErrors...), "Finalize indexes")
	}

	slices.SortStableFunc(report, func(a, b UnsuccessfulIndex) int {
		return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name))
	})

	return report, nil
}

// finalizeTargets collects, under the catalog read lock, the indexes finalize
// acts on. Under failColls only claimed collections are included.
func (c *Catalog) finalizeTargets() []finalizeTarget {
	c.lock.RLock()
	defer c.lock.RUnlock()

	var targets []finalizeTarget

	for db, colls := range c.Databases {
		for coll, collEntry := range colls.Collections {
			ns := Namespace{Database: db, Collection: coll}
			if c.ownsCollections() {
				if _, ok := c.collectionClaimLocked(ns); !ok {
					continue
				}
			}

			for _, index := range collEntry.Indexes {
				targets = append(targets, finalizeTarget{ns: ns, index: index})
			}
		}
	}

	return targets
}

// finalizeIndexOptions restores the options an index was created without.
func (c *Catalog) finalizeIndexOptions(ctx context.Context, lg log.Logger, target finalizeTarget) error {
	index := target.index
	db, coll := target.ns.Database, target.ns.Collection

	err := c.finalizeUniqueIndex(ctx, lg, target)
	if err != nil {
		return err
	}

	if index.ExpireAfterSeconds != nil {
		lg.Info("Modify index expireAfterSeconds: " + index.Name)

		err = c.doModifyIndexOption(ctx, db, coll, index.Name, "expireAfterSeconds", *index.ExpireAfterSeconds)
		if err != nil {
			return errors.Wrap(err, "modify expireAfterSeconds: "+index.Name)
		}
	}

	if index.Hidden != nil {
		lg.Info("Modify index hidden: " + index.Name)

		err = c.doModifyIndexOption(ctx, db, coll, index.Name, "hidden", index.Hidden)
		if err != nil {
			return errors.Wrap(err, "modify hidden: "+index.Name)
		}
	}

	return nil
}

func (c *Catalog) finalizeUniqueIndex(ctx context.Context, lg log.Logger, target finalizeTarget) error {
	index := target.index
	db, coll := target.ns.Database, target.ns.Collection

	switch { // unique and prepareUnique are mutually exclusive.
	case isSet(index.Unique):
		lg.Info("Convert index to prepareUnique: " + index.Name)

		err := c.doModifyIndexOption(ctx, db, coll, index.Name, "prepareUnique", true)
		if err != nil {
			return errors.Wrap(err, "convert to prepareUnique: "+index.Name)
		}

		lg.Info("Convert prepareUnique index to unique: " + index.Name)

		err = c.doModifyIndexOption(ctx, db, coll, index.Name, "unique", true)
		if err != nil {
			return errors.Wrap(err, "convert to unique: "+index.Name)
		}

	case isSet(index.PrepareUnique):
		lg.Info("Convert prepareUnique index to unique: " + index.Name)

		err := c.doModifyIndexOption(ctx, db, coll, index.Name, "prepareUnique", true)
		if err != nil {
			return errors.Wrap(err, "convert to prepareUnique: "+index.Name)
		}
	}

	return nil
}

// ShardCollection shards a collection in the target MongoDB.
func (c *Catalog) ShardCollection(
	ctx context.Context,
	db string,
	coll string,
	shardKey bson.D,
	unique bool,
) error {
	ns := Namespace{Database: db, Collection: coll}

	// shardCollection creates an absent collection: a failColls migration
	// makes the name its own first.
	err := c.ClaimCollection(ctx, ns, false)
	if err != nil {
		return err
	}

	err = c.runAdmitted(ctx, []Namespace{ns}, func(ctx context.Context, targets []*mongo.Database) error {
		cmd := bson.D{
			{Key: "shardCollection", Value: targets[0].Name() + "." + coll},
			{writeConcernOption, bson.D{{"w", majorityWriteConcern}}},
			{Key: "key", Value: shardKey},
			{"collation", bson.D{{"locale", "simple"}}},
		}

		if unique {
			cmd = append(
				cmd,
				bson.E{Key: "unique", Value: true},
				bson.E{Key: "enforceUniquenessCheck", Value: false},
			)
		}

		//nolint:forbidigo // shardCollection is an admin command; the admitted database is in its payload.
		result := c.target.Database("admin").RunCommand(ctx, cmd)

		return errors.Wrap(result.Err(), "shard collection")
	})
	if err != nil {
		return err
	}

	log.Ctx(ctx).Debugf("Sharded collection %s.%s", db, coll)

	c.lock.Lock()
	databaseEntry := c.Databases[db]
	// A collection renamed from an excluded name reaches shardCollection with
	// no create event, so its database may have no entry yet.
	if databaseEntry.Collections == nil {
		databaseEntry.Collections = make(map[string]collectionCatalog)
	}
	collectionEntry := databaseEntry.Collections[coll]
	collectionEntry.Sharded = true
	collectionEntry.ShardKey = shardKey
	databaseEntry.Collections[coll] = collectionEntry
	c.Databases[db] = databaseEntry
	c.lock.Unlock()

	return nil
}

// targetNSForReport returns the namespace of coll in the target database of
// p when the source database has another name on the target, "" otherwise. It
// is what a report shows beside the source namespace: an optional string to
// read, where [databasePair.targetNS] is the address a command is sent to,
// set for every database.
func (p databasePair) targetNSForReport(coll string) string {
	if !p.mapped() {
		return ""
	}

	return p.target + "." + coll
}

// withTargetNS returns lg with the target namespace of coll in p as targetNs
// when the source database has another name on the target, lg otherwise.
func (p databasePair) withTargetNS(lg log.Logger, coll string) log.Logger {
	if !p.mapped() {
		return lg
	}

	return lg.With(log.TargetNS(p.target, coll))
}

// targetIndexSpec returns a copy of spec as it is sent to collection coll of the
// target database of p; the catalog entry keeps what the source returned.
//
// The server ignores the ns of an index specification, but one that names its
// source namespace is sent naming the target one.
//
// The source lists an index with the simple collation without any, and the target
// gives an index sent that way the default collation of its collection: the simple
// one is spelled out. A version 1 index has no collation, and the server refuses
// one that names any.
func (p databasePair) targetIndexSpec(spec *mdb.IndexSpecification, coll string) *mdb.IndexSpecification {
	sent := *spec

	if spec.Namespace != "" && p.mapped() {
		sent.Namespace = p.target + "." + coll
	}

	if spec.Collation == nil && spec.Version != 1 {
		sent.Collation = bson.Raw(bsoncore.NewDocumentBuilder().AppendString("locale", "simple").Build())
	}

	return &sent
}

// mapped reports whether the source database of p has another name on the
// target.
func (p databasePair) mapped() bool {
	return p.target != p.source
}

// addCollectionToCatalog adds a collection to the catalog.
func (c *Catalog) addCollectionToCatalog(ctx context.Context, db, coll string, capped bool) {
	lg := log.Ctx(ctx)

	dbCat, ok := c.Databases[db]
	if !ok {
		dbCat = databaseCatalog{
			Collections: make(map[string]collectionCatalog),
		}
	}

	if _, ok = dbCat.Collections[coll]; ok {
		lg.Errorf(nil, "add collection: namespace %q already exists", db+"."+coll)

		return
	}

	dbCat.Collections[coll] = collectionCatalog{Capped: capped}
	c.Databases[db] = dbCat
	lg.Debugf("Collection added to catalog %s.%s", db, coll)
}

// deleteCollectionFromCatalog deletes a collection entry from the catalog.
func (c *Catalog) deleteCollectionFromCatalog(ctx context.Context, db, coll string) {
	databaseEntry, ok := c.Databases[db]
	if !ok {
		return
	}

	delete(databaseEntry.Collections, coll)

	if len(databaseEntry.Collections) == 0 {
		delete(c.Databases, db)
	}

	log.Ctx(ctx).Debugf("Collection deleted from catalog %s.%s", db, coll)
}

// targetHandle returns the handle of the target database of p. It is the only
// place the catalog builds the handle of an application database, and it
// takes a pair, so the name is one the resolver returned for a source
// database. Lint forbids c.target.Database everywhere else, except for
// commands sent to the literal admin database.
func (c *Catalog) targetHandle(p databasePair) *mongo.Database {
	//nolint:forbidigo // The one handle of an application database, named by a resolved pair.
	return c.target.Database(p.target)
}

func isSet(option *bool) bool {
	return option != nil && *option
}

// addIndexesToCatalog adds indexes to the catalog.
func (c *Catalog) addIndexesToCatalog(
	ctx context.Context,
	db string,
	coll string,
	indexes []indexCatalogEntry,
) {
	lg := log.Ctx(ctx)

	dbCat, ok := c.Databases[db]
	if !ok {
		lg.Errorf(nil, "add indexes: database %q not found", db)

		c.Databases[db] = databaseCatalog{
			Collections: map[string]collectionCatalog{coll: {Indexes: indexes}},
		}

		return
	}

	collCat, ok := dbCat.Collections[coll]
	if !ok {
		lg.Errorf(nil, "add indexes: namespace %q not found", db+"."+coll)

		dbCat.Collections[coll] = collectionCatalog{Indexes: indexes}
		c.Databases[db] = dbCat

		return
	}

	idxNames := make([]string, 0, len(collCat.Indexes))

	for _, index := range indexes {
		found := false

		for i, catIndex := range collCat.Indexes {
			if catIndex.Name == index.Name {
				collCat.Indexes[i] = index
				found = true

				break
			}
		}

		if !found {
			collCat.Indexes = append(collCat.Indexes, index)
			idxNames = append(idxNames, index.Name)
		}
	}

	dbCat.Collections[coll] = collCat
	c.Databases[db] = dbCat
	lg.Debugf("Indexes added to catalog on %s.%s: , %s", db, coll, strings.Join(idxNames, ", "))
}

// runModify sends a collMod of source namespace ns to its target database.
// Under failColls it sends for a claimed collection or a view whose current
// definition matches its claim. An unclaimed absent name is skipped.
func (c *Catalog) runModify(
	ctx context.Context,
	ns Namespace,
	send func(ctx context.Context, target *mongo.Database) error,
) error {
	if !c.ownsCollections() {
		return c.runAdmitted(ctx, []Namespace{ns},
			func(ctx context.Context, targets []*mongo.Database) error { return send(ctx, targets[0]) })
	}

	_, owned, err := c.requireOwned(ctx, ns)
	if err != nil || !owned {
		return err
	}

	target := c.targetHandle(c.pair(ns.Database))

	return c.send(ctx, func(ctx context.Context) error { return send(ctx, target) })
}

// getIndexFromCatalog gets an index spec from the catalog.
func (c *Catalog) getIndexFromCatalog(db, coll, index string) *mdb.IndexSpecification {
	c.lock.RLock()
	defer c.lock.RUnlock()

	dbCat, ok := c.Databases[db]
	if !ok || len(dbCat.Collections) == 0 {
		return nil
	}

	collCat, ok := dbCat.Collections[coll]
	if !ok {
		return nil
	}

	for _, indexSpec := range collCat.Indexes {
		if indexSpec.Name == index {
			return indexSpec.IndexSpecification
		}
	}

	return nil
}

func (c *Catalog) renameCollectionInCatalog(
	ctx context.Context,
	db string,
	coll string,
	targetDB string,
	targetColl string,
) {
	c.lock.Lock()
	defer c.lock.Unlock()

	lg := log.Ctx(ctx)

	databaseEntry, ok := c.Databases[db]
	if !ok {
		lg.Errorf(nil, "rename collection: database %q is not found", db)

		return
	}

	collectionEntry, ok := databaseEntry.Collections[coll]
	if !ok {
		lg.Errorf(nil, "rename collection: namespace %q is not found", db+"."+coll)

		return
	}

	c.addCollectionToCatalog(ctx, targetDB, targetColl, collectionEntry.Capped)
	c.Databases[targetDB].Collections[targetColl] = collectionEntry
	c.deleteCollectionFromCatalog(ctx, db, coll)

	lg.Debugf("Collection renamed in catalog %s.%s to %s.%s", db, coll, targetDB, targetColl)
}

// doModifyIndexOption modifies an index property in the target MongoDB.
func (c *Catalog) doModifyIndexOption(
	ctx context.Context,
	db string,
	coll string,
	indexName string,
	propName string,
	value any,
) error {
	p := c.pair(db)
	target := c.targetHandle(p)

	modify := func(ctx context.Context) error {
		err := target.RunCommand(ctx, bson.D{
			{"collMod", coll},
			{writeConcernOption, bson.D{{"w", majorityWriteConcern}}},
			{"index", bson.D{
				{"name", indexName},
				{propName, value},
			}},
		}).Err()

		return errors.Wrapf(err, "modify index %s.%s.%s: %s", db, coll, indexName, propName)
	}

	//nolint:forbidigo // Finalize operates on existing catalog entries without acquiring claims.
	err := mdb.RunWithRetry(ctx, modify, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)
	if mdb.IsNamespaceNotFound(err) {
		c.nsLogger(ctx, db, coll).With(log.NS(db, coll)).Warn(err.Error())

		return nil
	}

	if mdb.IsIndexOptionsConflict(err) {
		return c.dropAndRecreateIndex(ctx, db, coll, indexName)
	}

	return err //nolint:wrapcheck // The send closure wraps the command error.
}

// dropAndRecreateIndex drops an index and recreates it from the catalog spec.
// Used as a fallback for IndexOptionsConflict from collMod.
//
// The spec is read via getIndexFromCatalog under RLock and released before the
// drop and recreate commands run. Callers must ensure no concurrent catalog
// mutation for this index occurs during the call; otherwise the spec used for
// recreate may be stale. This holds for the only current caller
// (doModifyIndexOption), which is invoked from the serialized change stream
// applier and from prepareUnique/unique conversions that run sequentially
// against the same namespace.
func (c *Catalog) dropAndRecreateIndex(
	ctx context.Context,
	db string,
	coll string,
	indexName string,
) error {
	p := c.pair(db)
	lg := c.nsLogger(ctx, db, coll).With(log.NS(db, coll))

	// The catalog is keyed by the source database.
	spec := c.getIndexFromCatalog(db, coll, indexName)
	if spec == nil {
		return errors.Errorf("cannot recreate index: spec is nil for %s.%s.%s", db, coll, indexName)
	}

	// Under failColls the drop is guarded by the UUID in the collection claim.
	ns := Namespace{Database: db, Collection: coll}
	targetNS := c.targetNS(ns)

	var guard *bson.Binary
	if rec, ok := c.collectionClaim(ns); ok {
		guard = rec.UUID
	}

	err := c.port.dropIndex(ctx, targetNS, indexName, guard)
	switch {
	case err == nil:
	case mdb.IsCollectionUUIDMismatch(err):
		return collectionCollision(targetNS)
	case guard != nil:
		// A guarded drop that fails otherwise is final, never an index
		// outcome: the guard may be unsupported.
		return guardFailed(errors.Wrapf(err, "drop index %s.%s.%s before recreate", db, coll, indexName))
	default:
		return errors.Wrapf(err, "drop index %s.%s.%s before recreate", db, coll, indexName)
	}

	target := c.targetHandle(p)

	recreate := func(ctx context.Context) error {
		createErr := target.RunCommand(ctx, bson.D{
			{"createIndexes", coll},
			{writeConcernOption, bson.D{{"w", majorityWriteConcern}}},
			{"indexes", bson.A{p.targetIndexSpec(spec, coll)}},
		}).Err()

		return errors.Wrapf(createErr, "recreate index %s.%s.%s after conflict", db, coll, indexName)
	}

	//nolint:forbidigo // Finalize recreates the existing index without acquiring a claim.
	err = mdb.RunWithRetry(ctx, recreate, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)
	if err != nil {
		return err //nolint:wrapcheck // The send closure wraps the command error.
	}

	lg.Infof("Recreated index %s on %s.%s after IndexOptionsConflict", indexName, db, coll)

	return nil
}

// send sends an admitted command with retries.
func (c *Catalog) send(ctx context.Context, fn func(context.Context) error) error {
	//nolint:forbidigo,wrapcheck // This is the admitted catalog send path; preserve the closure's error.
	return mdb.RunWithRetry(ctx, fn, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)
}

// nsLogger returns the context's logger for an operation on collection coll
// of source database db. It names the target namespace as targetNs when db
// has another name on the target. Only a path that starts inside the catalog
// with a bare logger, finalize, uses it, with ns: an entry point change
// replication or the clone calls logs through the context's logger, which its
// caller scoped to the namespace once.
func (c *Catalog) nsLogger(ctx context.Context, db, coll string) log.Logger {
	return c.pair(db).withTargetNS(log.Ctx(ctx), coll)
}
