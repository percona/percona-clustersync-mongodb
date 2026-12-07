// Package catalog manages the MongoDB catalog for the target cluster.
// It handles collection and index creation, modification, and tracking.
package catalog

import (
	"context"
	"encoding/hex"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"golang.org/x/sync/errgroup"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/log"
	"github.com/percona/percona-clustersync-mongodb/mdb"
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
	parts := strings.SplitN(ns, ".", 2) //nolint:mnd

	if len(parts) != 2 { //nolint:mnd
		return Namespace{}, errors.Errorf("invalid namespace %q", ns)
	}

	return Namespace{
		Database:   parts[0],
		Collection: parts[1],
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
	// policy is what resolution does before the run acts on the target, and
	// port is how it reads and drops target databases itself.
	policy    collisionPolicy
	port      targetPort
	Databases map[string]databaseCatalog
	// targetDBs records which source database each target database is used
	// for. Unlike Databases it keeps a database without collections.
	targetDBs map[string]string
	// targetColls records, under failColls, each target collection or view
	// the run created, by db.coll: the target UUID it read right after the
	// create, or the view's definition.
	targetColls map[string]CollectionRecord
	// unreadCreates are names this process created under failColls without
	// reading their UUID back; never checkpointed.
	unreadCreates map[string]struct{}
	// recordSaver saves a checkpoint of the run; see [Catalog.SetRecordSaver].
	recordSaver func(ctx context.Context) error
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
) *Catalog {
	return &Catalog{
		source:      source,
		target:      target,
		sourceVer:   sourceVer,
		resolution:  resolution,
		policy:      policyFor(resolution),
		port:        newMongoTarget(target),
		Databases:   make(map[string]databaseCatalog),
		targetDBs:   make(map[string]string),
		targetColls: make(map[string]CollectionRecord),
	}
}

// Checkpoint is the checkpoint data for the catalog as part of the recovery mechanism.
type Checkpoint struct {
	Catalog map[string]databaseCatalog `bson:"catalog"`
	// TargetDatabases maps each target database the run uses to its source database.
	TargetDatabases map[string]string `bson:"targetDatabases,omitempty"`
	// TargetCollections are the collections and views a failColls run
	// created, by db.coll.
	TargetCollections map[string]CollectionRecord `bson:"targetCollections,omitempty"`
}

// LockWrite locks the catalog for writing.
func (c *Catalog) LockWrite() {
	c.lock.RLock()
}

// UnlockWrite unlocks the catalog for writing.
func (c *Catalog) UnlockWrite() {
	c.lock.RUnlock()
}

// Checkpoint returns [Checkpoint] as a part of recovery mechanism.
//
// The [Catalog.LockWrite] must be called before the function is called and
// the [Catalog.UnlockWrite] must be called after the return value is no used anymore.
func (c *Catalog) Checkpoint() *Checkpoint {
	// do not call [sync.RWMutex.RLock] to avoid deadlock through recursive read-locking
	// that may happen during clone or change replication
	if len(c.Databases) == 0 && len(c.targetDBs) == 0 && len(c.targetColls) == 0 {
		return nil
	}

	return &Checkpoint{Catalog: c.Databases, TargetDatabases: c.targetDBs, TargetCollections: c.targetColls}
}

// Recover restores the catalog from a checkpoint.
func (c *Catalog) Recover(cp *Checkpoint) error {
	c.lock.Lock()
	defer c.lock.Unlock()

	if len(c.Databases) != 0 || len(c.targetDBs) != 0 || len(c.targetColls) != 0 {
		return errors.New("cannot restore")
	}

	err := checkCollectionRecords(cp.TargetCollections)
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

// checkCollectionRecords refuses stored failColls records a run never writes:
// a key that isn't db.coll, or a record without exactly one guard. Restoring
// one would let a destructive command go out unguarded.
func checkCollectionRecords(records map[string]CollectionRecord) error {
	for key, rec := range records {
		db, coll, ok := strings.Cut(key, ".")
		if !ok || db == "" || coll == "" {
			return errors.Errorf("target collection record %q: not a db.coll name", key)
		}

		if !rec.identified() {
			return errors.Errorf("target collection record %q: no collection UUID or view definition to guard it", key)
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

// doCreateCollection creates a new collection in the target MongoDB.
func (c *Catalog) doCreateCollection(
	ctx context.Context,
	db string,
	coll string,
	opts *CreateCollectionOptions,
) error {
	cmd := bson.D{{createCommand, coll}, {writeConcernOption, bson.D{{"w", majorityWriteConcern}}}}
	if opts.ClusteredIndex != nil {
		cmd = append(cmd, bson.E{"clusteredIndex", opts.ClusteredIndex})
	}

	if opts.Capped != nil {
		cmd = append(cmd, bson.E{"capped", opts.Capped})
		if opts.Size != nil {
			cmd = append(cmd, bson.E{"size", opts.Size})
		}

		if opts.Max != nil {
			cmd = append(cmd, bson.E{"max", opts.Max})
		}
	}

	if opts.Collation != nil {
		cmd = append(cmd, bson.E{"collation", opts.Collation})
	}

	if opts.ChangeStreamPreAndPostImages != nil {
		cmd = append(cmd, bson.E{"changeStreamPreAndPostImages", opts.ChangeStreamPreAndPostImages})
	}

	if opts.Validator != nil {
		cmd = append(cmd, bson.E{"validator", opts.Validator})
	}

	if opts.ValidationLevel != nil {
		cmd = append(cmd, bson.E{"validationLevel", opts.ValidationLevel})
	}

	if opts.ValidationAction != nil {
		cmd = append(cmd, bson.E{"validationAction", opts.ValidationAction})
	}

	if opts.StorageEngine != nil {
		cmd = append(cmd, bson.E{"storageEngine", opts.StorageEngine})
	}

	if opts.IndexOptionDefaults != nil {
		cmd = append(cmd, bson.E{"indexOptionDefaults", opts.IndexOptionDefaults})
	}

	ns := Namespace{Database: db, Collection: coll}
	if c.ownsCollections() {
		// cmd[2:] are the options after create and the write concern.
		_, err := c.createOwned(ctx, ns, cmd[2:])
		if err != nil {
			return err
		}
	} else {
		err := c.runAdmitted(ctx, []admission{{IntentCreate, ns}}, func(ctx context.Context) error {
			err := c.target.Database(db).RunCommand(ctx, cmd).Err()

			return errors.Wrapf(err, "create collection %s.%s", db, coll)
		})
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

	err := c.runAdmitted(ctx, []admission{{IntentCreate, ns}}, func(ctx context.Context) error {
		err := c.target.Database(db).RunCommand(ctx, cmd).Err()

		return errors.Wrapf(err, "create view %s.%s", db, view)
	})
	if err != nil && (IsTargetDatabaseError(err) || !mdb.IsNamespaceExists(err)) {
		return err
	}

	log.Ctx(ctx).Debugf("Created view %s.%s", db, view)

	return nil
}

// DropCollection drops a collection in the target MongoDB. Under failColls
// it drops only a collection or view the run created, with its guard, and a
// name the run did not create must be absent.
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

	err := c.runAdmitted(ctx, []admission{{IntentDrop, ns}}, func(ctx context.Context) error {
		err := c.target.Database(db).Collection(coll).Drop(ctx)

		return errors.Wrapf(err, "drop collection %s.%s", db, coll)
	})
	if err != nil {
		return err
	}

	log.Ctx(ctx).Debugf("Dropped collection %s.%s", db, coll)

	c.lock.Lock()
	c.deleteCollectionFromCatalog(ctx, db, coll)
	c.lock.Unlock()

	return nil
}

// DropDatabase drops a database in the target MongoDB.
func (c *Catalog) DropDatabase(ctx context.Context, db string) error {
	lg := log.Ctx(ctx)

	colls, err := mdb.ListCollectionNames(ctx, c.target, db)
	if err != nil {
		return errors.Wrap(err, "list collection names")
	}

	eg, grpCtx := errgroup.WithContext(ctx)

	for _, coll := range colls {
		eg.Go(func() error {
			//nolint:forbidigo // Legacy source database drops do not acquire a database record.
			err := mdb.RunWithRetry(grpCtx, func(ctx context.Context) error {
				err := c.target.Database(db).Collection(coll).Drop(ctx)

				return errors.Wrapf(err, "drop namespace %s.%s", db, coll)
			}, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)
			if err != nil {
				return err //nolint:wrapcheck // The send closure wraps the command error.
			}

			lg.Debugf("Dropped collection %s.%s", db, coll)

			return nil
		})
	}

	err = eg.Wait()
	if err != nil {
		// The entries stay: a retry or a replay must still know the
		// collections that were not dropped.
		return err //nolint:wrapcheck // The send closure wraps the command error.
	}

	lg.Debugf("Dropped database %s", db)

	c.deleteDatabaseFromCatalog(ctx, db)

	return nil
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

	idxs := make([]*mdb.IndexSpecification, 0, len(indexes)-1) // -1 for ID index

	for _, index := range indexes {
		if index.Name == IDIndex {
			continue // already created
		}

		switch { // unique and prepareUnique are mutually exclusive.
		case index.Unique != nil && *index.Unique:
			idxCopy := *index
			idxCopy.Unique = nil
			index = &idxCopy
			lg.Info("Create unique index as non-unique: " + index.Name)

		case index.PrepareUnique != nil && *index.PrepareUnique:
			idxCopy := *index
			idxCopy.PrepareUnique = nil
			index = &idxCopy
			lg.Info("Create prepareUnique index as non-unique: " + index.Name)
		}

		if index.ExpireAfterSeconds != nil {
			maxDuration := int64(math.MaxInt32)
			idxCopy := *index
			idxCopy.ExpireAfterSeconds = &maxDuration
			index = &idxCopy
			lg.Info("Create TTL index with modified expireAfterSeconds value: " + index.Name)
		}

		if index.Hidden != nil && *index.Hidden {
			idxCopy := *index
			idxCopy.Hidden = nil
			index = &idxCopy
			lg.Info("Create hidden index as unhidden: " + index.Name)
		}

		if index.Collation == nil {
			lg.Info("Create index with missing collation, setting simple collation: " + index.Name)

			d := bson.D{{"locale", "simple"}}

			collation, err := bson.Marshal(d)
			if err != nil {
				return errors.Wrapf(err, "marshal simple collation for index %s.%s.%s",
					db, coll, index.Name)
			}

			idxCopy := *index
			idxCopy.Collation = collation
			index = &idxCopy
		}

		idxs = append(idxs, index)
	}

	if len(idxs) == 0 {
		return nil
	}

	// createIndexes creates a collection implicitly: a failColls run makes
	// the name its own first.
	err := c.ClaimCollection(ctx, Namespace{Database: db, Collection: coll}, false)
	if err != nil {
		return err
	}

	processedIdxs := make(map[string]error, len(idxs))

	// NOTE: [mongo.IndexView.CreateMany] uses [mongo.IndexModel]
	// which does not support `prepareUnique`.
	for _, index := range idxs {
		err := c.runAdmitted(ctx, writes(db, coll), func(ctx context.Context) error {
			err := c.target.Database(db).RunCommand(ctx, bson.D{
				{"createIndexes", coll},
				{writeConcernOption, bson.D{{"w", majorityWriteConcern}}},
				{"indexes", bson.A{index}},
			}).Err()

			return errors.Wrapf(err, "create index %s.%s.%s", db, coll, index.Name)
		})
		if err != nil {
			if IsTargetDatabaseError(err) {
				return err
			}

			processedIdxs[index.Name] = err

			continue
		}

		processedIdxs[index.Name] = nil
	}

	successfulIdxs := make([]indexCatalogEntry, 0, len(processedIdxs))
	successfulIdxNames := make([]string, 0, len(processedIdxs))

	failedIdxs := make([]*mdb.IndexSpecification, 0, len(processedIdxs))

	var idxErrors []error

	for _, idx := range indexes {
		err := processedIdxs[idx.Name]
		if err != nil {
			failedIdxs = append(failedIdxs, idx)
			idxErrors = append(idxErrors, errors.Wrap(err, "create index: "+idx.Name))

			continue
		}

		successfulIdxs = append(successfulIdxs, indexCatalogEntry{IndexSpecification: idx})
		successfulIdxNames = append(successfulIdxNames, idx.Name)
	}

	lg.Debugf("Created indexes on %s.%s: %s", db, coll, strings.Join(successfulIdxNames, ", "))

	c.lock.Lock()
	c.addIndexesToCatalog(ctx, db, coll, successfulIdxs)
	c.lock.Unlock()

	if len(idxErrors) > 0 {
		c.AddFailedIndexes(ctx, db, coll, failedIdxs)

		lg.Errorf(errors.Join(idxErrors...),
			"One or more indexes failed to create on %s.%s", db, coll)
	}

	return nil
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

	return c.runModify(ctx, Namespace{Database: db, Collection: coll}, func(ctx context.Context) error {
		err := c.target.Database(db).RunCommand(ctx, cmd).Err()

		return errors.Wrapf(err, "modify capped collection %s.%s", db, coll)
	})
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
	send := func(ctx context.Context) error {
		err := c.target.Database(db).RunCommand(ctx, cmd).Err()

		return errors.Wrapf(err, "modify view %s.%s", db, view)
	}

	if !c.ownsCollections() {
		return c.runModify(ctx, ns, send)
	}

	// A replayed collMod may already be on the target: the view then holds
	// the definition this collMod makes, which is the run's too.
	reflected, err := c.viewReflects(ctx, ns, viewOn, pipeline)
	if err != nil || reflected {
		if err == nil {
			err = c.refreshViewRecord(ctx, ns)
		}

		return err
	}

	err = c.runModify(ctx, ns, send)
	if err != nil {
		return err
	}

	return c.refreshViewRecord(ctx, ns)
}

// viewReflects reports whether the run's own view ns already holds the
// definition a collMod to viewOn and pipeline makes.
// Only a replayed or retried collMod may find its own outcome there; on a
// first delivery the recorded definition is required. A collMod keeps the
// collation, so the recorded one must hold too.
func (c *Catalog) viewReflects(ctx context.Context, ns Namespace, viewOn string, pipeline any) (bool, error) {
	if !isReplay(ctx) {
		return false, nil
	}

	rec, ok := c.collectionRecord(ns)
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

	return c.runModify(ctx, Namespace{Database: db, Collection: coll}, func(ctx context.Context) error {
		err := c.target.Database(db).RunCommand(ctx, cmd).Err()

		return errors.Wrapf(err, "modify changeStreamPreAndPostImages %s.%s", db, coll)
	})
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

	return c.runModify(ctx, Namespace{Database: db, Collection: coll}, func(ctx context.Context) error {
		err := c.target.Database(db).RunCommand(ctx, cmd).Err()

		return errors.Wrapf(err, "modify validation %s.%s", db, coll)
	})
}

// ModifyIndex modifies an index in the target MongoDB.
func (c *Catalog) ModifyIndex(ctx context.Context, db, coll string, mods *ModifyIndexOption) error {
	if mods.ExpireAfterSeconds != nil {
		cmd := bson.D{
			{"collMod", coll},
			{writeConcernOption, bson.D{{"w", majorityWriteConcern}}},
			{"index", bson.D{
				{"name", mods.Name},
				{"expireAfterSeconds", math.MaxInt32},
			}},
		}

		err := c.runModify(ctx, Namespace{Database: db, Collection: coll}, func(ctx context.Context) error {
			err := c.target.Database(db).RunCommand(ctx, cmd).Err()

			return errors.Wrapf(err, "modify index %s.%s.%s", db, coll, mods.Name)
		})
		if err != nil {
			return err
		}
	}

	index := c.getIndexFromCatalog(db, coll, mods.Name)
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

// Rename renames a collection in the target MongoDB. Under a failing
// resolution the caller sends only renames inside the run's scope, and the
// rename replaces its destination only when the destination is the run's
// (see collisionPolicy.overwritesOnRename); otherwise an existing destination
// is a namespace collision.
func (c *Catalog) Rename(ctx context.Context, db, coll, targetDB, targetColl string) error {
	lg := log.Ctx(ctx)

	to := Namespace{Database: targetDB, Collection: targetColl}
	if c.ownsCollections() {
		err := c.renameOwned(ctx, Namespace{Database: db, Collection: coll}, to)
		if err != nil {
			return err
		}

		lg.Debugf("Renamed collection %s.%s to %s", db, coll, to)

		return nil
	}
	dropTarget := c.policy.overwritesOnRename(c, to)

	opts := bson.D{
		{"renameCollection", db + "." + coll},
		{writeConcernOption, bson.D{{"w", majorityWriteConcern}}},
		{"to", targetDB + "." + targetColl},
		{"dropTarget", dropTarget},
	}

	admissions := []admission{
		{IntentRenameFrom, Namespace{Database: db, Collection: coll}},
		{IntentRenameTo, to},
	}
	err := c.runAdmitted(ctx, admissions, func(ctx context.Context) error {
		err := c.target.Database("admin").RunCommand(ctx, opts).Err()

		return errors.Wrapf(err, "rename collection %s.%s to %s.%s", db, coll, targetDB, targetColl)
	})
	if err != nil {
		if IsTargetDatabaseError(err) {
			return err
		}

		if !dropTarget && (mdb.IsNamespaceExists(err) || mdb.IsCommandNotSupportedOnView(err)) {
			return &TargetDatabaseError{Err: errors.Wrapf(NamespaceCollisionError{Namespaces: []string{to.String()}},
				"rename %s.%s", db, coll)}
		}

		// NamespaceNotFound is returned as is: the old name absent can be the
		// rename itself, applied by an attempt whose reply was lost, which
		// only the caller's saved target state tells apart.
		return err
	}

	lg.Debugf("Renamed collection %s.%s to %s.%s", db, coll, targetDB, targetColl)

	c.renameCollectionInCatalog(ctx, db, coll, targetDB, targetColl)

	return nil
}

// TargetNamespaceStates reads what the target lists under the names colls of
// database db, in one listing that is complete or fails. An absent name maps
// to the zero state.
func (c *Catalog) TargetNamespaceStates(
	ctx context.Context, db string, colls ...string,
) (map[string]mdb.NamespaceState, error) {
	return c.port.listCollections(ctx, db, colls) //nolint:wrapcheck
}

// ReconcileRename moves the catalog entry of db.coll to targetDB.targetColl
// for a rename the target already reflects, and under failColls its record:
// within a database the UUID stays, across databases the destination's UUID
// is read back. It sends no command.
func (c *Catalog) ReconcileRename(ctx context.Context, db, coll, targetDB, targetColl string) error {
	from := Namespace{Database: db, Collection: coll}
	to := Namespace{Database: targetDB, Collection: targetColl}

	if rec, ok := c.collectionRecord(from); ok {
		if db == targetDB {
			c.setCollectionRecord(to, rec)
		} else {
			err := c.recordCreated(ctx, to)
			if err != nil {
				return err
			}
		}

		c.deleteCollectionRecord(from)
	}

	c.renameCollectionInCatalog(ctx, db, coll, targetDB, targetColl)

	return nil
}

// DropIndex drops an index in the target MongoDB.
func (c *Catalog) DropIndex(ctx context.Context, db, coll, index string) error {
	lg := log.Ctx(ctx)

	var err error
	if c.ownsCollections() {
		err = c.dropOwnedIndex(ctx, Namespace{Database: db, Collection: coll}, index)
	} else {
		err = c.runAdmitted(ctx, writes(db, coll), func(ctx context.Context) error {
			err := c.target.Database(db).Collection(coll).Indexes().DropOne(ctx, index)

			return errors.Wrapf(err, "drop index %s.%s.%s", db, coll, index)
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
// before it copied db.coll; zero for a collection replication created.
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

// finalizeTargets collects, under the catalog read lock, the indexes finalize
// acts on. Under failColls only the run's own collections are included.
func (c *Catalog) finalizeTargets() []finalizeTarget {
	c.lock.RLock()
	defer c.lock.RUnlock()

	var targets []finalizeTarget

	for db, colls := range c.Databases {
		for coll, collEntry := range colls.Collections {
			ns := Namespace{Database: db, Collection: coll}
			if c.ownsCollections() {
				if _, ok := c.targetColls[recordKey(ns)]; !ok {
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
// only the run's own collections are finalized.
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
		nsLg := lg.With(log.NS(db, coll))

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
				Namespace: db + "." + coll,
				Name:      index.Name,
				Keys:      index.KeysDocument,
				Type:      IndexFailed,
				Reason:    err.Error(),
			})
		}
	}

	if len(unsuccessful) != 0 {
		report = append(report, c.finalizeUnsuccessfulIndexes(ctx, unsuccessful)...)
	}

	if len(idxErrors) > 0 {
		lg.Errorf(errors.Join(idxErrors...), "Finalize indexes")
	}

	sort.Slice(report, func(i, j int) bool {
		if report[i].Namespace != report[j].Namespace {
			return report[i].Namespace < report[j].Namespace
		}

		return report[i].Name < report[j].Name
	})

	return report, nil
}

// finalizeIndexOptions restores the options an index was created without.
func (c *Catalog) finalizeIndexOptions(ctx context.Context, lg log.Logger, target finalizeTarget) error {
	index := target.index
	db, coll := target.ns.Database, target.ns.Collection

	switch { // unique and prepareUnique are mutually exclusive.
	case index.Unique != nil && *index.Unique:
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

	case index.PrepareUnique != nil && *index.PrepareUnique:
		lg.Info("Convert prepareUnique index to unique: " + index.Name)

		err := c.doModifyIndexOption(ctx, db, coll, index.Name, "prepareUnique", true)
		if err != nil {
			return errors.Wrap(err, "convert to prepareUnique: "+index.Name)
		}
	}

	if index.ExpireAfterSeconds != nil {
		lg.Info("Modify index expireAfterSeconds: " + index.Name)

		err := c.doModifyIndexOption(ctx, db, coll, index.Name, "expireAfterSeconds", *index.ExpireAfterSeconds)
		if err != nil {
			return errors.Wrap(err, "modify expireAfterSeconds: "+index.Name)
		}
	}

	if index.Hidden != nil {
		lg.Info("Modify index hidden: " + index.Name)

		err := c.doModifyIndexOption(ctx, db, coll, index.Name, "hidden", index.Hidden)
		if err != nil {
			return errors.Wrap(err, "modify hidden: "+index.Name)
		}
	}

	return nil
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
	//nolint:forbidigo // Finalize operates on existing catalog entries without acquiring records.
	err := mdb.RunWithRetry(ctx, func(ctx context.Context) error {
		err := c.target.Database(db).RunCommand(ctx, bson.D{
			{"collMod", coll},
			{writeConcernOption, bson.D{{"w", majorityWriteConcern}}},
			{"index", bson.D{
				{"name", indexName},
				{propName, value},
			}},
		}).Err()

		return errors.Wrapf(err, "modify index %s.%s.%s: %s", db, coll, indexName, propName)
	}, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)
	if mdb.IsNamespaceNotFound(err) {
		log.Ctx(ctx).Warn(err.Error())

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
	lg := log.Ctx(ctx)

	spec := c.getIndexFromCatalog(db, coll, indexName)
	if spec == nil {
		return errors.Errorf("cannot recreate index: spec is nil for %s.%s.%s", db, coll, indexName)
	}

	// The drop is destructive: under failColls it is guarded by the run's
	// recorded UUID.
	var guard *bson.Binary
	if rec, ok := c.collectionRecord(Namespace{Database: db, Collection: coll}); ok {
		guard = rec.UUID
	}

	err := c.port.dropIndex(ctx, Namespace{Database: db, Collection: coll}, indexName, guard)
	switch {
	case err == nil:
	case mdb.IsCollectionUUIDMismatch(err):
		return collectionCollision(Namespace{Database: db, Collection: coll})
	case guard != nil:
		// A guarded drop that fails otherwise is final, never an index
		// outcome: the guard may be unsupported.
		return guardFailed(errors.Wrapf(err, "drop index %s.%s.%s before recreate", db, coll, indexName))
	default:
		return errors.Wrapf(err, "drop index %s.%s.%s before recreate", db, coll, indexName)
	}

	//nolint:forbidigo // Finalize recreates the existing index without acquiring a record.
	err = mdb.RunWithRetry(ctx, func(ctx context.Context) error {
		return errors.Wrapf(
			c.target.Database(db).RunCommand(ctx, bson.D{
				{"createIndexes", coll},
				{writeConcernOption, bson.D{{"w", majorityWriteConcern}}},
				{"indexes", bson.A{spec}},
			}).Err(),
			"recreate index %s.%s.%s after conflict", db, coll, indexName,
		)
	}, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)
	if err != nil {
		return err //nolint:wrapcheck // The send closure wraps the command error.
	}

	lg.Infof("Recreated index %s on %s.%s after IndexOptionsConflict", indexName, db, coll)

	return nil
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

func (c *Catalog) deleteDatabaseFromCatalog(ctx context.Context, db string) {
	c.lock.Lock()
	defer c.lock.Unlock()

	delete(c.Databases, db)
	log.Ctx(ctx).Debugf("Database deleted from catalog %s", db)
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

// ShardCollection shards a collection in the target MongoDB.
func (c *Catalog) ShardCollection(
	ctx context.Context,
	db string,
	coll string,
	shardKey bson.D,
	unique bool,
) error {
	cmd := bson.D{
		{Key: "shardCollection", Value: db + "." + coll},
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

	// shardCollection creates an absent collection: a failColls run makes the
	// name its own first.
	err := c.ClaimCollection(ctx, Namespace{Database: db, Collection: coll}, false)
	if err != nil {
		return err
	}

	err = c.runAdmitted(ctx, writes(db, coll), func(ctx context.Context) error {
		err := c.target.Database("admin").RunCommand(ctx, cmd).Err()

		return errors.Wrap(err, "shard collection")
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

// writes admits a command that writes into db.coll.
func writes(db, coll string) []admission {
	return []admission{{IntentWrite, Namespace{Database: db, Collection: coll}}}
}

// runModify sends a collMod of ns. Under failColls ns must be the run's own
// collection or view, the view's recorded definition still on the target; an
// absent name needs nothing, a collMod creates no view.
func (c *Catalog) runModify(ctx context.Context, ns Namespace, send func(context.Context) error) error {
	if !c.ownsCollections() {
		return c.runAdmitted(ctx, []admission{{IntentModify, ns}}, send)
	}

	_, owned, err := c.requireOwned(ctx, ns)
	if err != nil || !owned {
		return err
	}

	return c.send(ctx, send)
}

// send sends an admitted command with retries.
func (c *Catalog) send(ctx context.Context, fn func(context.Context) error) error {
	//nolint:forbidigo,wrapcheck // This is the admitted catalog send path; preserve the closure's error.
	return mdb.RunWithRetry(ctx, fn, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)
}
