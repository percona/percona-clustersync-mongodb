package clone

import (
	"bytes"
	"cmp"
	"context"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dustin/go-humanize"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	"golang.org/x/sync/errgroup"

	"github.com/percona/percona-clustersync-mongodb/config"
	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/log"
	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/metrics"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

// Catalog defines the catalog operations required by the clone.
type Catalog interface {
	catalog.BaseCatalog

	AddIncompleteIndexes(ctx context.Context, db, coll string, indexes []*mdb.IndexSpecification)
	AddInconsistentIndexes(ctx context.Context, db, coll string, indexes []*mdb.IndexSpecification)
	SetCollectionTimestamp(ctx context.Context, db, coll string, ts bson.Timestamp)
	PrepareDatabases(ctx context.Context, dbs []string) error
	CheckCollections(ctx context.Context, nss []catalog.Namespace) error
	CollisionResolution() catalog.CollisionResolution
	Rename(ctx context.Context, db, coll, targetDB, targetColl string) error
	// CollectionSharded reports whether the migration sharded collection db.coll
	// on the target, and whether the catalog holds it.
	CollectionSharded(db, coll string) (sharded, held bool)
}

// Options configures the clone behavior.
type Options struct {
	// WriteConcern applies to cloned documents only; nil defaults to majority.
	WriteConcern *writeconcern.WriteConcern
	// Parallelism is the number of collections to clone in parallel.
	// Default: 2 (config.DefaultCloneNumParallelCollection)
	Parallelism int
	// ReadWorkers is the number of read workers during clone.
	// Default: auto (0 = runtime.NumCPU()/4)
	ReadWorkers int
	// InsertWorkers is the number of insert workers during clone.
	// Default: auto (0 = runtime.NumCPU()*2)
	InsertWorkers int
	// SegmentSizeBytes is the segment size for clone operations in bytes.
	// Default: auto (0 = calculated per collection)
	SegmentSizeBytes int64
	// ReadBatchSizeBytes is the read batch size during clone in bytes.
	// Default: ~47.5MB (config.DefaultCloneReadBatchSizeBytes)
	ReadBatchSizeBytes int32
	// SkipPresplit, when true, still shards the target collection with the source
	// key but skips pre-splitting and keeps the native chunk layout.
	// Default: false.
	SkipPresplit bool
}

// Clone handles the cloning of data from a source MongoDB to a target MongoDB.
type Clone struct {
	source   *mongo.Client // Source MongoDB client
	target   *mongo.Client // Target MongoDB client
	catalog  Catalog       // Catalog for managing collections and indexes
	resolver sel.Resolver  // Namespace resolver
	// holds serializes clone tasks by source namespace for their target copies.
	holds   nameHolds
	options *Options // Clone options

	targetIsSharded bool

	lock     sync.Mutex
	err      error // Error encountered during the cloning process
	starting bool  // Start is preparing; a concurrent Start is rejected

	doneCh chan struct{}

	// namespaces is the clone inventory Start collected.
	namespaces []namespaceInfo
	// startSaver saves a checkpoint of the migration; see [Clone.SetStartSaver].
	startSaver func(ctx context.Context) error

	sizeMap    sizeMap
	totalSize  uint64        // Estimated total bytes to be cloned
	copiedSize atomic.Uint64 // Bytes copied so far

	startTS  bson.Timestamp // Source cluster time anchoring the start of the clone window
	finishTS bson.Timestamp // Source cluster time ending the clone window

	startTime  time.Time
	finishTime time.Time

	// targetShardSizes tracks cumulative estimated bytes assigned to each target shard by pre-split.
	targetShardSizes *shardSizes
}

// sizeMap is keyed by source namespace.
type sizeMap map[string]sizeMapElem

type sizeMapElem struct {
	UUID  *bson.Binary
	Size  uint64
	Count int64
}

type namespaceInfo struct {
	catalog.Namespace

	UUID *bson.Binary
}

// Status represents the status of the cloning process.
type Status struct {
	EstimatedTotalSizeBytes uint64 // Estimated total bytes to be copied
	CopiedSizeBytes         uint64 // Bytes copied so far

	StartTS  bson.Timestamp
	FinishTS bson.Timestamp

	StartTime  time.Time
	FinishTime time.Time

	Err error // Error encountered during the cloning process
}

//go:inline
func (s *Status) IsStarted() bool {
	return !s.StartTime.IsZero()
}

//go:inline
func (s *Status) IsRunning() bool {
	return s.IsStarted() && !s.IsFinished()
}

//go:inline
func (s *Status) IsFinished() bool {
	return !s.FinishTime.IsZero()
}

// NewClone creates a new Clone instance with the given options.
func NewClone(
	source, target *mongo.Client,
	cat Catalog,
	resolver sel.Resolver,
	opts *Options,
	targetIsSharded bool,
) *Clone {
	if opts.WriteConcern == nil {
		opts.WriteConcern = writeconcern.Majority()
	}
	log.New("clone").Infof("Config: TargetWriteConcern: %v", opts.WriteConcern.W)

	return &Clone{
		source:           source,
		target:           target,
		catalog:          cat,
		resolver:         resolver,
		options:          opts,
		doneCh:           make(chan struct{}),
		targetIsSharded:  targetIsSharded,
		targetShardSizes: newShardSizes(),
	}
}

// Checkpoint represents the checkpoint state for clone recovery.
type Checkpoint struct {
	TotalSize  uint64 `bson:"totalSize,omitempty"`
	CopiedSize uint64 `bson:"copiedSize,omitempty"`

	StartTS  bson.Timestamp `bson:"startTS,omitempty"`
	FinishTS bson.Timestamp `bson:"finishTS,omitempty"`

	StartTime  time.Time `bson:"startTime,omitempty"`
	FinishTime time.Time `bson:"finishTime,omitempty"`

	Error string `bson:"error,omitempty"`
}

func (c *Clone) Checkpoint() *Checkpoint {
	c.lock.Lock()
	defer c.lock.Unlock()

	if c.startTime.IsZero() && c.err == nil {
		return nil
	}

	cp := &Checkpoint{
		TotalSize:  c.totalSize,
		CopiedSize: c.copiedSize.Load(),
		StartTS:    c.startTS,
		FinishTS:   c.finishTS,
		StartTime:  c.startTime,
		FinishTime: c.finishTime,
	}
	if c.err != nil {
		cp.Error = c.err.Error()
	}

	return cp
}

func (c *Clone) Recover(cp *Checkpoint) error {
	c.lock.Lock()
	defer c.lock.Unlock()

	if !c.startTS.IsZero() {
		return errors.New("cannot restore: already used")
	}

	c.totalSize = cp.TotalSize // XXX: re-calculate
	c.copiedSize.Store(cp.CopiedSize)
	c.startTS = cp.StartTS
	c.finishTS = cp.FinishTS
	c.startTime = cp.StartTime
	c.finishTime = cp.FinishTime

	if cp.Error != "" {
		c.err = errors.New(cp.Error)
	}

	return nil
}

// Status returns the current status of the cloning process.
func (c *Clone) Status() Status {
	c.lock.Lock()
	defer c.lock.Unlock()

	return Status{
		EstimatedTotalSizeBytes: c.totalSize,
		CopiedSizeBytes:         c.copiedSize.Load(),
		StartTS:                 c.startTS,
		FinishTS:                c.finishTS,
		StartTime:               c.startTime,
		FinishTime:              c.finishTime,
		Err:                     c.err,
	}
}

// ResetError clears any error stored in the Clone instance.
func (c *Clone) ResetError() {
	c.lock.Lock()
	defer c.lock.Unlock()

	c.err = nil
}

func (c *Clone) Done() <-chan struct{} {
	c.lock.Lock()
	defer c.lock.Unlock()

	return c.doneCh
}

// SetStartSaver installs save, which saves a checkpoint of the migration and returns
// once it is acknowledged. [Clone.Start] calls it after marking the clone
// started and before the first copy write, so a migration restored after that write
// finds the clone interrupted instead of cloning again into its own partial
// copy.
func (c *Clone) SetStartSaver(save func(ctx context.Context) error) {
	c.lock.Lock()
	defer c.lock.Unlock()

	c.startSaver = save
}

// Start captures the oplog anchor and clone inventory, checks target namespace
// limits, prepares target databases and checks collection occupancy under
// failColls, then saves the started clone (see [Clone.SetStartSaver]) before
// copying. A failed start leaves the clone unstarted.
//
// Start reserves the clone before preparing, so a concurrent Start is rejected
// before it can replace the anchor, the clone inventory or the database claims.
func (c *Clone) Start(ctx context.Context) error {
	c.lock.Lock()
	err := c.checkStartableLocked()
	if err == nil {
		c.starting = true
	}
	c.lock.Unlock()

	if err != nil {
		return err
	}

	defer func() {
		c.lock.Lock()
		c.starting = false
		c.lock.Unlock()
	}()

	ctx = log.New("clone").WithContext(ctx)

	namespaces, err := c.prepare(ctx)
	if err != nil {
		return err
	}

	err = c.checkTarget(ctx, namespaces)
	if err != nil {
		return err
	}

	err = c.saveStarted(ctx, namespaces)
	if err != nil {
		return err
	}

	log.New("clone").Info("Starting clone")

	go c.runToCompletion(ctx)

	return nil
}

func (c *Clone) checkStartableLocked() error {
	if c.err != nil {
		return errors.Wrap(c.err, "cannot start due an existing error")
	}

	if !c.finishTime.IsZero() {
		return errors.New("already completed")
	}

	if !c.startTime.IsZero() {
		return errors.New("already started")
	}

	if c.starting {
		return errors.New("already starting")
	}

	return nil
}

// prepare captures the oplog anchor and the clone inventory.
func (c *Clone) prepare(ctx context.Context) ([]namespaceInfo, error) {
	lg := log.Ctx(ctx)

	// Use appendOplogNote, not ping: the note is newer than every change that
	// finished before the start, on every shard. ping can return the time of the
	// last one, and replaying it can fail the migration: a rename into scope does.
	startTS, err := c.sourceTime(ctx, mdb.AdvanceClusterTime)
	if err != nil {
		return nil, errors.Wrap(err, "startTS: advance source cluster time")
	}

	// A write can take a cluster time before startTS and still be open. The change
	// stream that starts at startTS never delivers it, so the inventory and the
	// scan must see it. See PCSM-241 and PCSM-408.
	err = mdb.WaitForOpenWrites(ctx, c.source)
	if err != nil {
		return nil, errors.Wrap(err, "startTS: wait for open source writes")
	}

	c.lock.Lock()
	c.startTS = startTS
	c.lock.Unlock()

	err = c.collectSizeMap(ctx)
	if err != nil {
		return nil, errors.Wrap(err, "get size map")
	}

	// init metrics
	metrics.AddCopyReadSize(0)
	metrics.AddCopyInsertSize(0)
	metrics.AddCopyReadDocumentCount(0)
	metrics.AddCopyInsertDocumentCount(0)
	metrics.SetCopyReadBatchDurationSeconds(0)
	metrics.SetCopyInsertBatchDurationSeconds(0)
	metrics.SetEstimatedTotalSizeBytes(c.totalSize)

	lg.With(log.Size(c.totalSize)).
		Infof("Estimated Total Size %s", humanize.Bytes(c.totalSize))

	namespaces, err := c.listPrioritizedNamespaces()
	if err != nil {
		return nil, errors.Wrap(err, "list prioritized namespaces")
	}

	return namespaces, nil
}

// sourceTime returns the source's cluster time as read takes it. The clone can't
// go on without it, so a source that is locked or out of reach for a moment is
// asked again.
func (c *Clone) sourceTime(
	ctx context.Context, read func(context.Context, *mongo.Client) (bson.Timestamp, error),
) (bson.Timestamp, error) {
	var ts bson.Timestamp

	err := mdb.RunRepeatable(ctx, func(ctx context.Context) error {
		var err error
		ts, err = read(ctx, c.source)

		return err
	})

	return ts, err //nolint:wrapcheck // The callers add which time they take.
}

// sizeCollector gathers the inventory of the source collections from
// concurrent readers.
type sizeCollector struct {
	mu    sync.Mutex
	sizes sizeMap
	total uint64
}

func (s *sizeCollector) add(ns string, elem sizeMapElem) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.sizes[ns] = elem
	s.total += elem.Size
}

// sizeReadersPerCPU sets how many databases, and how many collections of each,
// are read for their sizes at a time.
const sizeReadersPerCPU = 2

func (c *Clone) collectSizeMap(ctx context.Context) error {
	databases, err := mdb.ListDatabaseNames(ctx, c.source)
	if err != nil {
		return errors.Wrap(err, "list database names")
	}

	dbGrp, dbGrpCtx := errgroup.WithContext(ctx)
	dbGrp.SetLimit(runtime.NumCPU() * sizeReadersPerCPU)

	collected := &sizeCollector{sizes: make(sizeMap)}

	for _, db := range databases {
		if db == config.PCSMDatabase {
			continue
		}

		dbGrp.Go(func() error {
			return c.collectDatabaseSizes(dbGrpCtx, db, collected)
		})
	}

	err = dbGrp.Wait()
	if err != nil {
		return errors.Wrap(err, "collect databases")
	}

	c.lock.Lock()
	c.sizeMap = collected.sizes
	c.totalSize = collected.total
	c.lock.Unlock()

	return nil
}

// collectDatabaseSizes adds every selected collection and view of db to
// collected.
func (c *Clone) collectDatabaseSizes(ctx context.Context, db string, collected *sizeCollector) error {
	lg := log.Ctx(ctx)

	collSpecs, err := mdb.ListCollectionSpecs(ctx, c.source, db)
	if err != nil {
		return errors.Wrap(err, "listCollections")
	}

	collGrp, collGrpCtx := errgroup.WithContext(ctx)
	collGrp.SetLimit(runtime.NumCPU() * sizeReadersPerCPU)

	for _, spec := range collSpecs {
		if spec.Type == mdb.TypeTimeseries {
			lg.With(log.NS(db, spec.Name)).
				Warnf("Timeseries is not supported: %q. skipping", db+"."+spec.Name)

			continue
		}

		if !c.resolver.Scope().Selected(db, spec.Name) {
			lg.With(log.NS(db, spec.Name)).Infof("Namespace %q excluded", db+"."+spec.Name)

			continue
		}

		lg.With(nsAttrs(c.resolver, catalog.Namespace{Database: db, Collection: spec.Name})...).
			Infof("Namespace %q included", db+"."+spec.Name)

		collGrp.Go(func() error {
			return c.collectCollectionSize(collGrpCtx, db, spec, collected)
		})
	}

	err = collGrp.Wait()
	if err != nil {
		return errors.Wrapf(err, "collect collections for %q", db)
	}

	return nil
}

// collectCollectionSize adds one collection or view to collected. A collection
// dropped since it was listed is left out.
func (c *Clone) collectCollectionSize(
	ctx context.Context,
	db string,
	spec mdb.CollectionSpecification,
	collected *sizeCollector,
) error {
	ns := db + "." + spec.Name
	if spec.Type == mdb.TypeView {
		collected.add(ns, sizeMapElem{})

		return nil
	}

	stats, err := mdb.GetCollStats(ctx, c.source, db, spec.Name, nil)
	if err != nil {
		if errors.Is(err, mdb.ErrNotFound) {
			return nil
		}

		return errors.Wrapf(err, "get collection stats for %q", ns)
	}

	collected.add(ns, sizeMapElem{
		UUID:  spec.UUID,
		Size:  uint64(stats.Size), //nolint:gosec // A collection size is not negative.
		Count: stats.Count,
	})

	return nil
}

func (c *Clone) listPrioritizedNamespaces() ([]namespaceInfo, error) {
	namespaces := []namespaceInfo{}

	for ns, elem := range c.sizeMap {
		namespace, err := catalog.ParseNamespace(ns)
		if err != nil {
			return nil, errors.Wrapf(err, "parse namespace %q", ns)
		}

		namespaces = append(namespaces, namespaceInfo{
			Namespace: namespace,
			UUID:      elem.UUID,
		})
	}

	// sort from larger to smaller
	slices.SortFunc(namespaces, func(a, b namespaceInfo) int {
		return cmp.Compare(c.sizeMap[b.Namespace.String()].Size, c.sizeMap[a.Namespace.String()].Size)
	})

	return namespaces, nil
}

// checkTarget checks that the target can take the clone inventory, and prepares
// its databases.
func (c *Clone) checkTarget(ctx context.Context, namespaces []namespaceInfo) error {
	err := c.checkTargetNamespaces(ctx, namespaces, c.isShardedOnSource)
	if err != nil {
		return errors.Wrap(err, "check target namespaces")
	}

	dbs := make([]string, 0, len(namespaces))
	for _, ns := range namespaces {
		dbs = append(dbs, ns.Database)
	}

	slices.Sort(dbs)

	err = c.catalog.PrepareDatabases(ctx, slices.Compact(dbs))
	if err != nil {
		return errors.Wrap(err, "check target databases")
	}

	nss := make([]catalog.Namespace, 0, len(namespaces))
	for _, ns := range namespaces {
		nss = append(nss, ns.Namespace)
	}

	err = c.catalog.CheckCollections(ctx, nss)

	return errors.Wrap(err, "check target collections")
}

// saveStarted marks the clone as started and saves its checkpoint. It undoes the
// mark when the save fails.
func (c *Clone) saveStarted(ctx context.Context, namespaces []namespaceInfo) error {
	c.lock.Lock()
	c.namespaces = namespaces
	c.startTime = time.Now()
	save := c.startSaver
	c.lock.Unlock()

	// The save captures the clone's checkpoint, which takes c.lock.
	if save == nil {
		return nil
	}

	err := save(ctx)
	if err != nil {
		c.lock.Lock()
		c.namespaces = nil
		c.startTime = time.Time{}
		c.lock.Unlock()

		return errors.Wrap(err, "save started clone")
	}

	return nil
}

// runToCompletion runs the clone and publishes its outcome. Cancellation leaves
// the clone interrupted: it is discarded with its pipeline, never continued.
func (c *Clone) runToCompletion(ctx context.Context) {
	lg := log.New("clone")

	err := c.run(ctx)

	c.lock.Lock()
	defer c.lock.Unlock()

	close(c.doneCh)

	if err != nil && ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		lg.With(log.Elapsed(time.Since(c.startTime)), log.Size(c.copiedSize.Load())).
			Info("Clone canceled with its tenure")

		return
	}

	if err != nil {
		c.err = err
	}

	c.finishTime = time.Now()
	elapsed := c.finishTime.Sub(c.startTime)

	if err != nil {
		lg.With(log.Elapsed(elapsed)).
			Errorf(err, "Clone has failed: %s in %s",
				humanize.Bytes(c.copiedSize.Load()), elapsed.Round(time.Second))

		return
	}

	lg.With(log.Elapsed(elapsed), log.Size(c.copiedSize.Load())).
		Infof("Clone completed: %s in %s",
			humanize.Bytes(c.copiedSize.Load()), elapsed.Round(time.Second))
}

func (c *Clone) run(ctx context.Context) error {
	lg := log.New("clone")
	ctx = lg.WithContext(ctx)

	c.lock.Lock()
	namespaces := c.namespaces
	c.lock.Unlock()

	if len(namespaces) != 0 {
		err := c.doClone(ctx, namespaces)
		if err != nil {
			return errors.Wrap(err, "copy")
		}
	} else {
		lg.Warn("No collection to clone")
	}

	finishTS, err := c.sourceTime(ctx, mdb.ClusterTime)
	if err != nil {
		return errors.Wrap(err, "finishTS: get source cluster time")
	}

	c.lock.Lock()
	c.finishTS = finishTS
	c.lock.Unlock()

	return nil
}

func (c *Clone) doClone(ctx context.Context, namespaces []namespaceInfo) error {
	cloneLogger := log.Ctx(ctx)

	numParallelCollections := c.options.Parallelism
	if numParallelCollections < 1 {
		numParallelCollections = config.DefaultCloneNumParallelCollection
	}

	cloneLogger.Debugf("NumParallelCollections: %d", numParallelCollections)

	// One attempt-wide context for the manager and every collection. Inserts
	// run on the manager's context, not the collection's, so the first fatal
	// error cancels them too and the failing task can drain its progress and
	// return. The execution's own context is left alone: cancellation there ends the
	// tenure, cancellation here is a failure.
	attemptCtx, cancelAttempt := context.WithCancelCause(ctx)
	defer cancelAttempt(nil)

	copyManager := NewCopyManager(attemptCtx, c.source, c.target, c.resolver, CopyManagerOptions{
		WriteConcern:       c.options.WriteConcern,
		NumReadWorkers:     c.options.ReadWorkers,
		NumInsertWorkers:   c.options.InsertWorkers,
		SegmentSizeBytes:   c.options.SegmentSizeBytes,
		ReadBatchSizeBytes: c.options.ReadBatchSizeBytes,
	})
	defer copyManager.Close()

	eg, grpCtx := errgroup.WithContext(attemptCtx)
	eg.SetLimit(numParallelCollections)

	for _, task := range namespaces {
		eg.Go(func() error {
			return c.cloneTask(grpCtx, copyManager, cancelAttempt, task)
		})
	}

	err := eg.Wait()

	// A fatal error aborts the attempt with itself as the cause. A sibling
	// task can return the resulting cancellation before the failing task has
	// drained its progress, and the group keeps whichever returned first; on a
	// live execution, report the cause rather than the cancellation.
	if ctx.Err() == nil && errors.Is(err, context.Canceled) {
		cause := context.Cause(attemptCtx)
		if !errors.Is(cause, context.Canceled) {
			err = cause
		}
	}

	return err
}

// cloneTask copies one clone inventory entry to completion, following a rename of
// the source collection, and commits the task's accounting only once the
// whole task succeeded.
//
// ctx carries the clone's logger, which names no namespace. The task scopes
// it to the name it copies, and again from ctx once it follows a rename, so a
// line names the collection once, under its current name.
func (c *Clone) cloneTask(
	ctx context.Context, copyManager *CopyManager, abort func(error), task namespaceInfo,
) error {
	for {
		next, renamed, err := c.cloneUnderName(ctx, copyManager, abort, task)
		if err != nil || !renamed {
			return err
		}

		task = next
	}
}

// cloneUnderName copies ns under its current name. When the source collection
// was renamed meanwhile, it drops the copy and returns the inventory entry
// under the new name and true: the collection is to be cloned again.
// Otherwise the task is committed.
func (c *Clone) cloneUnderName(
	ctx context.Context, copyManager *CopyManager, abort func(error), ns namespaceInfo,
) (namespaceInfo, bool, error) {
	lg := log.Ctx(ctx).With(nsAttrs(c.resolver, ns.Namespace)...)
	ctx = lg.WithContext(ctx)

	// The attempt is aborted with the error this task returns, so a sibling's
	// cancellation cannot stand in for it.
	abortTask := func(cause error) { abort(errors.Wrap(cause, ns.String())) }

	// A task works on its target name alone: a sibling whose collection was
	// renamed onto it waits for it, then works on the migration's own copy.
	release, err := c.holds.hold(ctx, ns.Namespace)
	if err != nil {
		return ns, false, errors.Wrap(err, ns.String())
	}
	defer release()

	for {
		copied, missing, err := c.copyOnce(ctx, copyManager, abortTask, ns)
		if err != nil {
			return ns, false, errors.Wrap(err, ns.String())
		}

		// Resolve the inventory's collection generation by UUID after each copy.
		name, err := c.nameToCopyAgain(ctx, ns, missing)
		if err != nil {
			return ns, false, err
		}

		switch name {
		case "":
			if missing {
				return ns, false, c.forgetGoneCollection(ctx, ns, copied)
			}

			c.commitTask(ctx, ns, copied)

			return ns, false, nil

		case ns.Collection:
			lg.Infof("Collection %s is back under its name; copying it again", ns.Namespace)

			c.forgetCopied(ns, copied)

		default:
			return c.followRename(ctx, ns, name, copied)
		}
	}
}

// copyOnce copies ns and returns the bytes of the copy left on the target. It
// reports true when the collection didn't have its name for all of it: that copy
// isn't whole, and the caller removes it or copies the collection again.
func (c *Clone) copyOnce(
	ctx context.Context, copyManager *CopyManager, abort func(error), ns namespaceInfo,
) (uint64, bool, error) {
	copied, err := c.doCollectionClone(ctx, copyManager, abort, ns)

	if errors.As(err, &NamespaceNotFoundError{}) {
		return copied, true, nil
	}

	if err != nil {
		return 0, false, err
	}

	return copied, false, nil
}

// doCollectionClone copies one collection and returns the bytes it added to
// copiedSize, so the caller can roll them back when the task fails. On the
// first fatal progress error it aborts the attempt but keeps draining the
// progress channel to closure, so no producer blocks on a send.
func (c *Clone) doCollectionClone(
	ctx context.Context,
	copyManager *CopyManager,
	abort func(error),
	task namespaceInfo,
) (uint64, error) {
	lg := log.Ctx(ctx) // the task's, which names ns
	ns := task.Namespace

	c.lock.Lock()
	nsSize := c.sizeMap[ns.String()]
	c.lock.Unlock()

	lg.With(log.Count(nsSize.Count), log.Size(nsSize.Size)).
		Debugf("Starting %q collection clone: %d documents (%s)", // QA matches this line
			ns, nsSize.Count, humanize.Bytes(nsSize.Size))

	startedAt := time.Now()

	capturedAt, err := c.captureCopyTime(ctx, ns.Database)
	if err != nil {
		return 0, err
	}

	spec, err := c.taskCollectionSpec(ctx, task)
	if err != nil {
		return 0, err
	}

	err = c.createOnTarget(ctx, ns, spec)
	if err != nil {
		return 0, err
	}

	c.catalog.SetCollectionTimestamp(ctx, ns.Database, ns.Collection, capturedAt)

	if spec.UUID != nil {
		c.catalog.SetCollectionUUID(ctx, ns.Database, ns.Collection, spec.UUID)
	}

	progress := &copyProgress{lg: lg, ns: ns, abort: abort, loggedAt: time.Now()}

	for update := range copyManager.Start(ctx, ns, spec) {
		if progress.add(update) {
			c.copiedSize.Add(update.SizeBytes)
		}
	}

	progress.logPending()

	err = progress.err()
	if err != nil {
		return progress.size, err
	}

	progress.logCloned(time.Since(startedAt))

	return progress.size, nil
}

// captureCopyTime returns the cluster time at which the copy of a collection of
// database db begins. Catch-up skips a DDL up to it as part of the copy. One that
// took an earlier cluster time can still be open, so it returns only once those
// are over, and the copy includes them. See PCSM-408.
func (c *Clone) captureCopyTime(ctx context.Context, db string) (bson.Timestamp, error) {
	capturedAt, err := c.sourceTime(ctx, mdb.ClusterTime)
	if err != nil {
		return bson.Timestamp{}, errors.Wrap(err, "get source cluster time")
	}

	err = mdb.WaitForOpenWrites(ctx, c.source)
	if err != nil {
		return bson.Timestamp{}, errors.Wrap(err, "wait for open source writes")
	}

	// movePrimary creates a collection anew long before it replaces the old one.
	// With a copy of the old one in between, catch-up skips the create, and then
	// every event of the new one. After the move the task doesn't find the old one.
	err = mdb.WaitForMovePrimary(ctx, c.source, db)
	if err != nil {
		return bson.Timestamp{}, errors.Wrap(err, "wait for movePrimary")
	}

	return capturedAt, nil
}

// taskCollectionSpec reads the source collection task copies. It returns
// [NamespaceNotFoundError] when another generation holds the name.
func (c *Clone) taskCollectionSpec(ctx context.Context, task namespaceInfo) (*mdb.CollectionSpecification, error) {
	ns := task.Namespace

	spec, err := mdb.GetCollectionSpec(ctx, c.source, ns.Database, ns.Collection)
	if err != nil {
		if errors.Is(err, mdb.ErrNotFound) {
			return nil, NamespaceNotFoundError{ns.Database, ns.Collection}
		}

		return nil, errors.Wrap(err, "$collStats")
	}

	// The task tracks a collection generation by its source UUID. A different
	// UUID under this name belongs to another generation. Leave the task's
	// collection to the caller's UUID lookup; catch-up handles the replacement's
	// own events. A missing UUID alone does not prove a drop (movePrimary).
	if task.UUID != nil && spec.UUID != nil && !bytes.Equal(spec.UUID.Data, task.UUID.Data) {
		return nil, NamespaceNotFoundError{ns.Database, ns.Collection}
	}

	if spec.Type == mdb.TypeTimeseries {
		return nil, catalog.ErrTimeseriesUnsupported
	}

	// The same for a collection that took a view's name, and for a view that took
	// a collection's. A view has no UUID, so a view's task could not follow the
	// collection if it is renamed again. A collection's task would copy a view,
	// which has no documents, and be done if its collection is back by then.
	if (task.UUID == nil) != (spec.Type == mdb.TypeView) {
		return nil, NamespaceNotFoundError{ns.Database, ns.Collection}
	}

	return spec, nil
}

// createOnTarget creates collection ns with its indexes on the target, sharded
// when the source is.
func (c *Clone) createOnTarget(ctx context.Context, ns catalog.Namespace, spec *mdb.CollectionSpecification) error {
	lg := log.Ctx(ctx)

	err := c.createCollection(ctx, ns, spec)
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			lg.Errorf(err, "Failed to create %q collection", ns.String())
		}

		return errors.Wrap(err, "createCollection")
	}

	if spec.Type == mdb.TypeCollection {
		err = c.createIndexes(ctx, ns)
		if err != nil {
			return errors.Wrap(err, "create indexes")
		}
	}

	lg.Infof("Collection %q created", ns.String())

	if c.targetIsSharded && spec.UUID != nil {
		return c.shardCollection(ctx, ns, spec.UUID)
	}

	return nil
}

func (c *Clone) createCollection(
	ctx context.Context,
	ns catalog.Namespace,
	spec *mdb.CollectionSpecification,
) error {
	if spec.Type == mdb.TypeTimeseries {
		return catalog.ErrTimeseriesUnsupported
	}

	var createOptions catalog.CreateCollectionOptions

	err := bson.Unmarshal(spec.Options, &createOptions)
	if err != nil {
		return errors.Wrap(err, "unmarshal options")
	}

	err = c.vacateForeignCopy(ctx, ns, spec.UUID)
	if err != nil {
		return err
	}

	err = c.catalog.DropCollection(ctx, ns.Database, ns.Collection)
	if err != nil {
		return errors.Wrap(err, "ensure no collection before create")
	}

	err = c.catalog.CreateCollection(ctx, ns.Database, ns.Collection, &createOptions)
	if err != nil {
		return errors.Wrap(err, "create collection")
	}

	return nil
}

// maxVacateChain bounds how many copies one task moves out of each other's way.
const maxVacateChain = 16

// errCrossedRenames fails a clone whose copies were renamed onto each other
// in a way it cannot untangle without overwriting one: a new migration copies them
// as they are then.
var errCrossedRenames = errors.New("collections renamed onto each other during the clone")

// vacateForeignCopy clears ns of another task's copy before a task copies the
// source collection with uuid there: a collection renamed onto a name whose
// earlier collection a sibling already copied. The sibling's copy follows its
// source collection to the name it has now, after that name is cleared the
// same way; it goes when its collection is gone or, under a failing
// resolution, left the scope. A copy is never overwritten: a name another task
// holds, a chain that comes back to itself or one too long fails the clone.
// Catch-up then finds the renames reflected.
func (c *Clone) vacateForeignCopy(ctx context.Context, ns catalog.Namespace, uuid *bson.Binary) error {
	return c.vacate(ctx, ns, uuid, 0)
}

func (c *Clone) vacate(ctx context.Context, ns catalog.Namespace, uuid *bson.Binary, depth int) error {
	other, ok := c.foreignCopy(ns, uuid)
	if !ok {
		return nil
	}

	if depth >= maxVacateChain {
		return errors.Wrapf(errCrossedRenames, "too many copies in the way of %q", ns)
	}

	// This hop acts on the copy under ns: its lines name ns, scoped from the
	// clone's logger. The caller's names the task's collection, or the
	// previous hop's.
	lg := log.New("clone").With(nsAttrs(c.resolver, ns)...)

	dest, follows, err := c.copyDestination(lg.WithContext(ctx), ns, *other)
	if err != nil || !follows {
		return err
	}

	// The check comes before the recursion, which drops or moves another copy.
	err = c.checkCopyMove(ns, dest)
	if err != nil {
		return err
	}

	release, ok := c.holds.tryHold(dest)
	if !ok {
		return errors.Wrapf(errCrossedRenames, "the copy under %q belongs under %q, which another task holds",
			ns, dest)
	}
	defer release()

	err = c.vacate(ctx, dest, other, depth+1)
	if err != nil {
		return err
	}

	if c.catalog.CollectionExists(dest.Database, dest.Collection) {
		return errors.Wrapf(errCrossedRenames, "the copy under %q belongs under %q, which holds another copy",
			ns, dest)
	}

	lg.Infof("Copy under %q follows its source collection to %q", ns, dest)

	err = c.catalog.Rename(lg.WithContext(ctx), ns.Database, ns.Collection, dest.Database, dest.Collection)

	return errors.Wrapf(err, "move the copy under %q to %q", ns, dest)
}

// foreignCopy returns the source UUID of the copy under ns when it is of
// another collection than the one with uuid. uuid is nil for a view, which has
// none: a copy with one is of a collection.
func (c *Clone) foreignCopy(ns catalog.Namespace, uuid *bson.Binary) (*bson.Binary, bool) {
	other, ok := c.catalog.CollectionUUID(ns.Database, ns.Collection)
	if !ok || other == nil || uuid != nil && bytes.Equal(other.Data, uuid.Data) {
		return nil, false
	}

	return other, true
}

// copyDestination returns the name that the collection with uuid, copied under
// ns, has on the source now. When there is none to move the copy to, it drops
// the copy and returns false. The copy's own task is done and won't look again,
// so the name is settled first (see settledSourceName).
func (c *Clone) copyDestination(
	ctx context.Context, ns catalog.Namespace, uuid bson.Binary,
) (catalog.Namespace, bool, error) {
	lg := log.Ctx(ctx)

	copied := namespaceInfo{Namespace: ns, UUID: &uuid}

	name, err := c.currentSourceName(ctx, copied)
	if err == nil {
		name, err = c.settledSourceName(ctx, copied, name)
	}

	if err != nil {
		return catalog.Namespace{}, false, errors.Wrapf(err, "find the collection copied under %q", ns)
	}

	if name == "" {
		err = c.checkNotMoved(ctx, copied)
		if err != nil {
			return catalog.Namespace{}, false, err
		}

		lg.Infof("Copy of a collection dropped on the source is removed from %q", ns)

		err = c.catalog.DropCollection(ctx, ns.Database, ns.Collection)

		return catalog.Namespace{}, false, errors.Wrapf(err, "drop copy of a dropped collection under %q", ns)
	}

	dest := catalog.Namespace{Database: ns.Database, Collection: name}
	if c.catalog.CollisionResolution().Fails() && !c.resolver.Scope().Selected(dest.Database, dest.Collection) {
		lg.Infof("Copy under %q left the replicated namespaces as %q; dropped", ns, dest)

		err = c.catalog.DropCollection(ctx, ns.Database, ns.Collection)

		return catalog.Namespace{}, false, errors.Wrapf(err, "drop copy under %q", ns)
	}

	return dest, true, nil
}

// checkCopyMove reports whether the target can hold the copy under ns as dest
// under the mapping. The limit is the copy's own, as for a replicated rename:
// the source can have renamed dest again, and then reads as unsharded.
func (c *Clone) checkCopyMove(ns, dest catalog.Namespace) error {
	limit := sel.MaxNamespaceBytes
	if sharded, held := c.catalog.CollectionSharded(ns.Database, ns.Collection); c.targetIsSharded && held && sharded {
		limit = sel.MaxShardedNamespaceBytes
	}

	err := c.resolver.CheckTargetNamespace(dest.Database, dest.Collection, limit)

	return errors.Wrap(err, "check target namespaces")
}

func (c *Clone) createIndexes(ctx context.Context, ns catalog.Namespace) error {
	indexes, err := mdb.ListIndexes(ctx, c.source, ns.Database, ns.Collection)
	if errors.Is(err, mdb.ErrNotFound) {
		return errors.Wrap(NamespaceNotFoundError{ns.Database, ns.Collection}, "list indexes")
	}

	if err != nil {
		return errors.Wrap(err, "list indexes")
	}

	unfinishedBuilds, err := mdb.ListInProgressIndexBuilds(ctx,
		c.source, ns.Database, ns.Collection)
	if err != nil {
		return errors.Wrap(err, "list in-progress index builds")
	}

	inconsistentIndexes, err := mdb.ListInconsistentIndexes(ctx,
		c.source, ns.Database, ns.Collection)
	if err != nil {
		return errors.Wrap(err, "list inconsistent indexes")
	}

	log.Ctx(ctx).Debugf("Indexes to create for %q: total=%d, unfinished=%d, inconsistent=%d",
		ns.String(), len(indexes), len(unfinishedBuilds), len(inconsistentIndexes))

	builtIndexes, incompleteIndexes := partitionIndexes(indexes, unfinishedBuilds, inconsistentIndexes)

	// CreateIndexes reports a collection that has no index at all.
	if len(builtIndexes) != 0 || len(unfinishedBuilds)+len(inconsistentIndexes) == 0 {
		err = c.catalog.CreateIndexes(ctx, ns.Database, ns.Collection, builtIndexes)
		if err != nil {
			return errors.Wrap(err, "create indexes")
		}
	}

	if len(incompleteIndexes) != 0 {
		c.catalog.AddIncompleteIndexes(ctx, ns.Database, ns.Collection, incompleteIndexes)
	}

	if len(inconsistentIndexes) != 0 {
		c.catalog.AddInconsistentIndexes(ctx, ns.Database, ns.Collection, inconsistentIndexes)
	}

	return nil
}

// partitionIndexes returns the built and the unfinished ones of indexes, without
// the inconsistent ones.
func partitionIndexes(
	indexes []*mdb.IndexSpecification, unfinishedBuilds []string, inconsistentIndexes []*mdb.IndexSpecification,
) ([]*mdb.IndexSpecification, []*mdb.IndexSpecification) {
	// Inconsistent index specs come from $indexStats, which sees indexes
	// that mongos `listIndexes` may hide. Skip those names when partitioning
	// the mongos-visible list so we don't add the same index twice.
	inconsistentNames := make(map[string]struct{}, len(inconsistentIndexes))
	for _, idx := range inconsistentIndexes {
		inconsistentNames[idx.Name] = struct{}{}
	}

	builtIndexesCap := max(len(indexes)-len(unfinishedBuilds)-len(inconsistentNames), 0)

	builtIndexes := make([]*mdb.IndexSpecification, 0, builtIndexesCap)
	incompleteIndexes := make([]*mdb.IndexSpecification, 0, len(unfinishedBuilds))

	for _, index := range indexes {
		if slices.Contains(unfinishedBuilds, index.Name) {
			incompleteIndexes = append(incompleteIndexes, index)

			continue
		}

		if _, ok := inconsistentNames[index.Name]; ok {
			continue
		}

		builtIndexes = append(builtIndexes, index)
	}

	return builtIndexes, incompleteIndexes
}

// shardCollection replicates the sharding of the source collection with uuid
// onto its copy under ns: it shards the target collection with the same key and,
// for ranged keys, pre-splits the empty collection unless pre-splitting is
// disabled. By name it could find the unique shard key of another collection,
// under which the target refuses documents as duplicates.
func (c *Clone) shardCollection(ctx context.Context, ns catalog.Namespace, uuid *bson.Binary) error {
	lg := log.Ctx(ctx) // the task's, which names ns

	shInfo, err := mdb.GetShardingInfoByUUID(ctx, c.source, uuid)
	if errors.Is(err, mdb.ErrNotFound) {
		return c.checkNoChunks(ctx, ns, uuid)
	}

	if err != nil {
		return errors.Wrap(err, "get sharding info")
	}

	if !shInfo.IsSharded() {
		return nil // source collection is unsharded — nothing to replicate
	}

	// The inventory and a rename's retry were checked with an earlier reading
	// of the source: a collection sharded since then is held to the sharded
	// limit here, before the target is sent a command it would refuse.
	err = c.resolver.CheckTargetNamespace(ns.Database, ns.Collection, sel.MaxShardedNamespaceBytes)
	if err != nil {
		return err //nolint:wrapcheck // The resolver's error names both namespaces.
	}

	err = c.catalog.ShardCollection(ctx, ns.Database, ns.Collection, shInfo.ShardKey, shInfo.Unique)
	if err != nil {
		return errors.Wrap(err, "shard collection")
	}

	lg.Infof("Collection %q sharded", ns.String())

	if c.options.SkipPresplit {
		lg.Infof("Pre-split of %q skipped by configuration, keeping the native chunk layout", ns.String())

		return nil
	}

	err = presplit(ctx, c.source, c.target, c.resolver, ns, shInfo, c.targetShardSizes)
	if err != nil {
		if ctx.Err() != nil {
			return errors.Wrap(err, "presplit chunks")
		}

		// Pre-split is a placement optimization. The target keeps its existing layout,
		// possibly partially split or moved, and the balancer evens it out so cloning
		// can continue.
		lg.Warnf("Pre-split of %q failed, keeping the native chunk layout: %v", ns.String(), err)
	}

	return nil
}

// checkNoChunks returns [NamespaceNotFoundError] when the source collection with
// uuid, which config.collections doesn't list, has chunks: it is being renamed or
// dropped. MongoDB 6.0 renames a sharded collection by removing its entry and
// inserting it again.
func (c *Clone) checkNoChunks(ctx context.Context, ns catalog.Namespace, uuid *bson.Binary) error {
	chunks, err := mdb.GetChunks(ctx, c.source, uuid)
	if err != nil {
		return errors.Wrap(err, "get chunks")
	}

	if len(chunks) > 0 {
		return NamespaceNotFoundError{ns.Database, ns.Collection}
	}

	return nil
}

// copyProgress adds up the progress updates of one collection's copy and
// settles its outcome.
type copyProgress struct {
	lg    log.Logger
	ns    catalog.Namespace
	abort func(error)

	count int64
	size  uint64

	// Progress since the last log line.
	pendingCount int64
	pendingSize  uint64
	loggedAt     time.Time

	// After the first fatal error the attempt is aborted and the channel is
	// drained to closure: a producer parked on a send would otherwise pin the
	// manager's collectionsWg and Close would never return. Later errors are
	// the abort's own fallout; later byte counts are inserts that landed and
	// are rolled back by the caller.
	fatal error

	// A collection that vanished under this name before its copy began or
	// during it (renamed or dropped) is the task's own outcome, not the
	// attempt's: the caller resolves it while the other collections keep
	// copying.
	notFound error
}

// add reports whether it counted update. An error after the fatal one is not.
func (p *copyProgress) add(update CopyProgressUpdate) bool {
	if update.Err != nil {
		if p.fatal != nil {
			return false
		}

		p.settle(update)
	}

	p.count += int64(update.Count)
	p.size += update.SizeBytes
	p.pendingCount += int64(update.Count)
	p.pendingSize += update.SizeBytes

	if p.pendingSize >= humanize.GByte {
		p.logPending()
	}

	return true
}

// settle records the outcome the error of update means for the copy, and aborts
// the attempt on a fatal one.
func (p *copyProgress) settle(update CopyProgressUpdate) {
	lg, ns, err := p.lg, p.ns, update.Err

	switch {
	case mdb.IsCollectionDropped(err):
		lg.Warnf("Collection %q has been dropped during clone: %s", ns, err)

		p.notFound = errors.Wrap(NamespaceNotFoundError{ns.Database, ns.Collection}, ns.Collection)

	case mdb.IsCollectionRenamed(err):
		lg.Warnf("Collection %q has been renamed during clone: %s", ns, err)

		// The copy is not whole, even if the source takes the rename back.
		p.notFound = errors.Wrap(NamespaceNotFoundError{ns.Database, ns.Collection}, ns.Collection)

	case errors.Is(err, catalog.ErrTimeseriesUnsupported):
		lg.Warnf("Timeseries is not supported (%q)", ns)

	case errors.As(err, &NamespaceNotFoundError{}):
		lg.Warnf("Collection %q not found during clone: %s", ns, err)

		p.notFound = errors.Wrap(err, ns.Collection)

	default:
		updateLog := lg.With(
			log.Size(update.SizeBytes),
			log.Count(int64(update.Count)),
			log.Elapsed(time.Since(p.loggedAt)),
		)

		if errors.Is(err, context.Canceled) {
			updateLog.Warnf("Copy documents for collection %q is canceled: %s", ns, err)
		} else {
			updateLog.Errorf(err, "Failed to copy documents for collection %q", ns)
		}

		p.fatal = errors.Wrap(err, ns.Collection)
		p.abort(p.fatal)
	}
}

// logPending logs the progress since the last log line, if there is any.
func (p *copyProgress) logPending() {
	if p.pendingSize == 0 {
		return
	}

	now := time.Now()
	p.lg.With(
		log.Size(p.pendingSize),
		log.Count(p.pendingCount),
		log.Elapsed(now.Sub(p.loggedAt)),
	).Debugf("copied %s (%d documents processed) for %q",
		humanize.Bytes(p.pendingSize), p.pendingCount, p.ns)

	p.pendingSize = 0
	p.pendingCount = 0
	p.loggedAt = now
}

func (p *copyProgress) logCloned(elapsed time.Duration) {
	p.lg.With(
		log.Size(p.size),
		log.Count(p.count),
		log.Elapsed(elapsed),
	).Infof("Collection %q cloned: %s in %s (%d documents processed)",
		p.ns, humanize.Bytes(p.size),
		elapsed.Round(time.Second), p.count)
}

func (p *copyProgress) err() error {
	if p.fatal != nil {
		return p.fatal
	}

	return p.notFound
}

var errMovedDuringClone = errors.New("movePrimary moved the database during the clone, " +
	"and the collection can't be found again: a new migration is needed")

// forgetGoneCollection drops from the target, and from the size estimate, the
// copy of a collection that was dropped on the source while it was being copied.
// The copy has returned: no insert batch of it can recreate the collection. A
// failed drop fails the clone: a collision there is a write the migration may not
// make, and a copy left behind would be met as occupied.
func (c *Clone) forgetGoneCollection(ctx context.Context, ns namespaceInfo, copied uint64) error {
	lg := log.Ctx(ctx) // the task's, which names ns

	if c.ownsCopy(ns.Namespace, ns.UUID) {
		err := c.catalog.DropCollection(ctx, ns.Database, ns.Collection)
		if err != nil {
			return errors.Wrapf(err, "drop collection %q", ns)
		}

		lg.Infof("Collection %q has been dropped on target", ns)
	}

	c.forgetCopied(ns, copied)

	// update estimated size
	c.lock.Lock()
	c.totalSize -= c.sizeMap[ns.String()].Size
	totalSize := c.totalSize
	delete(c.sizeMap, ns.String())
	c.lock.Unlock()

	metrics.SetEstimatedTotalSizeBytes(totalSize)

	lg.With(log.Size(totalSize)).
		Infof("Estimated Total Size %s [updated]", humanize.Bytes(totalSize))

	return nil
}

// nameToCopyAgain returns the source name to copy the collection of ns under
// again, or "" when the task is done with it: its copy is whole, or the
// collection is gone. missing tells that the copy didn't find the collection.
func (c *Clone) nameToCopyAgain(ctx context.Context, ns namespaceInfo, missing bool) (string, error) {
	if ns.UUID == nil && !missing {
		return "", nil // A view can't be renamed, and its copy has no documents to miss.
	}

	name, err := c.currentSourceName(ctx, ns)
	if err != nil || name == ns.Collection && !missing {
		return "", err
	}

	name, err = c.settledSourceName(ctx, ns, name)
	if err != nil || name != "" {
		return name, err
	}

	log.Ctx(ctx).Warnf("Collection %s not found", ns.Namespace)

	if missing && ns.UUID != nil {
		return "", c.checkNotMoved(ctx, ns)
	}

	return "", nil
}

// checkNotMoved fails when movePrimary ran on the database of ns since the start
// of the clone. It gives an unsharded collection a new UUID, so a collection that
// is gone may be there still, under any name, and only a new clone finds it.
func (c *Clone) checkNotMoved(ctx context.Context, ns namespaceInfo) error {
	moved, err := mdb.PrimaryMovedSince(ctx, c.source, ns.Database, c.startTS)
	if err != nil {
		return errors.Wrapf(err, "check for a movePrimary: %s", ns)
	}

	if moved {
		return errors.Wrap(errMovedDuringClone, ns.String())
	}

	return nil
}

// settledSourceName returns what currentSourceName says once it says the same
// before and after a wait for open writes. name is what it said last.
//
// The source can still roll back a drop or a rename, and no change event tells.
// A task that ends on one, on a rename out of the migration's scope too, loses
// the collection. A copy that met one counts for nothing, whatever it reported:
// a read under a name the collection lost finds no documents instead of
// failing. See PCSM-408.
func (c *Clone) settledSourceName(ctx context.Context, ns namespaceInfo, name string) (string, error) {
	for {
		err := mdb.WaitForOpenWrites(ctx, c.source)
		if err != nil {
			return "", errors.Wrapf(err, "wait for the source drop or rename: %s", ns)
		}

		last := name

		name, err = c.currentSourceName(ctx, ns)
		if err != nil || name == last {
			return name, err
		}
	}
}

// currentSourceName returns the name the source collection of ns has now, or ""
// when there is none.
func (c *Clone) currentSourceName(ctx context.Context, ns namespaceInfo) (string, error) {
	if ns.UUID == nil {
		spec, err := mdb.GetCollectionSpec(ctx, c.source, ns.Database, ns.Collection)
		if errors.Is(err, mdb.ErrNotFound) || err == nil && spec.Type != mdb.TypeView {
			return "", nil
		}

		return ns.Collection, errors.Wrapf(err, "get view: %s", ns)
	}

	name, err := mdb.GetCollectionNameByUUID(ctx, c.source, ns.Database, *ns.UUID)
	if errors.Is(err, mdb.ErrNotFound) { // UUID gone; a drop or movePrimary can cause this.
		return "", nil
	}

	return name, errors.Wrapf(err, "get collection name by uuid: %s", ns)
}

// followRename moves the accounting of ns to its new name and drops the copy
// under the old one. It reports whether the collection is to be cloned under
// the new name: one renamed out of the migration's scope is committed instead.
func (c *Clone) followRename(
	ctx context.Context, ns namespaceInfo, name string, copied uint64,
) (namespaceInfo, bool, error) {
	lg := log.Ctx(ctx)

	renamed := ns
	renamed.Collection = name

	// The new name is resolved like any other: a failing resolution does
	// not copy a collection renamed out of the migration's scope.
	leaves := c.catalog.CollisionResolution().Fails() && !c.resolver.Scope().Selected(ns.Database, name)

	// The clone inventory was checked under the old name. A name the
	// migration does not copy needs no room on the target.
	if !leaves {
		err := c.checkTargetNamespaces(ctx, []namespaceInfo{renamed}, c.isShardedOnSource)
		if err != nil {
			return ns, false, errors.Wrap(err, "check target namespaces")
		}
	}

	c.lock.Lock()
	elem := c.sizeMap[ns.String()]
	delete(c.sizeMap, ns.String())
	c.sizeMap[renamed.String()] = elem
	c.lock.Unlock()

	if leaves {
		lg.Warnf("Collection %s was renamed to %s, outside the replicated namespaces; "+
			"its copy is dropped and not cloned", ns.Namespace, renamed.Namespace)
	} else {
		lg.Infof("Collection %s was renamed to %s. Retrying to clone the collection",
			ns.Namespace, renamed.Namespace)
	}

	// Only the task's own copy is dropped: a task that never created one
	// under the previous name must not drop what another task copied
	// there.
	if c.ownsCopy(ns.Namespace, ns.UUID) {
		err := c.catalog.DropCollection(ctx, ns.Database, ns.Collection)
		if err != nil {
			return ns, false, errors.Wrapf(err, "drop collection %q", ns.Namespace)
		}

		lg.Infof("Previous collection %s was dropped", ns.Namespace)
	}

	c.forgetCopied(ns, copied)

	if leaves {
		c.commitTask(ctx, renamed, 0)
	}

	return renamed, !leaves, nil
}

// NamespaceNotFoundError indicates a collection was not found.
type NamespaceNotFoundError struct {
	Database   string
	Collection string
}

func (e NamespaceNotFoundError) Error() string {
	return "collection not found: " + e.Database + "." + e.Collection
}

// nsAttrs returns the log attributes of an operation that copies source
// namespace ns to the target: ns, and targetNs when the source database has
// another name on the target.
func nsAttrs(resolver sel.Resolver, ns catalog.Namespace) []log.AttrFn {
	attrs := []log.AttrFn{log.NS(ns.Database, ns.Collection)}

	if target := resolver.Target(ns.Database); target != ns.Database {
		attrs = append(attrs, log.TargetNS(target, ns.Collection))
	}

	return attrs
}

// checkTargetNamespaces refuses an inventory the target can't hold, before
// PrepareDatabases lists, drops or claims a target database: a mapped source
// database can give a namespace a longer name on the target than on the source
// (see [sel.Resolver.CheckTargetNamespace]). Every namespace is held to
// [sel.MaxNamespaceBytes]. On a sharded target, one that only exceeds
// [sel.MaxShardedNamespaceBytes] is refused when isSharded reports its source
// collection sharded, because the clone shards it on the target too.
func (c *Clone) checkTargetNamespaces(
	ctx context.Context,
	namespaces []namespaceInfo,
	isSharded func(context.Context, catalog.Namespace) (bool, error),
) error {
	for _, ns := range namespaces {
		err := c.resolver.CheckTargetNamespace(ns.Database, ns.Collection, sel.MaxNamespaceBytes)
		if err != nil {
			return err //nolint:wrapcheck // The resolver's error names both namespaces.
		}

		if !c.targetIsSharded {
			continue
		}

		tooLong := c.resolver.CheckTargetNamespace(ns.Database, ns.Collection, sel.MaxShardedNamespaceBytes)
		if tooLong == nil {
			continue
		}

		sharded, err := isSharded(ctx, ns.Namespace)
		if err != nil {
			return errors.Wrap(err, ns.String())
		}

		if sharded {
			return tooLong //nolint:wrapcheck // The resolver's error names both namespaces.
		}
	}

	return nil
}

// isShardedOnSource reports whether source collection ns is sharded, the
// condition under which shardCollection shards it on the target.
func (c *Clone) isShardedOnSource(ctx context.Context, ns catalog.Namespace) (bool, error) {
	shInfo, err := mdb.GetCollectionShardingInfo(ctx, c.source, ns.Database, ns.Collection)
	if err != nil && !errors.Is(err, mdb.ErrNotFound) {
		return false, errors.Wrap(err, "get sharding info")
	}

	return shInfo != nil && shInfo.IsSharded(), nil
}

// commitTask settles a finished task: it corrects the estimate with the bytes
// the collection really had and removes its sizeMap entry.
func (c *Clone) commitTask(ctx context.Context, final namespaceInfo, copied uint64) {
	c.lock.Lock()
	diff := c.sizeMap[final.String()].Size - copied
	c.totalSize -= diff // adjust
	totalSize := c.totalSize
	delete(c.sizeMap, final.String())
	c.lock.Unlock()

	metrics.SetEstimatedTotalSizeBytes(totalSize)

	if diff != 0 {
		log.Ctx(ctx).With(log.Size(totalSize)).
			Infof("Estimated Total Size %s [updated]", humanize.Bytes(totalSize))
	}
}

// forgetCopied takes a copy that is gone from the target out of the placement
// charges and the copied bytes.
func (c *Clone) forgetCopied(ns namespaceInfo, copied uint64) {
	c.targetShardSizes.release(ns.String())
	c.copiedSize.Add(-copied)
}

// ownsCopy reports whether the target copy under ns is the one a task copied
// from the source collection with uuid, or from a view, which has none. A copy
// without one is the task's too: it gets it once it is created.
func (c *Clone) ownsCopy(ns catalog.Namespace, uuid *bson.Binary) bool {
	copied, ok := c.catalog.CollectionUUID(ns.Database, ns.Collection)
	if !ok {
		return false
	}

	return copied == nil || uuid != nil && bytes.Equal(copied.Data, uuid.Data)
}
