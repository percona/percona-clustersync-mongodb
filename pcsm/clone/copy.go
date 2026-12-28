package clone

import (
	"context"
	"fmt"
	"math"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dustin/go-humanize"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"

	"github.com/percona/percona-clustersync-mongodb/config"
	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/log"
	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/metrics"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/sel"
	"github.com/percona/percona-clustersync-mongodb/util"
)

var (
	// errEOC indicates the end of a collection is reached.
	errEOC = errors.New("end of collection")
	// errEOS indicates the end of a segment is reached.
	errEOS = errors.New("end of segment")
)

const (
	minNumWorkers                 = 1
	defaultNumReadWorkersDivisor  = 4
	defaultNumInsertWorkersFactor = 2
)

// CopyManager orchestrates the cloning process by managing read and insert workers,
// handling parallel collection cloning, batching, and segmentation.
// It encapsulates the logic needed to coordinate concurrent operations and maintain progress.
type CopyManager struct {
	source   *mongo.Client      // source MongoDB client
	target   *mongo.Client      // target MongoDB client
	resolver sel.Resolver       // resolves the target database of a source database
	options  CopyManagerOptions // user-defined options for the clone process

	insertTaskCh  chan insertTask // channel for insert batch tasks
	close         func()          // function to stop workers and clean up resources
	collectionsWg sync.WaitGroup  // tracks active collections being processed
	insertWg      sync.WaitGroup  // tracks insert workers until they exit
	readSem       chan struct{}   // semaphore to limit concurrent read workers
}

// CopyGetCollSpecFunc defines a function type that retrieves a collection's specification,
// including its type and options, required during the clone operation.
type CopyGetCollSpecFunc func(ctx context.Context) (*mdb.CollectionSpecification, error)

// CopyProgressUpdate represents the result of a clone operation update, including any error,
// the size of data transferred in bytes, and the number of documents processed.
type CopyProgressUpdate struct {
	// Err is the error encountered during the operation, if any.
	Err error
	// SizeBytes is the size of documents processed in bytes.
	SizeBytes uint64
	// Count is the number of documents processed. A successful batch counts all
	// its documents, including those that were already on the target.
	Count int
}

// CopyManagerOptions configures the behavior of CopyManager.
// It controls concurrency settings and memory limits for collection cloning operations.
type CopyManagerOptions struct {
	// WriteConcern applies to insert workers; nil defaults to majority.
	WriteConcern *writeconcern.WriteConcern
	// NumReadWorkers is the total number of concurrent read workers.
	// min: 1; default: max([runtime.NumCPU] / 4, 1).
	NumReadWorkers int
	// NumInsertWorkers is the total number of concurrent insert workers.
	// min: 1; default: [runtime.NumCPU] * 2.
	NumInsertWorkers int
	// SegmentSizeBytes is the logical segment size in bytes for splitting collections.
	// min: [config.MinCloneSegmentSizeBytes].
	// max: [config.MaxCloneSegmentSizeBytes].
	// default: auto (per collection) [config.AutoCloneSegmentSize].
	SegmentSizeBytes int64
	// ReadBatchSizeBytes is the maximum read batch size in bytes.
	// min: [config.MinCloneReadBatchSizeBytes].
	// max: [config.MaxCloneReadBatchSizeBytes].
	// default: [config.DefaultCloneReadBatchSizeBytes].
	ReadBatchSizeBytes int32
}

// EffectiveNumReadWorkers returns the read-worker count a clone will actually
// use: the configured value when set, otherwise the auto default
// max(runtime.NumCPU()/4, 1).
func EffectiveNumReadWorkers(configured int) int {
	if configured < minNumWorkers {
		return max(runtime.NumCPU()/defaultNumReadWorkersDivisor, minNumWorkers)
	}

	return configured
}

// EffectiveNumInsertWorkers returns the insert-worker count a clone will
// actually use: the configured value when set, otherwise the auto default
// runtime.NumCPU()*2.
func EffectiveNumInsertWorkers(configured int) int {
	if configured < minNumWorkers {
		return runtime.NumCPU() * defaultNumInsertWorkersFactor
	}

	return configured
}

func (o *CopyManagerOptions) applyDefaults() {
	if o.WriteConcern == nil {
		o.WriteConcern = writeconcern.Majority()
	}
	o.NumReadWorkers = EffectiveNumReadWorkers(o.NumReadWorkers)
	o.NumInsertWorkers = EffectiveNumInsertWorkers(o.NumInsertWorkers)

	if o.SegmentSizeBytes < 0 {
		o.SegmentSizeBytes = config.AutoCloneSegmentSize
	} else if o.SegmentSizeBytes > 0 {
		o.SegmentSizeBytes = max(o.SegmentSizeBytes, config.MinCloneSegmentSizeBytes)
		o.SegmentSizeBytes = min(o.SegmentSizeBytes, config.MaxCloneSegmentSizeBytes)
	}

	if o.ReadBatchSizeBytes == 0 {
		o.ReadBatchSizeBytes = config.DefaultCloneReadBatchSizeBytes
	} else {
		o.ReadBatchSizeBytes = max(o.ReadBatchSizeBytes, config.MinCloneReadBatchSizeBytes)
		o.ReadBatchSizeBytes = min(o.ReadBatchSizeBytes, config.MaxCloneReadBatchSizeBytes)
	}
}

// NewCopyManager starts the insert workers of a clone attempt. A namespace given
// to [CopyManager.Start] is a source namespace: its documents are read from the
// source and inserted into the same collection of the target database that
// resolver gives for its database.
func NewCopyManager(
	ctx context.Context,
	source, target *mongo.Client,
	resolver sel.Resolver,
	opts CopyManagerOptions,
) *CopyManager {
	opts.applyDefaults()

	lg := log.New("copy")
	lg.Infof("Config: NumReadWorkers: %d", opts.NumReadWorkers)
	lg.Infof("Config: NumInsertWorkers: %d", opts.NumInsertWorkers)
	if opts.SegmentSizeBytes == config.AutoCloneSegmentSize {
		lg.Info("Config: SegmentSizeBytes: auto (per collection)")
	} else {
		lg.Infof("Config: SegmentSizeBytes: %d (%s)", opts.SegmentSizeBytes,
			humanize.Bytes(uint64(opts.SegmentSizeBytes))) //nolint:gosec // applyDefaults left it above zero here.
	}
	lg.Infof("Config: ReadBatchSizeBytes: %d (%s)", opts.ReadBatchSizeBytes,
		humanize.Bytes(uint64(opts.ReadBatchSizeBytes))) //nolint:gosec // applyDefaults raised it to the minimum.

	insertCtx, cancelInsert := context.WithCancel(ctx)

	cm := &CopyManager{
		source:   source,
		target:   target,
		resolver: resolver,
		options:  opts,

		insertTaskCh: make(chan insertTask),
		readSem:      make(chan struct{}, opts.NumReadWorkers),
	}

	// Start an insert worker goroutine that processes insertBatchTask from the queue.
	// Each worker receives document batches and inserts them into the target collection.
	for id := range cm.options.NumInsertWorkers {
		cm.insertWg.Go(func() {
			lg := log.New(fmt.Sprintf("copy:w:i:%d", id+1))
			lg.Tracef("Insert Worker %d has started", id+1)

			for t := range cm.insertTaskCh {
				l := lg.With(nsAttrs(cm.resolver, t.Namespace)...)
				cm.insertBatch(l.WithContext(insertCtx), t)
			}
		})
	}

	var once sync.Once
	cm.close = func() {
		once.Do(func() {
			cancelInsert()
			cm.collectionsWg.Wait()
			close(cm.readSem)
			close(cm.insertTaskCh)
			cm.insertWg.Wait()
		})
	}

	return cm
}

// insertBatch inserts a batch of documents into the target collection: the
// task's collection in the target database its source database resolves to.
// Duplicate key errors do not fail the batch, and a successful batch reports
// all its documents as processed. The result of the insertion is sent back via
// the OnDone callback.
func (cm *CopyManager) insertBatch(ctx context.Context, task insertTask) {
	zl := log.Ctx(ctx).Unwrap()

	startedAt := time.Now()

	collection := cm.target.Database(cm.resolver.Target(task.Namespace.Database)).
		Collection(task.Namespace.Collection, options.Collection().SetWriteConcern(cm.options.WriteConcern))

	err := mdb.RunWithRetry(ctx, func(ctx context.Context) error {
		_, err := collection.InsertMany(ctx, task.Documents, insertOptions)

		return errors.Wrapf(err, "insert batch: id %d, doc count %d", task.ID, len(task.Documents))
	}, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)

	count := len(task.Documents)

	if err != nil {
		var bulkError mongo.BulkWriteException
		if !errors.As(err, &bulkError) || bulkError.WriteConcernError != nil {
			task.OnDone(CopyProgressUpdate{Err: err})

			return
		}

		for _, e := range bulkError.WriteErrors {
			if !mongo.IsDuplicateKeyError(e) {
				task.OnDone(CopyProgressUpdate{Err: err})

				return
			}
		}

		// The duplicates were on the target before the copy, were inserted by
		// an earlier attempt of this batch, or were inserted by another batch:
		// within an _id type range, a segment's first document is also the
		// previous segment's last. They can't be told apart.
		zl.Trace().
			Str("err", err.Error()).
			Uint32("id", task.ID).
			Int("size_bytes", task.SizeBytes).
			Int("duplicates", len(bulkError.WriteErrors)).
			Dur("elapsed", time.Since(startedAt).Round(time.Millisecond)).
			Msgf("insert batch %d", task.ID)
	}

	elapsed := time.Since(startedAt)

	zl.Trace().
		Uint32("id", task.ID).
		Int("size_bytes", task.SizeBytes).
		Int("count", count).
		Dur("elapsed", elapsed.Round(time.Millisecond)).
		Msgf("inserted batch %d", task.ID)

	metrics.AddCopyInsertSize(uint64(task.SizeBytes)) //nolint:gosec // A sum of lengths is not negative.
	metrics.AddCopyInsertDocumentCount(len(task.Documents))
	metrics.SetCopyInsertBatchDurationSeconds(elapsed)

	task.OnDone(CopyProgressUpdate{
		SizeBytes: uint64(task.SizeBytes), //nolint:gosec // A sum of lengths is not negative.
		Count:     count,
	})
}

// Close gracefully stops all background workers and releases resources held by the CopyManager.
// It waits for all active copy operations to complete before shutting down.
func (cm *CopyManager) Close() {
	cm.close()
}

// Start begins a copy operation for the specified namespace.
// It launches asynchronous workers to read from the source collection and insert into the target
// collection.
// It returns a channel of CopyProgressUpdate values that report progress or errors from the
// operation.
func (cm *CopyManager) Start(
	ctx context.Context,
	namespace catalog.Namespace,
	spec *mdb.CollectionSpecification,
) <-chan CopyProgressUpdate {
	progressUpdateCh := make(chan CopyProgressUpdate)

	cm.collectionsWg.Add(1)
	go func() {
		defer func() {
			close(progressUpdateCh)
			cm.collectionsWg.Done()
		}()

		lg := log.New("copy").With(nsAttrs(cm.resolver, namespace)...)
		err := cm.copyCollection(lg.WithContext(ctx), namespace, spec, progressUpdateCh)
		if err != nil {
			progressUpdateCh <- CopyProgressUpdate{Err: err}
		}
	}()

	return progressUpdateCh
}

func (cm *CopyManager) copyCollection(
	ctx context.Context,
	namespace catalog.Namespace,
	spec *mdb.CollectionSpecification,
	progressUpdateCh chan<- CopyProgressUpdate,
) error {
	switch spec.Type {
	case mdb.TypeTimeseries:
		return catalog.ErrTimeseriesUnsupported
	case mdb.TypeView:
		return nil
	}

	isCapped, _ := spec.Options.Lookup("capped").BooleanOK()

	session := newCollectionCopySession(ctx, namespace, isCapped)

	var nextSegment nextSegmentFunc

	if isCapped { //nolint:nestif // Each branch creates its segmenter; both stop at an empty collection.
		segmenter, err := NewCappedSegmenter(ctx,
			cm.source, namespace, spec.UUID, cm.options.ReadBatchSizeBytes)
		if err != nil {
			if errors.Is(err, errEOC) {
				return nil
			}

			return errors.Wrap(err, "create capped segmenter")
		}

		nextSegment = segmenter.Next
	} else {
		segmenter, err := NewSegmenter(ctx, cm.source, namespace, spec.UUID, SegmentOptions{
			SegmentSizeBytes: cm.options.SegmentSizeBytes,
			BatchSizeBytes:   cm.options.ReadBatchSizeBytes,
			AutoSegmentCount: cm.options.NumReadWorkers,
		})
		if err != nil {
			if errors.Is(err, errEOC) {
				return nil
			}

			return errors.Wrap(err, "create segmenter")
		}

		nextSegment = segmenter.Next

		session.activeSegmentsWg.Add(1)

		go segmenter.sendNaNIDDocs(session)
	}

	log.Ctx(ctx).Infof("Copying collection %s.%s", namespace.Database, namespace.Collection)

	//nolint:contextcheck // The dispatcher inherits this collection's context through session.ctx.
	go cm.runReadDispatcher(session, nextSegment, progressUpdateCh)
	go cm.runInsertDispatcher(session, progressUpdateCh)

	session.waitAndCleanup()

	// Normal exhaustion also cancels the session, so only the collection
	// context tells a finished copy from a canceled one: a cancel landing
	// between segments ends the copy without any producer reporting an error.
	return errors.Wrap(ctx.Err(), "copy collection")
}

// runReadDispatcher manages segment distribution to read workers.
// It acquires read semaphore slots, fetches segment cursors, and spawns
// read worker goroutines. For capped collections, it processes segments
// sequentially to maintain document order.
func (cm *CopyManager) runReadDispatcher(
	session *collectionCopySession,
	nextSegment nextSegmentFunc,
	progressUpdateCh chan<- CopyProgressUpdate,
) {
	defer close(session.dispatcherDone)

	for {
		select {
		case <-session.ctx.Done():
			return

		case cm.readSem <- struct{}{}:
		}

		segmentID := session.nextSegmentID()
		ctx := log.New(fmt.Sprintf("copy:w:r:%d", segmentID)).
			With(log.NS(session.ns.Database, session.ns.Collection)).
			WithContext(session.ctx)

		cursor, err := nextSegment(ctx)
		if err != nil {
			<-cm.readSem

			switch {
			case errors.Is(err, errEOC):
				session.activeSegmentsWg.Wait() // wait all readers finish
			case errors.Is(err, context.Canceled):
				return // read stopped. progress channel could be already closed
			default:
				progressUpdateCh <- CopyProgressUpdate{Err: errors.Wrap(err, "next segment")}
			}

			session.cancel()

			return
		}

		session.activeSegmentsWg.Add(1)

		go cm.runReadWorker(ctx, session, cursor, progressUpdateCh)

		if session.isCapped {
			// For capped collections, wait for each segment to complete
			// before starting the next to maintain order.
			session.activeSegmentsWg.Wait()
		}
	}
}

// runReadWorker reads the documents of one segment from cursor and sends them in
// batches to the insert queue. The caller added it to activeSegmentsWg and took
// its readSem slot.
func (cm *CopyManager) runReadWorker(
	ctx context.Context,
	session *collectionCopySession,
	cursor *mongo.Cursor,
	progressUpdateCh chan<- CopyProgressUpdate,
) {
	defer func() {
		<-cm.readSem
		session.activeSegmentsWg.Done()

		err := util.CtxWithTimeout(context.WithoutCancel(ctx),
			config.CloseCursorTimeout, cursor.Close)
		if err != nil {
			log.Ctx(ctx).Error(err, "Close cursor")
		}
	}()

	err := session.readSegment(ctx, cursor)
	if errors.Is(err, context.Canceled) && session.ctx.Err() != nil {
		return // Another reader reported why it stopped the session, or copyCollection reports the cancel.
	}

	if err != nil {
		progressUpdateCh <- CopyProgressUpdate{Err: errors.Wrap(err, "read worker")}

		session.cancel()
	}
}

// runInsertDispatcher receives read batches and dispatches them to the insert worker pool.
// For capped collections, it waits for each insert to complete before processing the next
// batch to maintain document order.
func (cm *CopyManager) runInsertDispatcher(
	session *collectionCopySession,
	progressUpdateCh chan<- CopyProgressUpdate,
) {
	defer close(session.allBatchesSentCh)

	for batch := range session.readBatchCh {
		session.activeInsertsWg.Add(1)

		cm.insertTaskCh <- insertTask{
			Namespace: session.ns,
			ID:        batch.ID,
			SizeBytes: batch.SizeBytes,
			Documents: batch.Documents,
			OnDone: func(update CopyProgressUpdate) {
				progressUpdateCh <- update
				session.activeInsertsWg.Done()
			},
		}

		if session.isCapped {
			// For capped collections, wait for each insert to complete
			// before reading the next batch to maintain order.
			session.activeInsertsWg.Wait()
		}
	}
}

type (
	nextSegmentFunc func(context.Context) (*mongo.Cursor, error)
)

// collectionCopySession holds the channels and synchronization primitives
// for copying a single collection. One session is created per collection
// and disposed when the copy completes.
type collectionCopySession struct {
	ns       catalog.Namespace
	isCapped bool

	readBatchCh      chan readBatch
	allBatchesSentCh chan struct{}
	dispatcherDone   chan struct{}

	activeSegmentsWg *sync.WaitGroup
	activeInsertsWg  *sync.WaitGroup

	batchID   atomic.Uint32 // unique batch ID generator
	segmentID atomic.Uint32 // unique segment ID generator

	// Lifecycle
	ctx    context.Context //nolint:containedctx // ctx is needed for session lifecycle management
	cancel context.CancelFunc
}

func newCollectionCopySession(ctx context.Context, ns catalog.Namespace, isCapped bool) *collectionCopySession {
	sessionCtx, cancel := context.WithCancel(ctx)

	return &collectionCopySession{
		ns:               ns,
		isCapped:         isCapped,
		readBatchCh:      make(chan readBatch),
		allBatchesSentCh: make(chan struct{}),
		dispatcherDone:   make(chan struct{}),
		activeSegmentsWg: &sync.WaitGroup{},
		activeInsertsWg:  &sync.WaitGroup{},
		ctx:              sessionCtx,
		cancel:           cancel,
	}
}

// nextBatchID returns the next unique batch ID for this session.
func (s *collectionCopySession) nextBatchID() uint32 {
	return s.batchID.Add(1)
}

// nextSegmentID returns the next unique segment ID for this session.
func (s *collectionCopySession) nextSegmentID() uint32 {
	return s.segmentID.Add(1)
}

// waitAndCleanup coordinates the orderly shutdown of the copy session.
// It waits for all read workers to finish, closes channels, and ensures
// all insert operations complete before returning.
func (s *collectionCopySession) waitAndCleanup() {
	<-s.ctx.Done()
	// The dispatcher registers a reader between taking a cursor and
	// activeSegmentsWg.Add; join it first so no reader is born after the
	// wait below and sends on the closed channel.
	<-s.dispatcherDone
	s.activeSegmentsWg.Wait()
	close(s.readBatchCh)
	<-s.allBatchesSentCh
	s.activeInsertsWg.Wait()
}

// readSegment reads documents from a segment cursor and sends batches to the session's
// readBatchCh. It batches documents until the configured maximum batch size is reached
// or the cursor is exhausted.
//
//	Returns when the segment ends or yields nothing.
func (s *collectionCopySession) readSegment(ctx context.Context, cur *mongo.Cursor) error {
	batchID := s.nextBatchID()
	documents := make([]any, 0, config.MaxInsertBatchSize)
	sizeBytes := 0
	lastSentAt := time.Now()

	for cur.Next(ctx) {
		if sizeBytes+len(cur.Current) > config.MaxWriteBatchSizeBytes ||
			len(documents) == config.MaxInsertBatchSize {
			s.sendReadBatch(ctx, readBatch{ID: batchID, Documents: documents, SizeBytes: sizeBytes}, lastSentAt)

			batchID = s.nextBatchID()
			documents = make([]any, 0, config.MaxInsertBatchSize)
			sizeBytes = 0
			lastSentAt = time.Now()
		}

		documents = append(documents, cur.Current)
		sizeBytes += len(cur.Current)
	}

	err := cur.Err()
	if err != nil {
		log.Ctx(ctx).Unwrap().Trace().
			Err(err).
			Uint32("id", batchID).
			Int("count", len(documents)).
			Int("size_bytes", sizeBytes).
			Dur("elapsed", time.Since(lastSentAt).Round(time.Millisecond)).
			Msgf("read batch %d", batchID)

		return errors.Wrap(err, "getMore")
	}

	if len(documents) == 0 {
		return nil
	}

	s.sendReadBatch(ctx, readBatch{ID: batchID, Documents: documents, SizeBytes: sizeBytes}, lastSentAt)

	return nil
}

// sendReadBatch records the metrics of batch, read since startedAt, and queues
// it for insertion.
func (s *collectionCopySession) sendReadBatch(ctx context.Context, batch readBatch, startedAt time.Time) {
	elapsed := time.Since(startedAt)

	log.Ctx(ctx).Unwrap().Trace().
		Uint32("id", batch.ID).
		Int("count", len(batch.Documents)).
		Int("size_bytes", batch.SizeBytes).
		Dur("elapsed", elapsed.Round(time.Millisecond)).
		Msgf("read batch %d", batch.ID)

	metrics.AddCopyReadSize(uint64(batch.SizeBytes)) //nolint:gosec // A sum of lengths is not negative.
	metrics.AddCopyReadDocumentCount(len(batch.Documents))
	metrics.SetCopyReadBatchDurationSeconds(elapsed)

	s.readBatchCh <- batch
}

// readBatch represents a batch of documents read from a segment.
type readBatch struct {
	ID        uint32
	Documents []any
	SizeBytes int
}

// insertTask represents a batch of documents to be inserted into the target collection.
type insertTask struct {
	Namespace catalog.Namespace
	ID        uint32
	Documents []any
	SizeBytes int

	OnDone func(CopyProgressUpdate)
}

//nolint:gochecknoglobals // Read-only; the driver takes options as a pointer.
var insertOptions = options.InsertMany().SetOrdered(false).SetBypassDocumentValidation(true)

// Segmenter splits a MongoDB collection into logical segments based on _id ranges.
// It enables concurrent reads over non-overlapping segments by tracking min and max keys.
// Segmenter operates sequentially through segments and supports collections with heterogeneous _id
// types.
type Segmenter struct {
	lock        sync.Mutex
	source      sourceCollection
	segmentSize int64
	batchSize   int32
	keyRanges   []keyRange
	currIDRange keyRange
	nanDocs     []bson.Raw // the documents with a numeric NaN _id, which no key range matches
}

type keyRange struct {
	Min segmentKey `bson:"minKey"`
	Max segmentKey `bson:"maxKey"`
}

func (k *keyRange) IsZero() bool {
	return k.Min.IsZero() && k.Max.IsZero()
}

type segmentKey = bson.RawValue

var nilSegmentID segmentKey //nolint:gochecknoglobals // The zero key; never written.

// SegmentOptions configures how a MongoDB collection is segmented during cloning.
// It defines the logical segment size in bytes, the read batch size, and the desired
// number of segments to produce when running in auto mode.
type SegmentOptions struct {
	SegmentSizeBytes int64
	BatchSizeBytes   int32
	// AutoSegmentCount is the desired number of segments per collection when
	// SegmentSizeBytes is AutoCloneSegmentSize. The actual segment count may
	// differ due to the MinCloneSegmentSizeBytes floor and integer rounding.
	AutoSegmentCount int
}

// sourceCollection reads the documents of one generation of a source collection:
// the one with uuid, while it has the name of coll. Each read returns
// [NamespaceNotFoundError] when the name holds another generation or none, which
// a read by name takes for an empty collection.
type sourceCollection struct {
	coll *mongo.Collection
	uuid *bson.Binary
}

// read opens a cursor on what pipeline returns.
func (s sourceCollection) read(
	ctx context.Context, pipeline mongo.Pipeline, opts *options.AggregateOptionsBuilder,
) (*mongo.Cursor, error) {
	cur, err := mdb.RunWithRetryVal(ctx, func(ctx context.Context) (*mongo.Cursor, error) {
		return s.coll.Aggregate(ctx, pipeline, opts, mdb.GuardUUID(s.uuid))
	}, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)

	return cur, s.notFound(err)
}

// all decodes everything pipeline returns into results.
func (s sourceCollection) all(ctx context.Context, pipeline mongo.Pipeline, results any) error {
	err := mdb.RunWithRetry(ctx, func(ctx context.Context) error {
		cur, err := s.coll.Aggregate(ctx, pipeline, mdb.GuardUUID(s.uuid))
		if err != nil {
			return err //nolint:wrapcheck // The callers wrap it, after the retries.
		}

		return cur.All(ctx, results)
	}, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)

	return s.notFound(err)
}

// idAt returns the _id of the document after the first skip ones that match
// filter, by _id in order. There is [mongo.ErrNoDocuments] when they are fewer.
func (s sourceCollection) idAt(ctx context.Context, filter bson.D, order int, skip int64) (segmentKey, error) {
	var docs []bson.Raw

	err := s.all(ctx, mongo.Pipeline{
		matchStage(filter),
		sortByIDStage(order),
		{{"$skip", skip}},
		{{"$limit", 1}},
		{{"$project", bson.D{{"_id", 1}}}},
	}, &docs)
	if err != nil {
		return nilSegmentID, err
	}

	if len(docs) == 0 {
		return nilSegmentID, mongo.ErrNoDocuments
	}

	return docs[0].Lookup("_id"), nil
}

// notFound returns the error of a read, [NamespaceNotFoundError] when the name
// held another generation or none.
func (s sourceCollection) notFound(err error) error {
	if mdb.IsCollectionUUIDMismatch(err) {
		return NamespaceNotFoundError{s.coll.Database().Name(), s.coll.Name()}
	}

	return err
}

func matchStage(filter bson.D) bson.D {
	return bson.D{{"$match", filter}}
}

func sortByIDStage(order int) bson.D {
	return bson.D{{"$sort", bson.D{{"_id", order}}}}
}

// NewSegmenter initializes a Segmenter for a given MongoDB namespace.
// It uses collection statistics to compute the segment size and read batch size.
// Based on the _id value distribution, it creates one or more key ranges:
// - If all _id values are of the same BSON type, a single range is used.
// - If heterogeneous, each type range is segmented and processed sequentially.
// Returns ErrEOC if the collection is empty.
func NewSegmenter(
	ctx context.Context,
	m *mongo.Client,
	ns catalog.Namespace,
	uuid *bson.Binary,
	opts SegmentOptions,
) (*Segmenter, error) {
	stats, err := mdb.GetCollStats(ctx, m, ns.Database, ns.Collection, uuid)
	if err != nil {
		if errors.Is(err, mdb.ErrNotFound) {
			return nil, NamespaceNotFoundError{ns.Database, ns.Collection}
		}

		return nil, errors.Wrap(err, "get collection stats")
	}

	if stats.AvgObjSize == 0 {
		return nil, errEOC
	}

	segmentSize, batchSize := segmentSizes(ctx, ns, stats, opts)
	source := sourceCollection{m.Database(ns.Database).Collection(ns.Collection), uuid}

	nanDocs, err := getNaNIDDocs(ctx, source)
	if err != nil {
		return nil, errors.Wrap(err, "get documents with NaN _id")
	}

	keyRanges, err := getKeyRanges(ctx, source)
	if err != nil {
		return nil, err
	}

	segmenter := &Segmenter{
		source:      source,
		segmentSize: segmentSize,
		batchSize:   batchSize,
		nanDocs:     nanDocs,
	}

	switch {
	case len(keyRanges) != 0:
		segmenter.currIDRange = keyRanges[0]
		segmenter.keyRanges = keyRanges[1:]
	case len(nanDocs) == 0:
		return nil, errEOC // empty collection
	}

	return segmenter, nil
}

// getKeyRanges returns the _id ranges that cover every document of source but
// those with a NaN _id: one, or one for each BSON type when there are several.
// There is none when source has no such document.
func getKeyRanges(ctx context.Context, source sourceCollection) ([]keyRange, error) {
	idKeyRange, err := getIDKeyRange(ctx, source)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, nil
	}

	if err != nil {
		return nil, errors.Wrap(err, "get ID key range")
	}

	if idKeyRange.Min.Type == idKeyRange.Max.Type {
		return []keyRange{idKeyRange}, nil
	}

	keyRanges, err := getMultiTypeIDKeyRanges(ctx, source)

	return keyRanges, errors.Wrap(err, "get ID key range by type")
}

// segmentSizes returns the number of documents in a segment and in a read batch
// of ns. AvgObjSize of stats must not be zero.
func segmentSizes(
	ctx context.Context, ns catalog.Namespace, stats *mdb.CollStats, opts SegmentOptions,
) (int64, int32) {
	// AvgObjSize must be less than or equal to 16MiB [config.MaxBSONSize].
	var (
		segmentSizeBytes int64
		segmentMode      string
	)
	if opts.SegmentSizeBytes == config.AutoCloneSegmentSize {
		segmentSizeBytes = max(
			stats.Size/int64(opts.AutoSegmentCount),
			config.MinCloneSegmentSizeBytes,
		)
		segmentMode = "auto"
	} else {
		segmentSizeBytes = opts.SegmentSizeBytes
		segmentMode = "explicit"
	}
	// Guard against AvgObjSize > segmentSizeBytes (tiny collection / huge docs)
	// which would otherwise produce segmentSize = 0 and collapse segmentation.
	segmentSize := max(segmentSizeBytes/stats.AvgObjSize, 1)

	docCount := stats.Count
	if docCount == 0 {
		docCount = stats.Size / stats.AvgObjSize
	}
	expectedSegments := max(1, (docCount+segmentSize-1)/segmentSize)
	log.Ctx(ctx).Infof(
		"Segmenter for %s.%s: %s (%d docs), segmentation: %s, segment size: %d docs, segments: ~%d",
		ns.Database, ns.Collection,
		humanize.Bytes(uint64(stats.Size)), //nolint:gosec // A collection size is not negative.
		docCount,
		segmentMode,
		segmentSize,
		expectedSegments,
	)

	//nolint:gosec // At most BatchSizeBytes, an int32.
	batchSize := int32(min(int64(opts.BatchSizeBytes)/stats.AvgObjSize, math.MaxInt32))

	return segmentSize, batchSize
}

// getNaNIDDocs returns the documents of source whose _id is a numeric NaN. The
// unique index on _id allows one. A sharded collection has that index on each
// shard, so it can hold more.
func getNaNIDDocs(ctx context.Context, source sourceCollection) ([]bson.Raw, error) {
	var docs []bson.Raw

	err := source.all(ctx, mongo.Pipeline{matchStage(bson.D{{"_id", math.NaN()}})}, &docs)

	return docs, errors.Wrap(err, "query")
}

// getIDKeyRange returns the minimum and maximum _id values in the collection,
// apart from a numeric NaN.
// It reads the first _id with sort directions of 1 (ascending) and -1 (descending)
// to determine the full _id range. This is used to define the collection boundaries
// when the _id type is uniform across all documents.
func getIDKeyRange(ctx context.Context, source sourceCollection) (keyRange, error) {
	notNaN := bson.D{{"_id", bson.D{{"$ne", math.NaN()}}}}

	minKey, err := source.idAt(ctx, notNaN, 1, 0)
	if err != nil {
		return keyRange{}, errors.Wrap(err, "min _id")
	}

	maxKey, err := source.idAt(ctx, notNaN, -1, 0)
	if err != nil {
		return keyRange{}, errors.Wrap(err, "max _id")
	}

	return keyRange{Min: minKey, Max: maxKey}, nil
}

// getMultiTypeIDKeyRanges returns a slice of keyRange grouped by the BSON type of the _id field.
// It performs an aggregation that groups documents by _id type, computing the min and max _id
// for each group. This allows the Segmenter to handle collections with heterogeneous _id types
// by processing each type range sequentially.
func getMultiTypeIDKeyRanges(ctx context.Context, source sourceCollection) ([]keyRange, error) {
	var keyRanges []keyRange

	err := source.all(ctx, mongo.Pipeline{
		matchStage(bson.D{
			{"$expr", bson.D{
				// Only allow if _id is not NaN
				{"$ne", bson.A{"$_id", bson.D{{"$literal", math.NaN()}}}},
			}},
		}),
		// Group by type and find min/max
		bson.D{{"$group", bson.D{
			{"_id", bson.D{{"type", bson.D{{"$type", "$_id"}}}}},
			{"minKey", bson.D{{"$min", "$_id"}}},
			{"maxKey", bson.D{{"$max", "$_id"}}},
		}}},
	}, &keyRanges)
	if err != nil {
		return nil, errors.Wrap(err, "query")
	}

	for i := range keyRanges {
		log.Ctx(ctx).Debugf("Keyrange %d: type: %s, range [%v <=> %v]", i+1,
			keyRanges[i].Min.Type.String(), keyRanges[i].Min, keyRanges[i].Max)
	}

	return keyRanges, nil
}

// Next returns a cursor over the next segment of the collection based on the current _id range.
// It advances through the collection by updating internal state with the next key range.
// Returns ErrEOC when the end of the collection is reached, or ErrEOS if the current segment is
// exhausted.
func (seg *Segmenter) Next(ctx context.Context) (*mongo.Cursor, error) {
	seg.lock.Lock()
	defer seg.lock.Unlock()

	if seg.currIDRange.IsZero() {
		return nil, errEOC
	}

	for {
		cur, err := seg.doNext(ctx)
		if err == nil {
			return cur, nil // OK
		}

		if !errors.Is(err, errEOS) {
			return nil, errors.Wrap(err, "next cursor")
		}

		if len(seg.keyRanges) == 0 {
			seg.currIDRange = keyRange{}

			return nil, errEOC
		}

		seg.currIDRange = seg.keyRanges[0]

		if len(seg.keyRanges) == 1 {
			seg.keyRanges = nil
		} else {
			seg.keyRanges = seg.keyRanges[1:len(seg.keyRanges)]
		}
	}
}

// doNext executes a query for the next logical segment within the current key range.
// It determines the upper bound of the segment using findSegmentMaxKey,
// and reads [_id >= Min, _id <= Max]. It updates the current range
// so that the next call progresses to the next segment.
//
// Returns:
// - ErrEOS if the current segment is exhausted or contains no documents.
// - A cursor over the current segment if documents are found.
func (seg *Segmenter) doNext(ctx context.Context) (*mongo.Cursor, error) {
	if seg.currIDRange.Max.IsZero() {
		return nil, errEOS // previous segment was the last one
	}

	maxKey, err := seg.findSegmentMaxKey(ctx, seg.currIDRange.Min, seg.currIDRange.Max)
	if err != nil {
		return nil, errors.Wrap(err, "find segment max _id")
	}

	log.New("seg").With(log.NS(seg.source.coll.Database().Name(), seg.source.coll.Name())).
		Tracef("[%v <=> %v]", seg.currIDRange.Min, maxKey)

	cur, err := seg.source.read(ctx, mongo.Pipeline{
		matchStage(bson.D{{"_id", bson.D{{"$gte", seg.currIDRange.Min}, {"$lte", maxKey}}}}),
		sortByIDStage(1),
	}, options.Aggregate().SetBatchSize(seg.batchSize))
	if err != nil {
		return nil, errors.Wrap(err, "query")
	}

	if maxKey.Equal(seg.currIDRange.Max) {
		seg.currIDRange.Max = nilSegmentID // it is the end of collection. return EOC next time
	} else {
		seg.currIDRange.Min = maxKey
	}

	return cur, nil
}

// findSegmentMaxKey determines the upper _id boundary for the current segment.
// It issues a sorted query skipping segmentSize documents, then reads the _id at that offset.
// If fewer documents are found, it returns maxKey to indicate the end of the range.
// This enables evenly sized segments when document sizes vary.
func (seg *Segmenter) findSegmentMaxKey(
	ctx context.Context,
	minKey segmentKey,
	maxKey segmentKey,
) (segmentKey, error) {
	key, err := seg.source.idAt(ctx, bson.D{{"_id", bson.D{{"$gt", minKey}, {"$lte", maxKey}}}}, 1, seg.segmentSize)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return maxKey, nil
	}

	return key, err
}

// sendNaNIDDocs sends the documents with a NaN _id to the readBatchCh channel
// if there are any. It is a tracked producer like a segment reader: the caller
// adds it to activeSegmentsWg so cleanup cannot close readBatchCh under its send.
func (seg *Segmenter) sendNaNIDDocs(
	session *collectionCopySession,
) {
	defer session.activeSegmentsWg.Done()

	if len(seg.nanDocs) == 0 {
		return
	}

	batch := readBatch{ID: session.nextBatchID()}
	for _, doc := range seg.nanDocs {
		batch.Documents = append(batch.Documents, doc)
		batch.SizeBytes += len(doc)
	}

	select {
	case session.readBatchCh <- batch:
	case <-session.ctx.Done():
	}
}

// CappedSegmenter provides sequential cursor access for capped collections.
// Unlike Segmenter, it does not split the collection into multiple segments.
// It returns a single forward-only cursor over the entire collection ordered by $natural.
type CappedSegmenter struct {
	lock      sync.Mutex
	source    sourceCollection
	batchSize int32
	endOfColl bool
}

// NewCappedSegmenter initializes a CappedSegmenter for the given capped collection.
// It estimates the optimal batch size using average document size and returns a segmenter that
// produces one sequential cursor per collection.
// Returns ErrEOC if the collection is empty.
func NewCappedSegmenter(
	ctx context.Context,
	m *mongo.Client,
	ns catalog.Namespace,
	uuid *bson.Binary,
	batchSizeBytes int32,
) (*CappedSegmenter, error) {
	stats, err := mdb.GetCollStats(ctx, m, ns.Database, ns.Collection, uuid)
	if err != nil {
		if errors.Is(err, mdb.ErrNotFound) {
			return nil, NamespaceNotFoundError{ns.Database, ns.Collection}
		}

		return nil, errors.Wrap(err, "get collection stats")
	}

	if stats.AvgObjSize == 0 {
		return nil, errEOC
	}

	docCount := stats.Count
	if docCount == 0 {
		docCount = stats.Size / stats.AvgObjSize
	}
	log.Ctx(ctx).Infof(
		"Capped segmenter for %s.%s: %s (%d docs), copy sequentially, single segment covering entire collection",
		ns.Database, ns.Collection,
		humanize.Bytes(uint64(stats.Size)), //nolint:gosec // A collection size is not negative.
		docCount,
	)

	//nolint:gosec // At most batchSizeBytes, an int32.
	batchSize := int32(min(int64(batchSizeBytes)/stats.AvgObjSize, math.MaxInt32))

	cs := &CappedSegmenter{
		source:    sourceCollection{m.Database(ns.Database).Collection(ns.Collection), uuid},
		batchSize: batchSize,
	}

	return cs, nil
}

func (cs *CappedSegmenter) Next(ctx context.Context) (*mongo.Cursor, error) {
	cs.lock.Lock()
	defer cs.lock.Unlock()

	if cs.endOfColl {
		return nil, errEOC
	}

	cur, err := cs.source.read(ctx, mongo.Pipeline{},
		options.Aggregate().SetHint(bson.D{{"$natural", 1}}).SetBatchSize(cs.batchSize))
	if err != nil {
		return nil, errors.Wrap(err, "query")
	}

	cs.endOfColl = true

	return cur, nil
}
