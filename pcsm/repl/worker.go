package repl

import (
	"context"
	"hash/fnv"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/log"
	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/metrics"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

// errRefetchAbandoned reports that a source read for an event was cut short because the
// run was canceled. Like a canceled bulk write it is abandonment, not a replication failure:
// the event is at or after the resume floor and replays on resume.
var errRefetchAbandoned = errors.New("refetch abandoned")

// routedEvent bundles a change event with its pre-resolved namespace.
// Namespace is resolved in the dispatcher using uuidMap before routing to worker.
// This includes enriched fields like Sharded and ShardKey from the catalog.
// It is always the source namespace: the bulk writer resolves the target.
type routedEvent struct {
	change *ChangeEvent
	ns     catalog.Namespace
}

// pendingBulk is a sealed bulk ready for writing by the writer goroutine.
// It bundles the filled bulkWriter with the checkpoint timestamp that should
// be committed after a successful write.
type pendingBulk struct {
	writer     bulkWriter     // filled bulk, ready to execute
	checkpoint bson.Timestamp // pendingTS when this bulk was sealed
	events     int64          // routed events folded into this bulk
}

// worker handles a subset of document writes in parallel.
// Events are routed to workers based on document key hash to ensure
// operations on the same document are processed by the same worker,
// preserving per-document ordering.
//
// Each worker has an async writer goroutine (runWriter) that executes
// bulk writes in the background. The main loop (run) builds bulks and
// enqueues them to pendingBulkCh; the writer goroutine dequeues and writes
// them. This decouples event reading from MongoDB writes, allowing the
// worker to keep reading events while a write is in-flight.
type worker struct {
	id string

	routedEventCh chan *routedEvent

	lastCommittedTS atomic.Pointer[bson.Timestamp] // last committed timestamp
	firstRoutedTS   atomic.Pointer[bson.Timestamp] // first timestamp dispatched to this worker
	lastRoutedTS    atomic.Pointer[bson.Timestamp] // last timestamp dispatched to this worker
	lastPendingTS   bson.Timestamp                 // timestamp of last event in current batch
	pendingEvents   int64                          // events folded into the current batch

	// Exact event accounting for Idle. Timestamps cannot tell two distinct
	// events with the same clusterTime apart (transactions, applyOps), so
	// idleness compares the number of events routed with the number committed.
	eventsRouted    atomic.Int64
	eventsCommitted atomic.Int64

	tickerOffset  time.Duration // stagger delay before starting the flush ticker
	flushInterval time.Duration // maximum interval between bulk write flushes

	source *mongo.Client
	target *mongo.Client

	// Async writer pipeline
	currentBulkWrite bulkWriter        // active bulk being filled by the main loop, not safe for concurrent access
	pendingBulkCh    chan *pendingBulk // buffered queue of sealed bulks for the writer goroutine
	writerDone       chan struct{}     // closed when the writer goroutine exits
	writerErr        error             // set by runWriter on failure, read after <-writerDone
	writerAbandoned  bool              // writerErr describes run cancellation, not a recorded failure

	// Factory for creating fresh bulkWriters after each enqueueBulk/restart.
	bulkQueueSize int
	newBulkWriter func() bulkWriter

	// Barrier coordination
	barrierReq  chan struct{}
	barrierDone chan error
	resumeCh    chan struct{}

	// Lifecycle: closed when run() exits, used by Barrier/ReleaseBarrier
	// to detect dead workers and avoid blocking on their channels.
	done chan struct{}

	// Error reporting
	errCh chan<- error

	// Metrics
	eventsApplied atomic.Int64
}

// newWorker creates a new replication worker. Its bulk writers resolve the
// target database of every operation with resolver.
func newWorker(
	id int,
	opts *Options,
	source, target *mongo.Client,
	resolver sel.Resolver,
	useCollectionBulk bool,
	useSimpleCollation bool,
	errC chan<- error,
) *worker {
	w := &worker{
		id:            strconv.Itoa(id),
		routedEventCh: make(chan *routedEvent, opts.WorkerQueueSize),
		flushInterval: opts.WorkerFlushInterval,
		source:        source,
		target:        target,
		bulkQueueSize: opts.WorkerBulkQueueSize,
		barrierReq:    make(chan struct{}),
		barrierDone:   make(chan error),
		resumeCh:      make(chan struct{}),
		done:          make(chan struct{}),
		errCh:         errC,
	}

	bulkOpsSize := opts.BulkOpsSize

	if useCollectionBulk {
		w.newBulkWriter = func() bulkWriter {
			bw := newCollectionBulkWriter(bulkOpsSize, useSimpleCollation, source, resolver)
			bw.writeConcern = opts.WriteConcern

			return bw
		}
	} else {
		w.newBulkWriter = func() bulkWriter {
			bw := newClientBulkWriter(bulkOpsSize, useSimpleCollation, source, resolver)
			bw.writeConcern = opts.WriteConcern

			return bw
		}
	}

	w.currentBulkWrite = w.newBulkWriter()
	w.pendingBulkCh = make(chan *pendingBulk, w.bulkQueueSize)
	w.writerDone = make(chan struct{})

	return w
}

// runWriter is the writer goroutine. It reads sealed bulks from pendingBulkCh,
// executes them against MongoDB, and updates the committed timestamp.
// It exits when pendingBulkCh is closed (normal), a write fails (error), or
// ctx is canceled (abandon). Abandoned work is recorded in writerErr without
// being reported: a barrier over it must not report a successful drain, and
// the run already knows it was canceled. On exit it closes writerDone so the
// main loop can detect it.
func (w *worker) runWriter(ctx context.Context) {
	defer close(w.writerDone)

	lg := log.New("repl:writer").With(log.String("id", w.id))

	for pb := range w.pendingBulkCh {
		if ctx.Err() != nil {
			w.writerAbandoned = true
			w.writerErr = errors.Wrap(ctx.Err(), "bulk write abandoned")

			return
		}

		start := time.Now()

		size, err := pb.writer.Do(ctx, w.target)
		if err != nil {
			// Bulk-write exceptions may not retain the context error. Once
			// this run is canceled, a returning write is abandonment.
			if ctx.Err() != nil {
				w.writerAbandoned = true
				w.writerErr = errors.Wrap(ctx.Err(), "bulk write abandoned")

				return
			}

			w.writerErr = errors.Wrap(err, "bulk write")
			w.reportError(w.writerErr)

			return
		}

		if size > 0 {
			w.eventsApplied.Add(int64(size))
			metrics.AddEventsApplied(size)
			metrics.AddReplWorkerEventsApplied(w.id, size)
			metrics.ObserveReplWorkerFlushBatchSize(w.id, size)
			metrics.ObserveReplWorkerFlushDuration(w.id, time.Since(start))

			ts := pb.checkpoint
			w.lastCommittedTS.Store(&ts)
			w.eventsCommitted.Add(pb.events)

			lg.With(log.Int64("size", int64(size))).Trace("Flushed batch")
		}
	}
}

// stopWriter closes the bulk queue and waits for the writer goroutine to
// finish. It is safe to call even if the writer has already exited.
func (w *worker) stopWriter() {
	select {
	case <-w.writerDone:
		return // writer already exited
	default:
	}

	close(w.pendingBulkCh)
	<-w.writerDone
}

// restartWriter creates fresh async writer state and launches a new writer
// goroutine. Called after a barrier+resume cycle to resume async writing.
func (w *worker) restartWriter(ctx context.Context) {
	w.writerErr = nil
	w.writerAbandoned = false
	w.pendingBulkCh = make(chan *pendingBulk, w.bulkQueueSize)
	w.writerDone = make(chan struct{})
	w.currentBulkWrite = w.newBulkWriter()

	go w.runWriter(ctx)
}

// run is the main loop for the worker. It processes events from eventC,
// batches them, and enqueues bulks to the async writer on buffer full, time interval,
// or barrier signal.
func (w *worker) run(ctx context.Context) {
	defer close(w.done)  // signal Barrier/ReleaseBarrier that this worker has exited
	defer w.stopWriter() // ensure writer goroutine is cleaned up on any exit path

	lg := log.New("repl:worker").With(log.String("id", w.id))
	lg.Debug("Worker started")

	// Start the async writer goroutine.
	go w.runWriter(ctx)

	// Stagger ticker start to spread flushes evenly across the interval.
	// Without this, all workers flush simultaneously causing write contention.
	if w.tickerOffset > 0 {
		select {
		case <-ctx.Done():
			return
		case <-time.After(w.tickerOffset):
		}
	}

	ticker := time.NewTicker(w.flushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			// Abandon the current and queued bulks: a canceled run must not
			// drain to the target. The deferred stopWriter joins the writer.
			lg.Debug("Worker stopped (context done)")

			return

		case <-w.writerDone:
			// Writer goroutine died (error already reported via reportError)
			lg.Debug("Worker stopped (writer error)")

			return

		case <-w.barrierReq:
			lg.Trace("Barrier requested")

			// Drain all buffered events routed before the barrier was requested.
			if !w.drainRoutedEvents(ctx) {
				drainErr := w.writerErr
				if drainErr == nil {
					// A refetch abandoned by cancellation is not reported, but the
					// barrier over it must not report a successful drain.
					drainErr = ctx.Err()
				}

				w.barrierDone <- errors.Wrap(drainErr, "writer failed during barrier drain")

				return
			}

			// Enqueue remaining ops to the writer goroutine.
			if !w.enqueueBulk() {
				w.barrierDone <- errors.Wrap(w.writerErr, "writer failed during barrier enqueue")

				return
			}

			// Close pendingBulkCh and wait for the writer to finish all pending bulks.
			close(w.pendingBulkCh)
			<-w.writerDone

			if w.writerErr != nil {
				w.barrierDone <- w.writerErr

				return
			}

			w.barrierDone <- nil
			lg.Trace("Barrier complete, waiting for resume")

			// Wait for resume signal or context cancellation
			select {
			case <-w.resumeCh:
				lg.Trace("Resumed")
				w.restartWriter(ctx)
			case <-ctx.Done():
				lg.Debug("Worker stopped (context done while waiting for resume)")

				return
			}

		case <-ticker.C:
			if !w.currentBulkWrite.Empty() {
				if !w.enqueueBulk() {
					lg.Debug("Worker stopped (writer error)")

					return
				}
			}

		case event, ok := <-w.routedEventCh:
			if !ok {
				// Channel closed, enqueue and exit (best-effort)
				_ = w.enqueueBulk()

				lg.Debug("Worker stopped (channel closed)")

				return
			}

			err := w.addToCurrentBulk(ctx, event)
			if err != nil {
				if errors.Is(err, errRefetchAbandoned) {
					lg.Debug("Worker stopped (context done during refetch)")

					return
				}

				w.reportError(err)

				return
			}

			if w.currentBulkWrite.Full() {
				if !w.enqueueBulk() {
					lg.Debug("Worker stopped (writer error)")

					return
				}
			}
		}
	}
}

// addToCurrentBulk parses the deferred DML event body from raw BSON and adds
// it to the current bulk write.
// Returns a non-nil error if parsing fails, which is reported to the main loop.
//
// If adding the parsed event would push the current bulk past config.MaxWriteBatchSizeBytes,
// the current bulk is enqueued first so the byte budget is honored without ever appending
// past it.
func (w *worker) addToCurrentBulk(ctx context.Context, event *routedEvent) error {
	parsed, err := parseDMLEvent(event.change.RawData, event.change.OperationType)
	if err != nil {
		return err
	}

	event.change.RawData = nil // release raw bytes for GC

	// An update of a field whose name contains a dot cannot be replayed from its
	// updateDescription (PCSM-139). Apply the whole source document instead.
	if e, ok := parsed.(UpdateEvent); ok && e.UpdateDescription.hasDottedFieldName() {
		parsed, err = w.refetchUpdatedDoc(ctx, event, &e)
		if err != nil {
			return err
		}
	}

	// Preflight: if the current bulk would overflow the byte budget, enqueue it first
	// and start fresh. The WouldOverflow guard returns false when the bulk is empty so
	// a single oversized event can still be sent on its own bulk.
	if w.currentBulkWrite.WouldOverflow(estimateEventBytes(parsed)) {
		if !w.enqueueBulk() {
			return errors.Wrap(w.writerErr, "writer stopped")
		}
	}

	switch e := parsed.(type) { //nolint:exhaustive
	case InsertEvent:
		w.currentBulkWrite.Insert(event.ns, &e)

	case UpdateEvent:
		w.currentBulkWrite.Update(event.ns, &e)

	case DeleteEvent:
		w.currentBulkWrite.Delete(event.ns, &e)

	case ReplaceEvent:
		w.currentBulkWrite.Replace(event.ns, &e)
	}

	// Track the timestamp of the last event in the batch
	w.lastPendingTS = event.change.ClusterTime
	w.pendingEvents++

	return nil
}

// refetchUpdatedDoc converts an update event that cannot be replayed from its
// updateDescription (see UpdateDescription.hasDottedFieldName) into an event that carries
// the whole source document: a ReplaceEvent, or a DeleteEvent when the document no longer
// exists on the source. It is applied in the update's place in the ordered bulk.
//
// The read waits for the event's clusterTime (afterClusterTime) and uses the client's
// majority read concern, so the fetched document is never older than the event. It can be
// newer: later events for the same document are then replayed over it, the same way they
// are replayed over a document copied by the initial sync.
func (w *worker) refetchUpdatedDoc(ctx context.Context, event *routedEvent, update *UpdateEvent) (any, error) {
	if w.source == nil {
		return nil, errors.New("refetch of updated document requires source client")
	}

	documentKey, err := bson.Marshal(update.DocumentKey)
	if err != nil {
		return nil, errors.Wrap(err, "marshal documentKey")
	}

	sess, err := w.source.StartSession()
	if err != nil {
		return nil, errors.Wrap(err, "start source session")
	}
	defer sess.EndSession(ctx)

	err = sess.AdvanceOperationTime(&event.change.ClusterTime)
	if err != nil {
		return nil, errors.Wrap(err, "advance operation time")
	}

	coll := w.source.Database(event.ns.Database).Collection(event.ns.Collection)

	doc, err := mdb.RunWithRetryVal(ctx, func(ctx context.Context) (bson.Raw, error) {
		return coll.FindOne(mongo.NewSessionContext(ctx, sess), update.DocumentKey).Raw() //nolint:wrapcheck
	}, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)
	if errors.Is(err, mongo.ErrNoDocuments) {
		// Deleted on source after this update. The delete event that follows is a no-op.
		return DeleteEvent{DocumentKey: update.DocumentKey}, nil
	}

	if err != nil {
		// Driver errors may not retain the context error. Once this run is
		// canceled, a failed read is abandonment.
		if ctx.Err() != nil {
			return nil, errors.Join(errRefetchAbandoned, ctx.Err())
		}

		return nil, errors.Wrap(err, "refetch from source")
	}

	log.Ctx(ctx).With(log.NS(event.ns.Database, event.ns.Collection)).
		Debugf("Update of a dotted field name: replacing target from source for %v", update.DocumentKey)

	return ReplaceEvent{DocumentKey: documentKey, FullDocument: doc}, nil
}

// reportError sends an error to the error channel (non-blocking).
func (w *worker) reportError(err error) {
	// Overflow preflight can observe writerDone and wrap its abandonment
	// error. Read writer state only after joining it, and keep real parse
	// errors observable even when the writer was canceled meanwhile.
	select {
	case <-w.writerDone:
		if w.writerAbandoned && errors.Is(err, w.writerErr) {
			return
		}
	default:
	}

	select {
	case w.errCh <- err:
	default:
		// Error channel full, another error already reported
	}
}

// enqueueBulk seals the current bulk, sends it to the writer goroutine, and
// creates a fresh bulkWriter for the next batch. Returns true on success,
// false if the writer goroutine has died (error already reported).
func (w *worker) enqueueBulk() bool {
	if w.currentBulkWrite.Empty() {
		return true
	}

	pb := &pendingBulk{
		writer:     w.currentBulkWrite,
		checkpoint: w.lastPendingTS,
		events:     w.pendingEvents,
	}

	select {
	case w.pendingBulkCh <- pb:
		metrics.SetReplWorkerBulkQueueSize(w.id, len(w.pendingBulkCh))
	case <-w.writerDone:
		return false
	}

	w.currentBulkWrite = w.newBulkWriter()
	w.pendingEvents = 0

	return true
}

// drainRoutedEvents reads all buffered events from routedEventCh and adds them
// to the current batch, enqueuing when the batch is full. This must be called
// when handling a barrier request to ensure all events routed before the
// barrier are included in the bulk.
// Returns true on success, false if a parse error or writer failure occurred.
func (w *worker) drainRoutedEvents(ctx context.Context) bool {
	for {
		select {
		case event := <-w.routedEventCh:
			err := w.addToCurrentBulk(ctx, event)
			if err != nil {
				if !errors.Is(err, errRefetchAbandoned) {
					w.reportError(err)
				}

				return false
			}

			if w.currentBulkWrite.Full() {
				if !w.enqueueBulk() {
					return false
				}
			}
		default:
			return true
		}
	}
}

// workerPool manages parallel replication workers.
type workerPool struct {
	workers    []*worker
	numWorkers int

	// routeMu makes Route's per-worker publishes and Checkpoint's scan
	// mutually exclusive. Every field is atomic, but Checkpoint decides a
	// worker imposes no constraint from lastRoutedTS == nil, so a scan that
	// interleaves with a routing burst can skip a worker that just received
	// its first event and take a newer worker's first routed timestamp as
	// the floor. The floor is monotone once published, so that skip would
	// be silent event loss on resume. Route only ever runs on the
	// dispatcher; the lock is uncontended except during the 500ms scan.
	routeMu sync.Mutex

	target *mongo.Client

	errCh  chan error
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// newWorkerPool creates a new worker pool with the specified number of workers.
func newWorkerPool(
	ctx context.Context,
	opts *Options,
	source, target *mongo.Client,
	resolver sel.Resolver,
	useCollectionBulk bool,
	useSimpleCollation bool,
) *workerPool {
	numWorkers := opts.NumWorkers

	poolCtx, cancel := context.WithCancel(ctx)

	p := &workerPool{
		workers:    make([]*worker, numWorkers),
		numWorkers: numWorkers,
		target:     target,
		errCh:      make(chan error, 1),
		cancel:     cancel,
	}

	// Create and start workers
	for i := range numWorkers {
		w := newWorker(i, opts, source, target, resolver, useCollectionBulk, useSimpleCollation, p.errCh)
		w.tickerOffset = time.Duration(i) * opts.WorkerFlushInterval / time.Duration(numWorkers)
		p.workers[i] = w

		p.wg.Go(func() {
			w.run(poolCtx)
		})
	}

	log.New("repl:pool").With(log.Int64("workers", int64(numWorkers))).
		Info("Worker pool started")

	return p
}

// Route sends an event to the appropriate worker based on document key hash.
// For capped collections, events are routed by namespace instead of document
// key to ensure all operations on the same capped collection are processed by
// the same worker, preserving insertion order.
// Uses bson.Raw.Lookup to extract the documentKey bytes directly from the raw
// BSON, avoiding the unmarshal-then-remarshal round-trip of extractDocumentKey.
func (p *workerPool) Route(change *ChangeEvent, ns catalog.Namespace) {
	var workerIdx int
	if ns.Capped {
		workerIdx = hashNamespace(ns, p.numWorkers)
	} else {
		docKey := change.RawData.Lookup("documentKey")
		workerIdx = hashDocumentKey(docKey.Value, p.numWorkers)
	}

	w := p.workers[workerIdx]

	ts := change.ClusterTime
	p.routeMu.Lock()
	w.firstRoutedTS.CompareAndSwap(nil, &ts)
	w.lastRoutedTS.Store(&ts)
	w.eventsRouted.Add(1)
	p.routeMu.Unlock()

	// The send stays outside routeMu: a full worker queue must not hold the
	// progress tracker's scan hostage. A worker that has exited (canceled
	// run or writer failure) never drains its queue, so do not wait on it:
	// the timestamps above were recorded, the event is at or after the resume
	// floor, and it replays on resume.
	select {
	case w.routedEventCh <- &routedEvent{change: change, ns: ns}:
	case <-w.done:
		return
	}

	metrics.SetReplWorkerEventQueueSize(w.id, len(w.routedEventCh))
}

// Barrier flushes all workers and waits for them to complete.
// After Barrier returns nil, all workers are paused and no writes are in-flight.
// Returns a non-nil error if any worker died during (or before) the barrier.
func (p *workerPool) Barrier() error {
	// Signal all workers to flush and pause, skipping dead ones.
	for _, w := range p.workers {
		select {
		case w.barrierReq <- struct{}{}:
		case <-w.done:
			// Worker already exited; will collect error below.
		}
	}

	// Wait for all workers to acknowledge and flush pending ops.
	var firstErr error

	for _, w := range p.workers {
		select {
		case err := <-w.barrierDone:
			if err != nil && firstErr == nil {
				firstErr = err
			}
		case <-w.done:
			// Worker exited without sending on barrierDone (e.g. died
			// before barrier was sent, or context canceled).
			if firstErr == nil {
				firstErr = errors.Errorf("worker %s died", w.id)
			}
		}
	}

	return firstErr
}

// ForgetDrained drops the routing history of every worker that has committed
// all events routed to it. Call it only after a successful Barrier, before
// ReleaseBarrier: the barrier proved those events applied, so such a worker
// imposes no constraint on Checkpoint until it is routed again. Without this
// an idle worker keeps its last commit, older than everything routed after
// the barrier, and pins the resume floor below the barrier's event.
func (p *workerPool) ForgetDrained() {
	p.routeMu.Lock()
	defer p.routeMu.Unlock()

	for _, w := range p.workers {
		if w.eventsCommitted.Load() != w.eventsRouted.Load() {
			continue
		}

		w.firstRoutedTS.Store(nil)
		w.lastRoutedTS.Store(nil)
		w.lastCommittedTS.Store(nil)
	}
}

// ReleaseBarrier signals all workers to resume processing.
// Dead workers are skipped to avoid blocking on their resumeCh.
func (p *workerPool) ReleaseBarrier() {
	for _, w := range p.workers {
		select {
		case w.resumeCh <- struct{}{}:
		case <-w.done:
			// Worker is dead, skip.
		}
	}
}

// Checkpoint returns the minimum safe resume timestamp across all workers.
// For each worker:
//   - If the worker was never routed an event (lastRoutedTS == nil), it
//     imposes no constraint and is skipped.
//   - If the worker was routed events but has not committed any
//     (lastCommittedTS == nil, e.g. its first bulk write failed), the safe
//     resume floor is the first routed event. startAtOperationTime is
//     inclusive, so the event is replayed without requiring an older oplog
//     timestamp.
//   - Otherwise the worker's committed lastCommittedTS is used.
//
// The returned timestamp is the minimum of these per-worker effective values.
// A nil lastCommittedTS on a worker that has been routed events must never be
// silently skipped: doing so would let the checkpoint advance past the worker's
// uncommitted routed events, causing silent event loss on resume.
//
// The scan runs under routeMu so it observes a routing-consistent pool: it is
// called from the progress tracker concurrently with Route. A commit landing
// mid-scan is fine, it only makes the floor staler.
func (p *workerPool) Checkpoint() bson.Timestamp {
	p.routeMu.Lock()
	defer p.routeMu.Unlock()

	var minTS bson.Timestamp
	first := true

	for _, w := range p.workers {
		routed := w.lastRoutedTS.Load()
		if routed == nil {
			// Worker never received an event; no constraint imposed.
			continue
		}

		var effective bson.Timestamp

		committed := w.lastCommittedTS.Load()
		if committed == nil {
			// Worker received events but never committed. Resume at its first
			// event so every routed event is replayed.
			firstRouted := w.firstRoutedTS.Load()
			if firstRouted == nil {
				firstRouted = routed
			}
			effective = *firstRouted
		} else {
			effective = *committed
		}

		if first || effective.Before(minTS) {
			minTS = effective
			first = false
		}
	}

	return minTS
}

// ReportedFrontier returns the inclusive frontier that may be reported as
// replicated: every routed event strictly before it has committed. It differs
// from Checkpoint in one way: a fully drained worker (committed == routed)
// imposes no constraint, so a worker that finished its share early cannot
// freeze reporting while the others apply their backlog. When every routed
// worker has drained, the frontier is the newest committed timestamp. Zero
// when nothing has been routed. It is never used as the resume floor.
//
// Runs under routeMu. Per worker, the committed count is read before
// lastCommittedTS: runWriter stores the timestamp and then adds the count, so
// a worker observed as drained yields the timestamp of the commit that drained
// it, and a stale timestamp on a busy worker only makes the bound older.
func (p *workerPool) ReportedFrontier() bson.Timestamp {
	p.routeMu.Lock()
	defer p.routeMu.Unlock()

	var busyMin, drainedMax bson.Timestamp
	busy := false

	for _, w := range p.workers {
		if w.lastRoutedTS.Load() == nil {
			continue
		}

		routed := w.eventsRouted.Load()
		committed := w.eventsCommitted.Load()
		committedTS := w.lastCommittedTS.Load()

		if committed == routed {
			if committedTS != nil && committedTS.After(drainedMax) {
				drainedMax = *committedTS
			}

			continue
		}

		// Outstanding events: same bound as Checkpoint. A worker that never
		// committed, including one whose write failed, holds the frontier at
		// its first routed event.
		bound := committedTS
		if bound == nil {
			bound = w.firstRoutedTS.Load()
		}

		if !busy || bound.Before(busyMin) {
			busyMin = *bound
			busy = true
		}
	}

	if busy {
		return busyMin
	}

	return drainedMax
}

// Idle returns true when every worker has committed (flushed) every event
// routed to it.
//
// This differs from Checkpoint which returns the MIN committed timestamp
// across all workers (useful for crash recovery). Idle compares exact event
// counts instead of timestamps: distinct events can share a clusterTime, so
// a committed timestamp equal to the last routed one does not prove the
// queue is empty. A worker whose bulk failed never converges, which keeps
// the pool non-idle until the failure is handled.
//
// The scan runs under routeMu for the same reason Checkpoint does: a worker
// routed mid-scan must not be counted as caught up. Today every caller is on
// the dispatcher goroutine, so the lock is uncontended; it is here so the next
// off-dispatcher caller does not reintroduce the Checkpoint race.
func (p *workerPool) Idle() bool {
	p.routeMu.Lock()
	defer p.routeMu.Unlock()

	for _, w := range p.workers {
		if w.eventsCommitted.Load() != w.eventsRouted.Load() {
			return false
		}
	}

	return true
}

// TotalEventsApplied returns the sum of events applied across all workers.
func (p *workerPool) TotalEventsApplied() int64 {
	var total int64
	for _, w := range p.workers {
		total += w.eventsApplied.Load()
	}

	return total
}

// Stop joins all workers and returns recorded failures, including failures first
// raised by the final barrier. Cancellation abandonment is not a worker failure.
func (p *workerPool) Stop(ctx context.Context) error {
	// Flush all workers via barrier before canceling context.
	barrierErr := p.Barrier()
	abandoned := ctx.Err() != nil

	p.cancel()

	p.ReleaseBarrier()

	p.wg.Wait()

	log.New("repl:pool").Debug("Worker pool stopped")

	// The dispatcher may already have consumed an earlier failure. Preserve
	// whichever recorded cause remains, preferring it to a generic dead worker.
	select {
	case err := <-p.errCh:
		return errors.Wrap(err, "stop worker pool")
	default:
	}

	for _, w := range p.workers {
		if w.writerErr != nil && !w.writerAbandoned {
			return errors.Wrap(w.writerErr, "stop worker pool")
		}
	}

	if abandoned {
		barrierErr = nil
	}

	return errors.Wrap(barrierErr, "stop worker pool")
}

// Err returns the error channel for receiving worker errors.
func (p *workerPool) Err() <-chan error {
	return p.errCh
}

// NumWorkers returns the number of workers in the pool.
func (p *workerPool) NumWorkers() int {
	return p.numWorkers
}

// hashDocumentKey computes a consistent hash of the document key
// and returns a worker index in range [0, numWorkers).
func hashDocumentKey(key []byte, numWorkers int) int {
	h := fnv.New32a()
	h.Write(key)

	return int(h.Sum32()) % numWorkers
}

// hashNamespace computes a consistent hash of the namespace (database.collection)
// and returns a worker index in range [0, numWorkers).
// Used for capped collections to route all events for the same collection to the
// same worker, preserving insertion order.
func hashNamespace(ns catalog.Namespace, numWorkers int) int {
	h := fnv.New32a()
	h.Write([]byte(ns.Database))
	h.Write([]byte("."))
	h.Write([]byte(ns.Collection))

	return int(h.Sum32()) % numWorkers
}
