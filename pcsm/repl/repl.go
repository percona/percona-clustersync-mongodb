package repl

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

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

// Catalog defines the catalog operations required by the repl.
type Catalog interface {
	catalog.BaseCatalog
	targetDatabaseClaims
	targetCollections
	collectionModifier

	UUIDMap() catalog.UUIDMap
	CollectionSharded(db, coll string) (bool, bool)
	DropIndex(ctx context.Context, db, coll, index string) error
	// RetryShardKeyIndexes creates the indexes of db.coll again that failed to
	// create and start with shardKey.
	RetryShardKeyIndexes(ctx context.Context, db, coll string, shardKey bson.D) error
	Rename(ctx context.Context, db, coll, toDB, toColl string) error
}

// targetCollections reads target collections and the catalog's entries for
// them: the evidence a replayed DDL event and a clone-window event are judged
// by, and failColls claims.
type targetCollections interface {
	// TargetNamespaceStates reads what the target lists under the names
	// colls of database db, in one listing. An absent name maps to the zero
	// state.
	TargetNamespaceStates(ctx context.Context, db string, colls ...string) (map[string]mdb.NamespaceState, error)
	// ReconcileRename moves the catalog entry of a rename the target already
	// reflects, without sending anything.
	ReconcileRename(ctx context.Context, db, coll, targetDB, targetColl string) error
	// CollectionAddedAt returns the source cluster time the clone captured
	// right before copying db.coll, zero for one change replication created.
	CollectionAddedAt(db, coll string) bson.Timestamp
	// CollectionClaimed reports whether a failColls migration claimed db.coll.
	CollectionClaimed(db, coll string) bool
	// ClaimCollection claims ns before a first write into it under failColls,
	// saving the claim when save is set.
	ClaimCollection(ctx context.Context, ns catalog.Namespace, save bool) error
}

// targetDatabaseClaims is the catalog's claims on target databases, with the
// collision check before a first use and disownment on an eligible source
// dropDatabase. Every database passed to it or returned by it is a
// source database: the catalog resolves the target database, and its claim
// names the source database it is used for.
type targetDatabaseClaims interface {
	CollisionResolution() catalog.CollisionResolution
	ClaimedDatabases() map[string]struct{}
	IsDatabaseClaimed(db string) bool
	// UseDatabases is the check before the first use of dbs, every database
	// one event uses, passed together: a mapping collision among them or
	// with the claims is returned before any is checked, then each one the
	// catalog has not claimed is checked and claimed, in order.
	UseDatabases(ctx context.Context, dbs ...string) error
	ApplySourceDropDatabase(ctx context.Context, db string, selected, afterClone, stale bool) error
}

// collectionModifier applies collMod changes to target collections, views and indexes.
type collectionModifier interface {
	ModifyIndex(ctx context.Context, db, coll string, mods *catalog.ModifyIndexOption) error
	ModifyCappedCollection(ctx context.Context, db, coll string, sizeBytes, maxDocs *int64) error
	ModifyView(ctx context.Context, db, view, viewOn string, pipeline any) error
	ModifyChangeStreamPreAndPostImages(ctx context.Context, db, coll string, enabled bool) error
	ModifyValidation(
		ctx context.Context, db, coll string,
		validator *bson.Raw, validationLevel, validationAction *string,
	) error
}

var ErrOplogHistoryLost = errors.New("oplog history is lost")

const advanceTimePseudoEvent = "@tick"

// implicitCollationMajor is the first major version of a target that needs no
// explicit simple collation on writes to a sharded collection.
const implicitCollationMajor = 8

type barrierController interface {
	Barrier() error
	ReleaseBarrier()
}

// Options configures change replication.
type Options struct {
	// WriteConcern applies to replicated documents only; nil defaults to majority.
	WriteConcern *writeconcern.WriteConcern
	// UseCollectionBulkWrite indicates whether to use collection-level bulk write
	// instead of client bulk write. Default: false (use client bulk write).
	UseCollectionBulkWrite bool
	// NumWorkers is the number of change replication workers.
	// 0 means auto (defaults to runtime.NumCPU()).
	NumWorkers int
	// ChangeStreamBatchSize is the batch size for MongoDB change streams.
	// 0 means auto (defaults to config.ChangeStreamBatchSize).
	ChangeStreamBatchSize int
	// EventQueueSize is the buffer size of the channel between the change stream
	// reader and the dispatcher.
	// 0 means auto (defaults to config.ReplQueueSize).
	EventQueueSize int
	// WorkerQueueSize is the per-worker routed event channel buffer size.
	// 0 means auto (defaults to config.ReplQueueSize).
	WorkerQueueSize int
	// BulkOpsSize is the maximum number of operations per bulk write.
	// 0 means auto (defaults to config.BulkOpsSize).
	BulkOpsSize int
	// WorkerFlushInterval is the maximum interval between worker bulk write flushes.
	// 0 means auto (defaults to config.WorkerFlushInterval).
	WorkerFlushInterval time.Duration
	// WorkerBulkQueueSize is the number of pending bulks per worker for async writes.
	// 0 means auto (defaults to config.WorkerBulkQueueSize).
	WorkerBulkQueueSize int
}

func (o *Options) applyDefaults() {
	if o.WriteConcern == nil {
		o.WriteConcern = writeconcern.Majority()
	}
	if o.NumWorkers <= 0 {
		o.NumWorkers = runtime.NumCPU()
	}

	if o.ChangeStreamBatchSize <= 0 {
		o.ChangeStreamBatchSize = config.ChangeStreamBatchSize
	}

	// The driver takes an int32.
	o.ChangeStreamBatchSize = min(o.ChangeStreamBatchSize, math.MaxInt32)

	if o.EventQueueSize <= 0 {
		o.EventQueueSize = config.ReplQueueSize
	}

	if o.WorkerQueueSize <= 0 {
		o.WorkerQueueSize = config.ReplQueueSize
	}

	if o.BulkOpsSize <= 0 {
		o.BulkOpsSize = config.BulkOpsSize
	}

	if o.WorkerFlushInterval <= 0 {
		o.WorkerFlushInterval = config.WorkerFlushInterval
	}

	if o.WorkerBulkQueueSize <= 0 {
		o.WorkerBulkQueueSize = config.WorkerBulkQueueSize
	}
}

// Repl handles change replication from the source cluster to the target cluster.
type Repl struct {
	source *mongo.Client // Source MongoDB client
	target *mongo.Client // Target MongoDB client

	sourceVer mdb.ServerVersion

	resolver sel.Resolver // Namespace resolver
	catalog  Catalog      // Catalog for managing collections and indexes

	options *Options // Change replication options

	lastReplicatedTime bson.Timestamp
	resumePoint        bson.Timestamp // inclusive resume point: events before it are handled; never tick-driven
	// cloneFinishTS ends the clone window: a source event after it is newer
	// than everything the clone copied.
	cloneFinishTS bson.Timestamp
	// claimedAt tracks the migration's target database claims by source
	// database, with the cluster time of the event that established each
	// current claim. Claims already present at the start of this execution
	// have zero timestamps. Only the dispatcher updates the map.
	claimedAt map[string]bson.Timestamp
	// lastHandled is the _id of the last event the dispatcher handled, and
	// lastHandledTS its cluster time. Only the dispatcher goroutine touches
	// them.
	lastHandled   bson.Raw
	lastHandledTS bson.Timestamp
	// lastHandledInvalidate marks lastHandled as an invalidate's token.
	lastHandledInvalidate bool
	// lastHandledNS is the namespace that event names, empty before the first
	// event of an execution.
	lastHandledNS catalog.Namespace
	// uuidMap is the dispatcher's map of the catalog's source UUIDs, renewed
	// after every DDL event. Only the dispatcher goroutine touches it.
	uuidMap catalog.UUIDMap

	// saver saves a checkpoint of the migration and returns once it is
	// acknowledged; see [Repl.SetCheckpointSaver].
	saver func(ctx context.Context) error
	// resumeToken, when set, is where change replication resumes (startAfter)
	// instead of resumePoint: the _id of the last event handled at a
	// point where the workers were drained. It is retired once the resume
	// point strictly passes resumeTokenTS.
	resumeToken   bson.Raw
	resumeTokenTS bson.Timestamp
	// resumeTokenInvalidate marks resumeToken as an invalidate's token, which
	// the server accepts only through startAfter.
	resumeTokenInvalidate bool
	// pending is the DDL event saved before it was sent and not yet saved
	// as applied. It directly follows resumeToken in the stream.
	pending *PendingDDL
	// held is set while a DDL event is being sent: the catalog can already
	// reflect it while pending still says it is not applied, so no checkpoint
	// may be published (see CheckpointHeld).
	held bool

	lock sync.Mutex
	err  error

	eventsRead    atomic.Int64
	eventsApplied int64

	startTime time.Time
	pauseTime time.Time

	pausing bool
	pauseCh chan struct{}
	doneCh  chan struct{}

	pool *workerPool

	expectMovePrimaryInvalidate bool
	sourceIsSharded             bool
	targetIsSharded             bool
	// placementTime reads when the source last placed a database on a
	// primary shard (mdb.DatabasePlacementTime).
	placementTime func(ctx context.Context, db string) (bson.Timestamp, error)

	useCollectionBulk  bool
	useSimpleCollation bool
}

// Status represents the status of change replication.
type Status struct {
	StartTime time.Time
	PauseTime time.Time
	Pausing   bool // a pause is in progress (requested, not yet paused)

	LastReplicatedTime bson.Timestamp // Last replicated time; an idle-stream tick can advance it
	// ResumePoint is the inclusive resume point: every event strictly
	// before it is handled; events sharing its timestamp may need replay.
	ResumePoint   bson.Timestamp
	EventsRead    int64 // Number of events read from the source
	EventsApplied int64 // Number of events applied

	Err error
}

//go:inline
func (s *Status) IsStarted() bool {
	return !s.StartTime.IsZero()
}

//go:inline
func (s *Status) IsRunning() bool {
	return s.IsStarted() && !s.IsPaused()
}

//go:inline
func (s *Status) IsPaused() bool {
	return !s.PauseTime.IsZero()
}

// NewRepl creates a new Repl instance.
func NewRepl(
	source, target *mongo.Client,
	cat Catalog,
	resolver sel.Resolver,
	opts *Options,
	sourceVer mdb.ServerVersion,
	sourceIsSharded bool,
	targetIsSharded bool,
) *Repl {
	opts.applyDefaults()

	lg := log.New("repl")
	lg.Infof("Config: TargetWriteConcern: %v", opts.WriteConcern.W)
	lg.Infof("Config: NumWorkers: %d", opts.NumWorkers)
	lg.Infof("Config: UseCollectionBulkWrite: %t", opts.UseCollectionBulkWrite)
	lg.Infof("Config: ChangeStreamBatchSize: %d", opts.ChangeStreamBatchSize)
	lg.Infof("Config: EventQueueSize: %d", opts.EventQueueSize)
	lg.Infof("Config: WorkerQueueSize: %d", opts.WorkerQueueSize)
	lg.Infof("Config: BulkOpsSize: %d", opts.BulkOpsSize)
	lg.Infof("Config: WorkerFlushInterval: %s", opts.WorkerFlushInterval)
	lg.Infof("Config: WorkerBulkQueueSize: %d", opts.WorkerBulkQueueSize)

	return &Repl{
		source:          source,
		target:          target,
		sourceVer:       sourceVer,
		resolver:        resolver,
		catalog:         cat,
		options:         opts,
		pauseCh:         make(chan struct{}),
		doneCh:          make(chan struct{}),
		sourceIsSharded: sourceIsSharded,
		targetIsSharded: targetIsSharded,
		placementTime: func(ctx context.Context, db string) (bson.Timestamp, error) {
			return mdb.DatabasePlacementTime(ctx, source, db)
		},
	}
}

// Checkpoint represents the saved state of change replication for a restore.
type Checkpoint struct {
	StartTime          time.Time      `bson:"startTime,omitempty"`
	PauseTime          time.Time      `bson:"pauseTime,omitempty"`
	EventsRead         int64          `bson:"eventsRead,omitempty"`
	EventsApplied      int64          `bson:"events,omitempty"`
	LastReplicatedTime bson.Timestamp `bson:"lastOpTS,omitempty"`
	ResumePoint        bson.Timestamp `bson:"checkpointOpTS,omitempty"`
	// ResumeToken, when present, is where change replication resumes (startAfter)
	// instead of ResumePoint.
	ResumeToken bson.Raw `bson:"resumeToken,omitempty"`
	// ResumeTokenInvalidate marks ResumeToken as an invalidate's token.
	ResumeTokenInvalidate bool `bson:"resumeTokenInvalidate,omitempty"`
	// PendingDDL is the DDL event right after ResumeToken, saved before it
	// was sent and not known to be applied.
	PendingDDL         *PendingDDL `bson:"pendingDDL,omitempty"`
	Error              string      `bson:"error,omitempty"`
	UseClientBulkWrite bool        `bson:"clientBulk,omitempty"`
}

// SetCheckpointSaver installs save, which saves a checkpoint of the
// migration and returns once it is acknowledged. A DDL event that sends a
// command to the target is bracketed by two saves with the workers drained
// (ADR 0003): before it is sent, holding the token of the event before it
// and the pending event, and after it, holding its own token.
func (r *Repl) SetCheckpointSaver(save func(ctx context.Context) error) {
	r.lock.Lock()
	defer r.lock.Unlock()

	r.saver = save
}

// CheckpointHeld reports whether a DDL event is being sent. The catalog may
// already reflect it while the replay state still has it pending, so the
// caller skips capturing the migration's checkpoint.
func (r *Repl) CheckpointHeld() bool {
	r.lock.Lock()
	defer r.lock.Unlock()

	return r.held
}

func (r *Repl) Checkpoint() *Checkpoint {
	r.lock.Lock()
	defer r.lock.Unlock()

	if r.startTime.IsZero() && r.err == nil {
		return nil
	}

	applied := r.eventsApplied
	if r.pool != nil {
		applied += r.pool.TotalEventsApplied()
	}

	cp := &Checkpoint{
		StartTime:             r.startTime,
		PauseTime:             r.pauseTime,
		EventsRead:            applied,
		EventsApplied:         applied,
		LastReplicatedTime:    r.lastReplicatedTime,
		ResumePoint:           r.resumePoint,
		ResumeToken:           r.resumeToken,
		ResumeTokenInvalidate: r.resumeTokenInvalidate,
		PendingDDL:            r.pending,
		UseClientBulkWrite:    !r.useCollectionBulk,
	}

	if r.err != nil {
		cp.Error = r.err.Error()
	}

	return cp
}

func (r *Repl) Recover(ctx context.Context, cp *Checkpoint) error {
	r.lock.Lock()
	defer r.lock.Unlock()

	if r.err != nil {
		return errors.Wrap(r.err, "cannot recover due an existing error")
	}

	if !r.startTime.IsZero() {
		return errors.New("cannot recovery: already used")
	}

	interrupted := cp.PauseTime.IsZero()
	pauseTime := cp.PauseTime
	if pauseTime.IsZero() {
		pauseTime = time.Now()
	}

	r.startTime = cp.StartTime
	r.pauseTime = pauseTime
	r.eventsApplied = cp.EventsApplied
	r.eventsRead.Store(cp.EventsApplied)
	r.lastReplicatedTime = cp.LastReplicatedTime
	r.resumePoint = cp.ResumePoint
	// Fall back to the legacy single-timestamp field for checkpoints persisted
	// before checkpointOpTS existed. Pre-split, the single saved field
	// (lastOpTS) was the resume point, so using it here preserves the saved
	// replay position.
	if r.resumePoint.IsZero() {
		r.resumePoint = r.lastReplicatedTime
	}
	// Restore does not undo target writes, so replay can start earlier than
	// the retained last replicated time. That time may also include idle
	// ticks. If interrupted, raise it to the resume point when it trails it.
	if interrupted && r.lastReplicatedTime.Before(r.resumePoint) {
		r.lastReplicatedTime = r.resumePoint
	}

	err := r.recoverResumeToken(cp)
	if err != nil {
		return err
	}

	r.pending = cp.PendingDDL

	targetVer, err := mdb.Version(ctx, r.target)
	if err != nil {
		return errors.Wrap(err, "target version")
	}

	r.useCollectionBulk = !cp.UseClientBulkWrite
	r.useSimpleCollation = targetVer.Major() < implicitCollationMajor

	if cp.Error != "" {
		r.err = errors.New(cp.Error)
	}

	return nil
}

// recoverResumeToken takes the resume token of cp, if it has one. The caller
// holds r.lock.
func (r *Repl) recoverResumeToken(cp *Checkpoint) error {
	if len(cp.ResumeToken) == 0 {
		return nil
	}

	tokenTS, err := mdb.ResumeTokenTimestamp(cp.ResumeToken)
	if err != nil {
		return errors.Wrap(err, "decode saved resume token")
	}

	r.resumeToken = cloneRaw(cp.ResumeToken)
	r.resumeTokenTS = tokenTS
	r.resumeTokenInvalidate = cp.ResumeTokenInvalidate

	return nil
}

// Status returns the current change replication status.
func (r *Repl) Status() Status {
	r.lock.Lock()
	defer r.lock.Unlock()

	applied := r.eventsApplied
	if r.pool != nil {
		applied += r.pool.TotalEventsApplied()
	}

	return Status{
		LastReplicatedTime: r.lastReplicatedTime,
		ResumePoint:        r.resumePoint,
		EventsRead:         r.eventsRead.Load(),
		EventsApplied:      applied,

		StartTime: r.startTime,
		PauseTime: r.pauseTime,
		Pausing:   r.pausing,

		Err: r.err,
	}
}

// ResetError clears any error stored in the Repl instance.
func (r *Repl) ResetError() {
	r.lock.Lock()
	defer r.lock.Unlock()

	r.err = nil
}

func (r *Repl) Done() <-chan struct{} {
	r.lock.Lock()
	defer r.lock.Unlock()

	return r.doneCh
}

// Start begins change replication inclusively at startAt.
// cloneFinishTS is the source cluster time at which the clone finished.
func (r *Repl) Start(ctx context.Context, startAt, cloneFinishTS bson.Timestamp) error {
	r.lock.Lock()
	defer r.lock.Unlock()

	if r.err != nil {
		return errors.Wrap(r.err, "cannot start due an existing error")
	}

	if !r.startTime.IsZero() {
		return errors.New("already started")
	}

	targetVer, err := mdb.Version(ctx, r.target)
	if err != nil {
		return errors.Wrap(err, "target version")
	}

	r.useCollectionBulk = !mdb.Support(targetVer).ClientBulkWrite() || r.options.UseCollectionBulkWrite
	r.useSimpleCollation = targetVer.Major() < implicitCollationMajor

	if r.useCollectionBulk {
		log.New("repl").Debug("Use collection-level bulk write")
	}

	// The pool shares the execution's context: canceling it abandons queued
	// and in-flight bulks instead of draining them. An operator pause cancels
	// only the change-stream watch (see run), so it still drains.
	r.pool = newWorkerPool(
		ctx, r.options, r.source, r.target, r.resolver, r.useCollectionBulk, r.useSimpleCollation,
	)

	r.lastReplicatedTime = startAt
	r.resumePoint = startAt
	r.resumeToken = nil
	r.resumeTokenTS = bson.Timestamp{}
	r.resumeTokenInvalidate = false
	r.pending = nil
	r.cloneFinishTS = cloneFinishTS
	// Scope the movePrimary-invalidate expectation to this execution; clear any
	// stale arming left over from a prior failed or paused execution.
	r.expectMovePrimaryInvalidate = false

	go r.run(ctx, streamStart{at: startAt}, nil)

	r.startTime = time.Now()

	log.New("repl").With(log.OpTime(startAt.T, startAt.I)).
		Info("Change Replication started")

	return nil
}

// Pause pauses the change replication.
func (r *Repl) Pause(_ context.Context) error {
	r.lock.Lock()
	defer r.lock.Unlock()

	if r.startTime.IsZero() {
		return errors.New("not running")
	}

	if r.pausing {
		return errors.New("already pausing")
	}

	if !r.pauseTime.IsZero() {
		return errors.New("already paused")
	}

	r.doPause()

	return nil
}

// Resume continues change replication after the saved resume token when set,
// otherwise inclusively from the resume point. cloneFinishTS is the source
// cluster time at which the clone finished.
func (r *Repl) Resume(ctx context.Context, cloneFinishTS bson.Timestamp) error {
	r.lock.Lock()
	defer r.lock.Unlock()

	log.New("repl").Debug("Change Replication is resuming")

	if r.startTime.IsZero() {
		return errors.New("not started")
	}

	if r.pausing {
		return errors.New("pausing")
	}

	if r.pauseTime.IsZero() {
		return errors.New("not paused")
	}

	if r.resumePoint.IsZero() {
		return errors.New("missing resume point")
	}

	r.cloneFinishTS = cloneFinishTS
	r.pauseTime = time.Time{}
	r.doneCh = make(chan struct{})
	r.pool = newWorkerPool(
		ctx, r.options, r.source, r.target, r.resolver, r.useCollectionBulk, r.useSimpleCollation,
	)

	start := streamStart{
		at: r.resumePoint, token: cloneRaw(r.resumeToken), invalidated: r.resumeTokenInvalidate,
	}
	go r.run(ctx, start, r.pending)

	lg := log.New("repl").With(log.OpTime(r.resumePoint.T, r.resumePoint.I))
	if start.token != nil {
		lg = log.New("repl").With(log.OpTime(r.resumeTokenTS.T, r.resumeTokenTS.I))
	}

	lg.Info("Change Replication resumed")

	return nil
}

// handledEvent is the token, cluster time and kind of the last event the
// dispatcher handled.
type handledEvent struct {
	token      bson.Raw
	ts         bson.Timestamp
	invalidate bool
}

// streamStart is where an execution opens its change stream: right after
// token when one is set, otherwise at cluster time at, inclusively.
// invalidated marks token as an invalidate's.
type streamStart struct {
	at          bson.Timestamp
	token       bson.Raw
	invalidated bool
}

func (s streamStart) options() *options.ChangeStreamOptionsBuilder {
	if s.token != nil {
		return options.ChangeStream().SetStartAfter(s.token)
	}

	at := s.at

	return options.ChangeStream().SetStartAtOperationTime(&at)
}

const (
	maxWatchDelay        = 30 * time.Second
	maxWriteRetryDelay   = 30 * time.Second
	poolProgressInterval = 500 * time.Millisecond
)

// run reads the stream from start and dispatches its events. awaitPending is
// a DDL event saved before it was sent and never saved as applied: the stream
// resumes right before it, so it must be the first event dispatched.
func (r *Repl) run(ctx context.Context, start streamStart, awaitPending *PendingDDL) {
	pool := r.pool // Start/Resume initialized it; the pointer is stable for this execution.
	progressTicker := time.NewTicker(poolProgressInterval)
	stopProgress := make(chan struct{})
	var progressWG sync.WaitGroup
	progressWG.Go(func() {
		r.trackPoolProgress(pool, progressTicker.C, stopProgress)
	})

	watchDone := make(chan struct{})

	defer func() {
		progressTicker.Stop()
		close(stopProgress)
		// Join before taking r.lock or stopping the pool: the tracker uses both.
		progressWG.Wait()
		// Join the watch so no change-stream read or setFailed outlives Done.
		<-watchDone

		r.stopExecution(ctx, pool, handledEvent{r.lastHandled, r.lastHandledTS, r.lastHandledInvalidate})
	}()

	changeEventCh := make(chan *ChangeEvent, r.options.EventQueueSize)

	go func() {
		defer close(watchDone)
		defer close(changeEventCh)

		r.watchUntilPaused(ctx, start, changeEventCh)
	}()

	r.seedDispatcher(start)
	r.dispatchEvents(ctx, changeEventCh, awaitPending)
}

// trackPoolProgress follows worker commits independently of the dispatcher,
// including while it is idle or blocked in a DDL barrier. run owns its lifetime.
func (r *Repl) trackPoolProgress(pool *workerPool, ticks <-chan time.Time, stop <-chan struct{}) {
	for {
		select {
		case <-ticks:
			r.advancePoolCheckpoint(pool)
		case <-stop:
			return
		}
	}
}

// advancePoolCheckpoint advances the resume point to the pool's ResumeBound
// (minimum committed TS, or first routed TS for a worker with no commit; the
// same bound run's final checkpoint uses) and the last replicated time to the
// pool's ReportingBound, which ignores fully drained workers so reporting
// keeps moving under uneven routing. Both locks are released before r.lock is
// taken.
//
// During a DDL barrier, all routed events precede the DDL on first delivery,
// so neither value can exceed it before the dispatcher applies the DDL. A
// timestamp resume is inclusive, so shouldSkipReplay discards events strictly
// before the current resume point. watchWithRetry instead reopens after the
// last queued event's token and preserves stream order.
func (r *Repl) advancePoolCheckpoint(pool *workerPool) {
	cp := pool.ResumeBound()
	reported := pool.ReportingBound()

	r.lock.Lock()
	defer r.lock.Unlock()

	if !cp.IsZero() {
		r.advanceCheckpoint(cp)
	}

	if !reported.IsZero() {
		r.advanceLastReplicatedTime(reported)
	}
}

// stopExecution settles the execution after its watch and progress tracker have
// joined. Leave the pool visible while Stop drains so status and checkpoints
// can read live counters without waiting for target writes.
//
// A pause that drained every handled event saves the token of the last one,
// lastHandled, so the resumed stream continues right after it: a timestamp
// would redeliver the events sharing its cluster time.
func (r *Repl) stopExecution(ctx context.Context, pool *workerPool, last handledEvent) {
	err := pool.Stop(ctx)

	r.lock.Lock()
	defer r.lock.Unlock()

	r.eventsApplied += pool.TotalEventsApplied()
	r.advanceCheckpoint(pool.ResumeBound())
	r.pool = nil
	if r.err == nil && err != nil {
		r.err = err
		log.New("repl").Error(err, "Stop change replication")
	}

	// The last handled event is the resume position of a clean stop.
	if r.err == nil && ctx.Err() == nil && r.pending == nil {
		r.advanceResumeToken(last)
	}

	r.expectMovePrimaryInvalidate = false
	r.pauseTime = time.Now()
	r.pausing = false

	lg := log.New("repl").With(log.OpTime(r.lastReplicatedTime.T, r.lastReplicatedTime.I))
	switch {
	case r.err != nil:
		lg.Debug("Change Replication stopped after failure")
	case ctx.Err() != nil:
		lg.Debug("Change Replication stopped after cancellation")
	default:
		lg.Info("Change Replication paused")
	}

	close(r.doneCh)
}

// advanceResumeToken moves the resume token to the last handled event, unless it
// is already past it. The caller holds r.lock.
func (r *Repl) advanceResumeToken(last handledEvent) {
	if len(last.token) == 0 || last.ts.Before(r.resumeTokenTS) {
		return
	}

	r.resumeToken = cloneRaw(last.token)
	r.resumeTokenTS = last.ts
	r.resumeTokenInvalidate = last.invalidate
}

// watchUntilPaused reads the stream from start into changeEventCh until a
// pause or the end of ctx, and fails the migration on any other end.
func (r *Repl) watchUntilPaused(ctx context.Context, start streamStart, changeEventCh chan<- *ChangeEvent) {
	// A pause cancels only the watch; the execution's ctx stays alive so
	// the pool drains. Its cancellation reaches the watch through the
	// parent.
	watchCtx, cancelWatch := context.WithCancel(ctx)
	defer cancelWatch()

	go func() {
		select {
		case <-r.pauseCh:
			cancelWatch()
		case <-watchCtx.Done():
		}
	}()

	err := r.watchWithRetry(watchCtx, start, changeEventCh)
	if err == nil || watchCtx.Err() != nil || errors.Is(err, context.Canceled) {
		return
	}

	if mdb.IsChangeStreamHistoryLost(err) || mdb.IsCappedPositionLost(err) {
		err = ErrOplogHistoryLost
	}

	r.setFailed(err, "Watch change stream")
}

// readPosition is where the watch reopens its change stream: right after the
// last event it queued for the dispatcher, or where the execution started when
// it has queued none.
type readPosition struct {
	start streamStart
	// token is the _id of the last event queued.
	token bson.Raw
	// invalidated is set when that event is an invalidate, whose token the
	// server accepts only through startAfter.
	invalidated bool
	// rejected is set once the server rejected the position's invalidate
	// token and a startAfter reopen is being tried.
	rejected bool
}

func (p *readPosition) options() *options.ChangeStreamOptionsBuilder {
	if p.token != nil {
		return options.ChangeStream().SetStartAfter(p.token)
	}

	return p.start.options()
}

// queued records token, the _id of an event just queued. It keeps token, which
// must not share its bytes with the event: the dispatcher owns those once it has
// the event.
func (p *readPosition) queued(token bson.Raw, invalidate bool) {
	if p == nil || len(token) == 0 {
		return
	}

	p.token = token
	p.invalidated = invalidate
	p.rejected = false
}

// watchError replaces the first InvalidResumeToken on an invalidate with
// [reopenAfterInvalidateError], so the stream reopens with startAfter. Once
// that reopen is refused too, with no event queued since, the rejection is
// terminal: reopening with the same token cannot get past it.
func (p *readPosition) watchError(err error) error {
	if !p.invalidated || !mdb.IsInvalidResumeToken(err) || p.rejected {
		return err
	}

	p.rejected = true

	return reopenAfterInvalidateError{msg: err.Error()}
}

// reopenAfterInvalidateError replaces InvalidResumeToken when the stream sits
// on an invalidate: the driver's own resume uses resumeAfter, which the
// server rejects for an invalidate token, and reopening with startAfter is
// the remedy, not a reason to stop.
type reopenAfterInvalidateError struct{ msg string }

func (e reopenAfterInvalidateError) Error() string { return e.msg }

// watchWithRetry reads the change stream from start and reopens it after a
// recoverable error right behind the last event it queued, so a reopened
// stream only appends events after those already queued, even when they share
// a cluster time. With none queued, it reuses start. Once an event is queued,
// it never rewinds to the resume point: events read before the error may still
// be queued behind the dispatcher, and redelivering them after newer ones
// would replay a DDL event behind writes that followed it.
func (r *Repl) watchWithRetry(
	ctx context.Context,
	start streamStart,
	changeCh chan<- *ChangeEvent,
) error {
	pos := &readPosition{start: start, invalidated: start.token != nil && start.invalidated}

	return mdb.RetryWithBackoff( //nolint:wrapcheck // The caller classifies it and names the watch.
		ctx, func() error {
			err := r.watchChangeEvents(ctx, pos.options(), changeCh, pos)
			if err == nil {
				return nil
			}

			var invalidateErr changeStreamInvalidateError
			if errors.As(err, &invalidateErr) {
				log.New("repl:watch").With(
					log.OpTime(invalidateErr.clusterTime.T, invalidateErr.clusterTime.I),
				).Warn("change stream invalidated; reconnecting with startAfter")

				return err
			}

			return pos.watchError(err)
		}, isChangeStreamUnrecoverable,
		mdb.DefaultRetryInterval, maxWatchDelay, 0,
	)
}

type changeCursor interface {
	TryNext(ctx context.Context) bool
	Current() bson.Raw
	ResumeToken() bson.Raw
	Err() error
	ID() int64
}

type mongoChangeCursor struct {
	*mongo.ChangeStream
}

func (c mongoChangeCursor) Current() bson.Raw {
	return c.ChangeStream.Current
}

func (r *Repl) watchChangeEvents(
	ctx context.Context,
	streamOptions *options.ChangeStreamOptionsBuilder,
	changeCh chan<- *ChangeEvent,
	pos *readPosition,
) error {
	//nolint:gosec // applyDefaults keeps it between 1 and MaxInt32.
	batchSize := int32(r.options.ChangeStreamBatchSize)

	cur, err := r.source.Watch(ctx, mongo.Pipeline{},
		streamOptions.SetShowExpandedEvents(true).
			SetBatchSize(batchSize).
			SetMaxAwaitTime(config.ChangeStreamAwaitTime))
	if err != nil {
		return errors.Wrap(err, "open")
	}

	defer func() {
		err := util.CtxWithTimeout(context.WithoutCancel(ctx), config.CloseCursorTimeout, cur.Close)
		if err != nil {
			log.New("repl:watch").Error(err, "Close change stream cursor")
		}
	}()

	return r.drainChangeStream(ctx, mongoChangeCursor{cur}, changeCh, func(ctx context.Context) (bson.Timestamp, error) {
		return mdb.AdvanceClusterTime(ctx, r.source)
	}, pos)
}

// drainChangeStream queues the stream's events for the dispatcher and records
// each queued event in pos (nil records nothing).
func (r *Repl) drainChangeStream(
	ctx context.Context,
	cur changeCursor,
	changeCh chan<- *ChangeEvent,
	advance func(context.Context) (bson.Timestamp, error),
	pos *readPosition,
) error {
	for {
		batch, err := r.forwardEvents(ctx, cur, changeCh, pos)
		if err != nil || batch.canceled {
			return err
		}

		err = isChangeStreamTerminationError(batch.invalidateErr, cur.Err(), cur.ID())
		if err != nil {
			return err
		}

		if batch.hasEvents {
			continue
		}

		if !forwardTick(ctx, cur, changeCh) {
			return nil
		}

		// Stimulate the idle source oplog at the getMore cadence instead of
		// waiting for periodic server no-ops. The note is never the tick value.
		// Worker progress is tracked independently by trackPoolProgress.
		_, err = advance(ctx)
		if errors.Is(err, context.Canceled) {
			return nil
		}

		if err != nil {
			log.New("watch").Error(err, "Unable to advance the source cluster time")
		}
	}
}

// forwardedBatch is what [Repl.forwardEvents] took from the cursor.
type forwardedBatch struct {
	hasEvents bool
	// canceled is set when the context ended before an event was queued.
	canceled bool
	// invalidateErr is set when the batch held an invalidate.
	invalidateErr *changeStreamInvalidateError
}

// forwardEvents queues the events the cursor returns until its next empty batch.
func (r *Repl) forwardEvents(
	ctx context.Context, cur changeCursor, changeCh chan<- *ChangeEvent, pos *readPosition,
) (forwardedBatch, error) {
	var batch forwardedBatch

	for cur.TryNext(ctx) {
		batch.hasEvents = true
		r.eventsRead.Add(1)
		metrics.IncEventsRead()

		change := &ChangeEvent{}
		change.RawData = append(change.RawData, cur.Current()...)

		err := parseEventHeader(change.RawData, &change.EventHeader)
		if err != nil {
			return batch, err
		}

		// The dispatcher parses a DDL event's body into this same struct
		// after receiving it, over the bytes of its token too, so everything
		// this loop needs is copied before the send.
		token, isInvalidate := cloneRaw(change.ID), change.OperationType == Invalidate

		var invalidateErr *changeStreamInvalidateError
		if isInvalidate {
			invalidateErr = &changeStreamInvalidateError{
				invalidEventID: token,
				clusterTime:    change.ClusterTime,
			}
		}

		if !queueChange(ctx, changeCh, change) {
			batch.canceled = true

			return batch, nil
		}

		pos.queued(token, isInvalidate)

		if invalidateErr != nil {
			batch.invalidateErr = invalidateErr
		}
	}

	return batch, nil
}

func isChangeStreamTerminationError(invalidateErr *changeStreamInvalidateError, cursorErr error, cursorID int64) error {
	if invalidateErr != nil {
		return *invalidateErr
	}

	if cursorErr != nil {
		return errors.Wrap(cursorErr, "cursor")
	}

	if cursorID == 0 {
		return errors.New("change stream cursor closed by server")
	}

	return nil
}

// forwardTick queues the scanned frontier of an empty batch and reports false
// when ctx ended first.
//
// An empty batch's postBatchResumeToken is the server's scanned frontier: no
// matching event before it remains undelivered. The spec states only that the
// token marks the oplog position scanned so far; the "nothing undelivered
// before it" property is inferred from the token's documented purpose, resuming
// a stream without missing events. Re-check this inference first if ticks ever
// run ahead of applied data.
func forwardTick(ctx context.Context, cur changeCursor, changeCh chan<- *ChangeEvent) bool {
	ts, err := mdb.ResumeTokenTimestamp(cur.ResumeToken())
	if err != nil {
		log.New("repl:watch").Debugf("Unable to decode change stream resume token: %v", err)

		return true
	}

	return queueChange(ctx, changeCh, &ChangeEvent{
		OperationType: advanceTimePseudoEvent,
		ClusterTime:   ts,
	})
}

type changeStreamInvalidateError struct {
	invalidEventID bson.Raw
	clusterTime    bson.Timestamp
}

func (e changeStreamInvalidateError) Error() string {
	return fmt.Sprintf("change stream invalidated at cluster time %d.%d", e.clusterTime.T, e.clusterTime.I)
}

// isChangeStreamUnrecoverable reports errors a reopened stream cannot get
// past. A rejected or foreign resume token is one of them: falling back to a
// timestamp would replay events the token was saved to skip.
func isChangeStreamUnrecoverable(err error) bool {
	return mdb.IsChangeStreamHistoryLost(err) || mdb.IsCappedPositionLost(err) ||
		mdb.IsChangeStreamFatal(err) || mdb.IsInvalidResumeToken(err)
}

// seedDispatcher sets the state only the dispatcher goroutine touches from the
// catalog and from where the stream starts.
func (r *Repl) seedDispatcher(start streamStart) {
	r.uuidMap = r.catalog.UUIDMap()
	// The catalog returns source databases, the key of claimedAt.
	r.claimedAt = make(map[string]bson.Timestamp)
	for db := range r.catalog.ClaimedDatabases() {
		r.claimedAt[db] = bson.Timestamp{}
	}

	r.lastHandled = start.token
	r.lastHandledTS = bson.Timestamp{}
	r.lastHandledInvalidate = start.token != nil && start.invalidated
	r.lastHandledNS = catalog.Namespace{}
	if start.token != nil {
		r.lastHandledTS, _ = mdb.ResumeTokenTimestamp(start.token)
	}
}

// dispatchEvents handles the events of changeEventCh in order until the watch
// ends, ctx is canceled or the migration fails. awaitPending, when set, must
// be the first event that is neither a tick nor a skipped replay.
func (r *Repl) dispatchEvents(
	ctx context.Context,
	changeEventCh <-chan *ChangeEvent,
	awaitPending *PendingDDL,
) {
	lg := log.New("repl")

	// lastRoutedTS tracks the ClusterTime of the last event routed to the pool.
	// Used by poolIdle to detect that no events were routed since the last barrier.
	var lastRoutedTS bson.Timestamp

	for {
		change, ok := r.nextEvent(ctx, changeEventCh)
		if !ok {
			return
		}

		metrics.SetReplEventQueueSize(len(changeEventCh))

		if change.OperationType == advanceTimePseudoEvent {
			lg.With(log.OpTime(change.ClusterTime.T, change.ClusterTime.I)).Trace("tick")

			r.applyTick(change.ClusterTime, lastRoutedTS)

			continue
		}

		if r.shouldSkipReplay(change) {
			r.traceReplaySkipped(lg, change)

			continue
		}

		if !r.redeliversPending(change, &awaitPending) || !r.dispatch(ctx, change, &lastRoutedTS) {
			return
		}

		r.markHandled(change)
	}
}

// nextEvent waits for the next event of changeEventCh. It returns false when
// the execution must stop, after failing the migration on a worker error.
func (r *Repl) nextEvent(ctx context.Context, changeEventCh <-chan *ChangeEvent) (*ChangeEvent, bool) {
	select {
	case change, ok := <-changeEventCh:
		return change, ok
	case err := <-r.pool.Err():
		// Workers report actual failures only, never abandonment.
		r.setFailed(err, "Worker error")

		return nil, false
	case <-ctx.Done():
		// Undispatched events are at or after the resume point; they replay.
		return nil, false
	}
}

// applyTick reports the stream's scanned cluster time only while the worker pool has
// committed every event routed to it (exact event accounting, see
// workerPool.Idle). This advances only the last replicated time, never the resume point.
func (r *Repl) applyTick(ts, lastRoutedTS bson.Timestamp) {
	if !r.poolIdle(lastRoutedTS) {
		log.New("repl").With(log.OpTime(ts.T, ts.I)).Trace("tick dropped: worker pool busy")

		return
	}

	r.lock.Lock()
	r.advanceLastReplicatedTime(ts)
	r.lock.Unlock()
}

// shouldSkipReplay reports whether change is a replayed event that must be
// skipped. Timestamp resumes are inclusive on every topology, and distinct
// events can share that timestamp. Only events strictly before the resume
// point can be discarded. Re-applying an older DDL, such as a drop, could
// discard newer writes that the saved resume point no longer replays.
// watchWithRetry follows the last queued event's token instead of rewinding
// to this timestamp.
//
// First-delivery events always carry a timestamp at or after the resume point
// (every advance comes from an applied or routed event, never from a tick), so
// strict `<` only ever matches redelivery.
func (r *Repl) shouldSkipReplay(change *ChangeEvent) bool {
	return r.isReplay(change)
}

// isReplay reports whether change is strictly before the inclusive resume point.
// Keep strict `<` semantics: timestamp-only `<=` is unsafe because MongoDB can
// emit multiple distinct change stream events with the same clusterTime.
func (r *Repl) isReplay(change *ChangeEvent) bool {
	r.lock.Lock()
	checkpoint := r.resumePoint
	r.lock.Unlock()

	return !checkpoint.IsZero() && change.ClusterTime.Before(checkpoint)
}

// traceReplaySkipped logs a redelivered event the dispatcher skips.
func (r *Repl) traceReplaySkipped(lg log.Logger, change *ChangeEvent) {
	attrs := append(eventNSAttrs(r.resolver, change.Namespace),
		log.OpTime(change.ClusterTime.T, change.ClusterTime.I))

	lg.With(attrs...).Trace("replayed event skipped")
}

// redeliversPending checks the first event of an execution restored with a
// pending DDL event: it must be that event. It clears *awaited once checked
// and returns false after failing the migration.
func (r *Repl) redeliversPending(change *ChangeEvent, awaited **PendingDDL) bool {
	pending := *awaited
	if pending == nil {
		return true
	}

	*awaited = nil

	if pending.matchesHeader(change) {
		return true
	}

	r.setFailed(errors.Errorf("pending %s was not redelivered first: got %s %s at %d.%d",
		pending, change.OperationType, change.Namespace, change.ClusterTime.T, change.ClusterTime.I),
		"Replay pending DDL")

	return false
}

// dispatch applies change, routes it to the workers or passes over it.
// It returns false when the execution must stop.
func (r *Repl) dispatch(ctx context.Context, change *ChangeEvent, lastRoutedTS *bson.Timestamp) bool {
	if change.Namespace.Database == config.PCSMDatabase {
		r.passOver(change, *lastRoutedTS)

		return true
	}

	// An invalidate names no namespace: it is handled before the scope
	// is asked, and acknowledged only after the workers drained.
	if change.OperationType == Invalidate {
		err := r.handleInvalidate(ctx, change, r.pool)
		if err != nil {
			return false
		}

		*lastRoutedTS = bson.Timestamp{}

		return true
	}

	handled, ok := r.selects(change)
	if !ok {
		return false
	}

	if !handled {
		r.passOver(change, *lastRoutedTS)

		return true
	}

	switch change.OperationType { //nolint:exhaustive // The default case takes every schema change.
	case Insert, Update, Delete, Replace:
		return r.dispatchDML(ctx, change, lastRoutedTS)

	default:
		if r.isShardCopy(change) {
			r.loggerForEvent(change).Debug("Another shard's copy of the DDL event just handled; skipped")
			r.passOver(change, *lastRoutedTS)

			return true
		}

		if !r.applyDDL(ctx, change) {
			return false
		}

		r.uuidMap = r.catalog.UUIDMap()
		*lastRoutedTS = bson.Timestamp{} // barrier flushed everything

		return true
	}
}

// handleInvalidate barriers the worker pool, then recovers or fails on a
// change-stream invalidate. It takes bc as a barrierController rather than
// using r.pool directly so tests can inject a fake pool and exercise the
// barrier/recovery/fail-closed paths without a live worker pool; production
// passes r.pool.
func (r *Repl) handleInvalidate(ctx context.Context, change *ChangeEvent, bc barrierController) error {
	err := bc.Barrier()
	if err != nil {
		// Safe to release even though Barrier failed: ReleaseBarrier waits for
		// each worker to receive on resumeCh or exit, so it also skips dead workers.
		bc.ReleaseBarrier()

		// A barrier over abandoned bulks reports an error by design (see
		// runWriter); under cancellation that is not a failure.
		if ctx.Err() == nil {
			r.setFailed(err, "Worker error during barrier")
		}

		return errors.Wrap(err, "worker error during barrier")
	}
	defer bc.ReleaseBarrier()

	if r.sourceIsPre8AndMongos() && r.takeExpectedMovePrimaryInvalidate() {
		r.lock.Lock()
		r.acceptInvalidateToken(change)
		r.advanceCheckpoint(change.ClusterTime)
		// pre-8 mongos movePrimary recovery moves the inclusive resume point to the
		// invalidate's cluster time and keeps its token, so a restored migration
		// resumes after it, and counts one synthetic applied event that never went
		// through a worker; this feeds the same total as pool.TotalEventsApplied()
		// via Checkpoint()/Status() (applied = r.eventsApplied + pool total).
		r.eventsApplied++
		r.lock.Unlock()

		metrics.AddEventsApplied(1)

		return nil
	}

	if r.sourceIsSharded && r.takeExpectedMovePrimaryInvalidate() {
		r.lock.Lock()
		r.acceptInvalidateToken(change)
		r.lock.Unlock()

		r.invalidateLogger(change).
			Warn("expected movePrimary invalidate; will reconnect with startAfter the invalidate token")

		return nil
	}

	invalidateErr := errors.New("change stream invalidated unexpectedly")
	r.invalidateLogger(change).Error(invalidateErr, "unexpected change stream invalidate; failing closed")
	r.setFailed(invalidateErr, "Invalidate event")

	return invalidateErr
}

// takeExpectedMovePrimaryInvalidate reports whether a movePrimary invalidate was
// expected and clears the flag as a side effect, so the dispatcher consumes it
// exactly once per invalidate after the worker barrier.
func (r *Repl) takeExpectedMovePrimaryInvalidate() bool {
	r.lock.Lock()
	expected := r.expectMovePrimaryInvalidate
	r.expectMovePrimaryInvalidate = false
	r.lock.Unlock()

	return expected
}

// acceptInvalidateToken saves an expected invalidate's token, after the
// workers drained, as where a restored migration resumes: a timestamp would
// deliver the invalidate again, and the expectation that accepted it is not
// checkpointed. Caller must hold r.lock.
func (r *Repl) acceptInvalidateToken(change *ChangeEvent) {
	if r.pending != nil || len(change.ID) == 0 {
		return
	}

	r.resumeToken = cloneRaw(change.ID)
	r.resumeTokenTS = change.ClusterTime
	r.resumeTokenInvalidate = true
}

// invalidateLogger returns the logger of a change-stream invalidate.
func (r *Repl) invalidateLogger(change *ChangeEvent) log.Logger {
	return log.New("repl:invalidate").
		With(log.OpTime(change.ClusterTime.T, change.ClusterTime.I)).
		With(eventNSAttrs(r.resolver, change.Namespace)...)
}

// selects reports whether the dispatcher handles change, and false as its
// second value once a rename into scope has failed the migration. A source
// dropDatabase of a database the migration uses is handled even when the scope
// does not select the database: a collection-level include selects none.
func (r *Repl) selects(change *ChangeEvent) (bool, bool) {
	if change.OperationType == DropDatabase {
		if r.resolver.Scope().DatabaseSelected(change.Namespace.Database) {
			return true, true
		}

		_, recorded := r.claimedAt[change.Namespace.Database]

		return recorded, true
	}

	if r.resolver.Scope().Selected(change.Namespace.Database, change.Namespace.Collection) {
		return true, true
	}

	return false, r.checkRenameIntoScope(change)
}

// dispatchDML routes a DML event to the workers under the namespace of its
// source generation, after the target database check of its first use.
// It returns false when the execution must stop.
func (r *Repl) dispatchDML(ctx context.Context, change *ChangeEvent, lastRoutedTS *bson.Timestamp) bool {
	ns, gen := r.matchDMLGeneration(r.uuidMap, change)
	if gen == generationUnknown {
		adopted, ok := r.adoptMovedDMLGeneration(ctx, change)
		if !ok {
			return false
		}

		if adopted {
			ns, gen = r.matchDMLGeneration(r.uuidMap, change)
		}
	}

	if gen == generationSkipped {
		log.New("repl").With(eventNSAttrs(r.resolver, change.Namespace)...).
			With(log.OpTime(change.ClusterTime.T, change.ClusterTime.I)).
			Trace("event of a collection gone before the clone inventory skipped")

		r.passOver(change, *lastRoutedTS)

		return true
	}

	if !r.admitDML(ctx, change, ns, gen) {
		return false
	}

	r.pool.Route(change, ns)
	*lastRoutedTS = change.ClusterTime

	return true
}

// admitDML checks that the event of generation gen may be written to ns, using
// its database and claiming its collection first. It returns false when the
// migration failed.
func (r *Repl) admitDML(ctx context.Context, change *ChangeEvent, ns catalog.Namespace, gen generation) bool {
	// A namespace the target can't hold under the mapping fails the migration
	// before the database check, which under dropDbs drops an occupied target
	// database.
	err := r.resolver.CheckTargetNamespace(ns.Database, ns.Collection, sel.MaxNamespaceBytes)
	if err != nil {
		r.setFailed(err, "Check target namespace")

		return false
	}

	if _, ok := r.claimedAt[ns.Database]; !ok {
		if !r.useDatabase(ctx, ns.Database, change.ClusterTime) {
			return false
		}
	}

	if gen == generationUnknown {
		r.setFailed(unknownGeneration(change), "Match source generation")

		return false
	}

	if r.catalog.CollisionResolution().OwnsCollections() &&
		!r.catalog.CollectionClaimed(ns.Database, ns.Collection) && !r.claimCollection(ctx, ns) {
		return false
	}

	return true
}

// useDatabase runs the target database check before the first DML event of
// source database db, whose target database the migration has not claimed for
// it. Under failDbs and dropDbs the check lists the target database, and
// dropDbs drops an occupied one; under failColls and dropColls it only claims
// the target database for db. It runs behind a worker barrier, like a DDL, when
// ChecksFirstUse is true for the resolution: failDbs, dropDbs and failColls.
// Under failColls it is true although the database admission itself is only an
// in-memory claim; the later collection claim reads the target under its own
// barrier. It returns false when the execution must stop; the event is then
// neither routed nor passed by the resume point.
func (r *Repl) useDatabase(ctx context.Context, db string, ts bson.Timestamp) bool {
	if r.catalog.CollisionResolution().ChecksFirstUse() {
		defer r.pool.ReleaseBarrier()

		err := r.pool.Barrier()
		if err != nil {
			if ctx.Err() == nil {
				r.setFailed(err, "Worker error during barrier")
			}

			return false
		}

		if ctx.Err() != nil {
			return false
		}
	}

	return r.gateDatabases(ctx, ts, "", db)
}

// claimCollection makes ns the migration's before the first write into it
// under failColls, behind a worker barrier like a DDL: the name must be
// absent, it is created with default options, claimed and saved before the
// write is routed. It returns false when the execution must stop; the event is
// then neither routed nor passed by the resume point.
func (r *Repl) claimCollection(ctx context.Context, ns catalog.Namespace) bool {
	defer r.pool.ReleaseBarrier()

	err := r.pool.Barrier()
	if err != nil {
		if ctx.Err() == nil {
			r.setFailed(err, "Worker error during barrier")
		}

		return false
	}

	if ctx.Err() != nil {
		return false
	}

	// The catalog logs the claim through the context's logger and names no
	// namespace itself; the dispatcher's names none either.
	claimCtx := log.Ctx(ctx).With(eventNSAttrs(r.resolver, ns)...).WithContext(ctx)

	err = mdb.RetryWithBackoff(ctx, func() error {
		return r.catalog.ClaimCollection(claimCtx, ns, true)
	}, isNonTransient, mdb.DefaultRetryInterval, maxWriteRetryDelay, 0)
	if err != nil {
		if ctx.Err() == nil {
			r.setFailed(err, "Claim target collection")
		}

		return false
	}

	r.uuidMap = r.catalog.UUIDMap()

	return true
}

// isShardCopy reports whether the DDL event change is another shard's copy of
// the event handled right before it. Every shard emits its own event for a DDL
// on a sharded collection, and copies that share a cluster time share their
// resume position, which orders them next to each other. The DDL went through
// the target's mongos once already. Saved as pending, a copy would sit behind
// its own position, and startAfter that skips it: the restore would wait for
// an event that never comes. The namespace is compared too, because the token
// of a dropDatabase doesn't name the database.
func (r *Repl) isShardCopy(change *ChangeEvent) bool {
	ns := change.eventNamespace()

	return mdb.SameResumePosition(change.ID, r.lastHandled) &&
		ns.Database == r.lastHandledNS.Database && ns.Collection == r.lastHandledNS.Collection
}

// applyDDL applies a DDL change behind a worker barrier: every routed DML is
// committed before the DDL runs, and the barrier is released afterwards. It
// returns false when the execution must stop. Failures are recorded with
// setFailed unless the execution was canceled; a cancellation observed after
// the drain releases the barrier without applying or advancing past the DDL.
//
// An event that sends a command to the target is bracketed by two saved
// checkpoints (ADR 0003). Before the send: the token of the event before it
// (every earlier event is applied, the barrier drained them), the pending
// event and the target state it acts on. After the send, before the barrier
// is released: the event's own token. A restore between the two replays only
// this event, which first checks whether the target already reflects it.
func (r *Repl) applyDDL(ctx context.Context, change *ChangeEvent) bool {
	defer r.pool.ReleaseBarrier()

	err := r.pool.Barrier()
	if err != nil {
		// A barrier over abandoned bulks reports an error by design (see
		// runWriter); under cancellation that is not a failure.
		return r.failUnlessCanceled(ctx, err, "Worker error during barrier")
	}

	// The barrier drained everything before the DDL; an execution canceled
	// meanwhile must neither apply it nor advance past it.
	if ctx.Err() != nil {
		return false
	}

	r.pool.ForgetDrained()

	// DDL events need full parsing (rare path). The header is already
	// parsed; this additionally deserializes the typed event body
	// (e.g. CreateEvent, RenameEvent) needed by applyDDLChange.
	err = parseChangeEvent(change.RawData, change)
	if err != nil {
		r.setFailed(err, "Parse DDL event")

		return false
	}

	gen, err := r.resolveDDLGeneration(ctx, change)
	if err != nil {
		return r.failUnlessCanceled(ctx, err, "Match source generation")
	}

	r.lock.Lock()
	replay := r.pending
	r.lock.Unlock()

	if replay != nil && !replay.matches(change) {
		r.setFailed(errors.Errorf("pending %s was not redelivered first: got %s %s at %d.%d",
			replay, change.OperationType, change.Namespace, change.ClusterTime.T, change.ClusterTime.I),
			"Replay pending DDL")

		return false
	}

	if gen == generationSkipped {
		r.loggerForEvent(change).Debug("Event already reflected by the clone or of a collection gone " +
			"before its inventory; skipped")

		return r.applyUnsavedDDL(ctx, change, false)
	}

	dbs, sends := r.ddlTargetDatabases(change)
	if !sends {
		return r.applyUnsavedDDL(ctx, change, true)
	}

	return r.applySavedDDL(ctx, change, gen, replay, dbs)
}

// resolveDDLGeneration matches change to the source generation it belongs to,
// adopting a new UUID that a movePrimary gave the collection.
func (r *Repl) resolveDDLGeneration(ctx context.Context, change *ChangeEvent) (generation, error) {
	gen := r.matchDDLGeneration(r.uuidMap, change)
	if gen != generationUnknown {
		return gen, nil
	}

	adopted, err := r.adoptMovedGeneration(ctx, change)
	if err != nil || !adopted {
		return gen, err
	}

	return r.matchDDLGeneration(r.uuidMap, change), nil
}

// applySavedDDL applies a DDL event that sends a command to the target, whose
// target databases are those of dbs, between the two saves [Repl.applyDDL]
// describes. replay is the pending event change redelivers, nil on a first
// delivery.
func (r *Repl) applySavedDDL(
	ctx context.Context,
	change *ChangeEvent,
	gen generation,
	replay *PendingDDL,
	dbs []string,
) bool {
	// A namespace the target can't hold under the mapping fails the migration
	// before any target command for it, the database check included: under
	// dropDbs that check drops an occupied target database.
	err := r.checkTargetNamespaces(change)
	if err != nil {
		r.setFailed(err, "Check target namespace")

		return false
	}

	// Check every target database first: under failDbs and dropDbs a first use
	// saves its claim, and no save may run while the event is being sent. The
	// catalog takes them together, those already in use included: two databases
	// of one event that resolve to one target database, or one whose target
	// database is claimed for another source database, fail the migration
	// before the first is checked, which under dropDbs can drop it.
	if !r.gateDatabases(ctx, change.ClusterTime, string(change.OperationType), dbs...) {
		return false
	}

	if gen == generationUnknown {
		return r.applyUnknownGeneration(ctx, change)
	}

	if replay == nil && !r.savePendingDDL(ctx, change) || ctx.Err() != nil {
		return false
	}

	err = r.sendPendingDDL(ctx, change, replay)
	if err != nil {
		return r.failUnlessCanceled(ctx, err, "Apply change")
	}

	r.syncDDLClaims(change)

	r.lock.Lock()
	r.pending = nil
	r.held = false
	r.resumeToken = cloneRaw(change.ID)
	r.resumeTokenTS = change.ClusterTime
	r.resumeTokenInvalidate = false
	r.advanceCheckpoint(change.ClusterTime)
	r.eventsApplied++
	r.lock.Unlock()

	metrics.AddEventsApplied(1)

	err = r.saveCheckpoint(ctx)
	if err != nil {
		return r.failUnlessCanceled(ctx, err, "Save applied DDL")
	}

	return true
}

// checkTargetNamespaces refuses a parsed DDL event that sends a command
// (ddlTargetDatabases) and acts on a namespace the target can't hold under the
// namespace mapping, before its databases are checked, it is saved as pending
// or sent: under dropDbs the database check drops an occupied target database,
// and the target would refuse the command only after the save. A mapped
// database can make a namespace longer on the target than on the source (see
// [sel.Resolver.CheckTargetNamespace]); such a name makes the mapping invalid,
// whether or not the migration uses the database or holds the collection.
//
// Every namespace the command writes or removes is checked:
//
//   - a shardCollection, which sends only on a sharded target, at the sharded
//     limit;
//   - a rename at its old name, and at its destination unless it leaves the
//     scope under a failing resolution, which writes nothing there. The
//     destination takes the sharded limit when the catalog holds the old
//     name as sharded on a sharded target;
//   - any other event at its namespace. A dropDatabase names no collection.
//
// Every replay of a refused event fails the same way, like a mapping
// collision.
func (r *Repl) checkTargetNamespaces(change *ChangeEvent) error {
	ns := change.Namespace

	//nolint:wrapcheck // The resolver's error names both namespaces.
	switch change.OperationType { //nolint:exhaustive // The default case acts on its namespace.
	case DropDatabase:
		return nil

	case ShardCollection:
		return r.resolver.CheckTargetNamespace(ns.Database, ns.Collection, sel.MaxShardedNamespaceBytes)

	case Rename:
		err := r.resolver.CheckTargetNamespace(ns.Database, ns.Collection, sel.MaxNamespaceBytes)
		if err != nil || r.leavesScope(change) {
			return err
		}

		limit := sel.MaxNamespaceBytes
		if sharded, held := r.catalog.CollectionSharded(ns.Database, ns.Collection); r.targetIsSharded && held && sharded {
			limit = sel.MaxShardedNamespaceBytes
		}

		to := change.Event.(RenameEvent).OperationDescription.To //nolint:forcetypeassert // Parsed as a rename.

		return r.resolver.CheckTargetNamespace(to.Database, to.Collection, limit)

	default:
		return r.resolver.CheckTargetNamespace(ns.Database, ns.Collection, sel.MaxNamespaceBytes)
	}
}

// applyUnknownGeneration handles a target-writing DDL event of a source UUID
// the migration never saw, after the clone window under a failing resolution.
// A drop the target already reflects, its name absent, is passed; anything
// else fails the migration.
func (r *Repl) applyUnknownGeneration(ctx context.Context, change *ChangeEvent) bool {
	if change.OperationType == Drop {
		var states map[string]mdb.NamespaceState

		err := mdb.RetryWithBackoff(ctx, func() error {
			var err error

			states, err = r.catalog.TargetNamespaceStates(ctx, change.Namespace.Database, change.Namespace.Collection)

			return err //nolint:wrapcheck // wrapped below
		}, isNonTransient, mdb.DefaultRetryInterval, maxWriteRetryDelay, 0)
		if err != nil {
			if ctx.Err() == nil {
				r.setFailed(errors.Wrap(err, "drop"), "Match source generation")
			}

			return false
		}

		if !states[change.Namespace.Collection].Exists {
			r.loggerForEvent(change).Debug("Drop of a collection the migration never saw, absent on the target; skipped")

			return r.applyUnsavedDDL(ctx, change, false)
		}
	}

	r.setFailed(unknownGeneration(change), "Match source generation")

	return false
}

// savePendingDDL saves change as pending, after the event before it, and
// reports whether the save was acknowledged. Nothing is sent before it is.
func (r *Repl) savePendingDDL(ctx context.Context, change *ChangeEvent) bool {
	pending, err := r.newPendingDDL(ctx, change)
	if err != nil {
		if ctx.Err() == nil {
			r.setFailed(err, "Prepare DDL")
		}

		return false
	}

	r.lock.Lock()
	prevToken, prevTokenTS, prevInvalidate := r.resumeToken, r.resumeTokenTS, r.resumeTokenInvalidate
	r.pending = pending
	// Without a predecessor the event opened the stream, which resumes at
	// the resume point: the event is again the first one delivered.
	r.resumeToken = cloneRaw(r.lastHandled)
	r.resumeTokenTS = r.lastHandledTS
	r.resumeTokenInvalidate = r.lastHandledInvalidate
	r.lock.Unlock()

	err = r.saveCheckpoint(ctx)
	if err != nil {
		// Nothing was sent: the event is not pending until a save holds it.
		// A resume in this process saves it again before sending, instead of
		// taking it for a restored one.
		r.lock.Lock()
		r.pending = nil
		r.resumeToken, r.resumeTokenTS, r.resumeTokenInvalidate = prevToken, prevTokenTS, prevInvalidate
		r.lock.Unlock()

		if ctx.Err() == nil {
			r.setFailed(err, "Save pending DDL")
		}

		return false
	}

	// A save acknowledged after the execution was canceled sends nothing either.
	return ctx.Err() == nil
}

// sendPendingDDL sends the pending event change to the target, retrying
// transient errors. Checkpoints are held from the first attempt on. On success
// the hold stays: the caller lifts it together with the pending event.
func (r *Repl) sendPendingDDL(ctx context.Context, change *ChangeEvent, replay *PendingDDL) error {
	r.lock.Lock()
	r.held = true
	r.lock.Unlock()

	// A failed attempt may have reached the target before its reply was lost:
	// every later attempt is judged as a replay of the pending event.
	attempt := replay
	replayCtx := catalog.WithReplay(ctx)

	err := mdb.RetryWithBackoff(ctx, func() error {
		attemptCtx := ctx
		if attempt != nil {
			attemptCtx = replayCtx
		}

		applyErr := r.applyDDLChange(attemptCtx, change, attempt)

		r.lock.Lock()
		attempt = r.pending
		r.lock.Unlock()

		return applyErr
	}, isNonTransient, mdb.DefaultRetryInterval, maxWriteRetryDelay, 0)
	if err != nil {
		r.lock.Lock()
		r.held = false
		r.lock.Unlock()
	}

	return err //nolint:wrapcheck // applyDDLChange names the operation.
}

// markHandled records change as the last event the dispatcher handled: every
// event before it is applied or routed. Only the dispatcher calls it.
func (r *Repl) markHandled(change *ChangeEvent) {
	if len(change.ID) == 0 {
		return
	}

	r.lastHandled = change.ID
	r.lastHandledTS = change.ClusterTime
	r.lastHandledInvalidate = change.OperationType == Invalidate
	r.lastHandledNS = change.eventNamespace()
}

// doPause requests a graceful pause: it asks the execution to cancel its
// change-stream watch and lets the workers drain. It publishes nothing else;
// the execution's cleanup is the sole writer of pauseTime and pausing, so a
// late pause can never mark a resumed execution as paused. The caller holds
// r.lock.
func (r *Repl) doPause() {
	if r.pausing {
		return
	}

	r.pausing = true
	doneCh := r.doneCh

	go func() {
		log.New("repl").Debug("Change Replication is pausing")

		// The execution's watch-cancel goroutine receives this. If the
		// execution has already exited (canceled or failed), nobody will: do
		// not block.
		select {
		case r.pauseCh <- struct{}{}:
		case <-doneCh:
		}
	}()
}

// advanceCheckpoint advances resumePoint (the inclusive resume point
// driven by handled events and worker bounds) and forwards lastReplicatedTime via
// advanceLastReplicatedTime so migration lag reporting stays current. A saved
// resume token is retired once the resume point strictly passes it: every
// event at or before the token's cluster time is then handled, the events
// sharing it included. A pending DDL event keeps its token until it is saved
// as applied.
// Caller must hold r.lock.
func (r *Repl) advanceCheckpoint(ts bson.Timestamp) {
	if ts.After(r.resumePoint) {
		r.resumePoint = ts
	}

	if r.resumeToken != nil && r.pending == nil && r.resumePoint.After(r.resumeTokenTS) {
		r.resumeToken = nil
		r.resumeTokenTS = bson.Timestamp{}
		r.resumeTokenInvalidate = false
	}

	r.advanceLastReplicatedTime(ts)
}

// advanceLastReplicatedTime updates only the last replicated time, from handled
// events, worker progress or an idle-stream tick.
// Caller must hold r.lock.
func (r *Repl) advanceLastReplicatedTime(ts bson.Timestamp) {
	if ts.After(r.lastReplicatedTime) {
		r.lastReplicatedTime = ts
	}
}

func (r *Repl) setFailed(err error, msg string) {
	r.lock.Lock()
	defer r.lock.Unlock()

	if r.err == nil {
		r.err = err
	}

	log.New("repl").Error(err, msg)

	r.doPause()
}

// queueChange sends change to the dispatcher and reports false when ctx ended
// first. The dispatcher is the only consumer and it returns on failure without
// draining the queue. A plain send parks here forever with a full queue and
// leaks this goroutine and the cursor behind it.
func queueChange(ctx context.Context, changeCh chan<- *ChangeEvent, change *ChangeEvent) bool {
	select {
	case changeCh <- change:
		return true
	case <-ctx.Done():
		return false
	}
}

// poolIdle returns true when no events are pending in the worker pool.
// A zero lastRoutedTS means no events have been routed since the last
// barrier (which flushes everything), so the pool is trivially idle.
// Otherwise it delegates to workerPool.Idle, which compares the number of
// events routed to each worker with the number it has committed. Timestamps
// are not used: distinct events can share a clusterTime.
func (r *Repl) poolIdle(lastRoutedTS bson.Timestamp) bool {
	if lastRoutedTS.IsZero() {
		return true
	}

	return r.pool.Idle()
}

// eventNSAttrs returns the namespace log attributes of a change event: ns,
// the event's source namespace, and targetNs when the event's database has
// another name on the target.
func eventNSAttrs(resolver sel.Resolver, ns catalog.Namespace) []log.AttrFn {
	attrs := []log.AttrFn{log.NS(ns.Database, ns.Collection)}

	if target := resolver.Target(ns.Database); target != ns.Database {
		attrs = append(attrs, log.TargetNS(target, ns.Collection))
	}

	return attrs
}

// passOver advances the resume point past an event that changes nothing on the
// target, unless a routed event is still pending: the pool's progress moves the
// resume point then.
func (r *Repl) passOver(change *ChangeEvent, lastRoutedTS bson.Timestamp) {
	if !r.poolIdle(lastRoutedTS) {
		return
	}

	r.lock.Lock()
	r.advanceCheckpoint(change.ClusterTime)
	r.eventsApplied++
	r.lock.Unlock()

	metrics.AddEventsApplied(1)
}

// loggerForEvent returns the logger of a change event's replay.
func (r *Repl) loggerForEvent(change *ChangeEvent) log.Logger {
	return log.New("repl").With(
		log.OpTime(change.ClusterTime.T, change.ClusterTime.I),
		log.Op(string(change.OperationType)),
	).With(eventNSAttrs(r.resolver, change.Namespace)...)
}

// sourceIsPre8AndMongos returns true when the source is a mongos (sharded) and
// runs MongoDB 6.x or 7.x (pre-8). Used to gate invalidate-stream handling for
// movePrimary on older sharded topologies.
func (r *Repl) sourceIsPre8AndMongos() bool {
	return r.sourceIsSharded && r.sourceVer.Major() < 8
}

// gateDatabases runs the catalog's check before the first use of source
// databases dbs, every database one event uses: the catalog classifies them
// together for a mapping collision before it checks any, and checks only the
// ones it has not claimed. The caller holds the barrier where one is needed.
// A failure fails the migration: a mapping collision with the catalog's text,
// any other one wrapped with op, the DDL event's type, when set. Under a
// canceled context no failure is reported, a mapping collision included.
func (r *Repl) gateDatabases(ctx context.Context, ts bson.Timestamp, op string, dbs ...string) bool {
	// A check that failed on a transient target error, such as a primary
	// stepping down, is retried like a DDL; a collision is final.
	err := mdb.RetryWithBackoff(ctx, func() error {
		return r.catalog.UseDatabases(ctx, dbs...)
	}, isNonTransient, mdb.DefaultRetryInterval, maxWriteRetryDelay, 0)

	// A failed check keeps the databases claimed before the failing one.
	for _, db := range dbs {
		r.syncClaimedDatabase(db, ts)
	}

	if err != nil {
		// A mapping collision, told by its type, is of all dbs: never wrapped.
		var mapping catalog.MappingCollisionError
		if op != "" && !errors.As(err, &mapping) {
			err = errors.Wrap(err, op)
		}

		if ctx.Err() == nil {
			r.setFailed(err, "Check target database")
		}

		return false
	}

	return true
}

// isNonTransient reports whether a retry loop must give up on err. A
// collision is final by its type, whatever the databases its text names.
func isNonTransient(err error) bool {
	return catalog.IsCollisionError(err) || !mdb.IsTransient(err)
}

// failUnlessCanceled fails the migration with err, unless ctx was canceled: an
// error met while the execution is being stopped is not a failure. It returns
// false, the outcome of a DDL event that must stop the execution.
func (r *Repl) failUnlessCanceled(ctx context.Context, err error, msg string) bool {
	if ctx.Err() == nil {
		r.setFailed(err, msg)
	}

	return false
}

// applyUnsavedDDL applies a DDL event that sends nothing to the target, or
// only passes it when apply is false: its replay changes nothing, so it is not
// saved separately before and after the event. Periodic checkpoints can still
// capture its progress.
func (r *Repl) applyUnsavedDDL(ctx context.Context, change *ChangeEvent, apply bool) bool {
	if apply {
		err := mdb.RetryWithBackoff(ctx, func() error {
			return r.applyDDLChange(ctx, change, nil)
		}, isNonTransient, mdb.DefaultRetryInterval, maxWriteRetryDelay, 0)
		if err != nil {
			if ctx.Err() == nil {
				r.setFailed(err, "Apply change")
			}

			return false
		}

		r.syncDDLClaims(change)
	}

	r.lock.Lock()
	r.pending = nil // a replayed event that now sends nothing
	r.advanceCheckpoint(change.ClusterTime)
	r.eventsApplied++
	r.lock.Unlock()

	metrics.AddEventsApplied(1)

	return true
}

// syncDDLClaims reconciles the dispatcher's claim stamps of the databases
// change touched.
func (r *Repl) syncDDLClaims(change *ChangeEvent) {
	r.syncClaimedDatabase(change.Namespace.Database, change.ClusterTime)
	if change.OperationType == Rename {
		event := change.Event.(RenameEvent) //nolint:forcetypeassert // DDL parsing supplied the rename body.
		r.syncClaimedDatabase(event.OperationDescription.To.Database, change.ClusterTime)
	}
}

// applyDDLChange applies a schema change to the target MongoDB.
//
// replay is the pending event change redelivers after a restore, nil on a
// first delivery; a replayed rename is judged against the target first.
func (r *Repl) applyDDLChange(ctx context.Context, change *ChangeEvent, replay *PendingDDL) error {
	lg := r.loggerForEvent(change)
	ctx = lg.WithContext(ctx)

	if change.OperationType == Rename {
		done, err := r.applyRename(ctx, change, replay)
		if done {
			return err
		}

		return filterDDLError(lg, change.OperationType, err)
	}

	return filterDDLError(lg, change.OperationType, r.sendDDLChange(ctx, change))
}

// filterDDLError wraps the error of a DDL event with its operation, and drops
// one that only says the target has moved on.
func filterDDLError(lg log.Logger, op OperationType, err error) error {
	if err == nil {
		return nil
	}

	if catalog.IsTargetDatabaseError(err) {
		return errors.Wrap(err, string(op))
	}

	// During catch-up after the clone, DDL events may target
	// collections whose state has since changed on the target (dropped,
	// recreated as non-capped, etc.). These errors are treated as benign;
	// the filter also applies after the clone window.
	// IsInvalidOptions covers collMod on collections that no longer match
	// the expected type (e.g. collMod capped on a non-capped collection). A
	// shardCollection refused with it, for a missing index, would leave the
	// collection unsharded.
	// IsDatabaseDropPending covers concurrent database drops during
	// change-stream catchup.
	if mdb.IsNamespaceNotFound(err) ||
		mdb.IsIndexNotFound(err) ||
		(mdb.IsInvalidOptions(err) && op != ShardCollection) ||
		mdb.IsDatabaseDropPending(err) {
		lg.Warn(err.Error())

		return nil
	}

	return errors.Wrap(err, string(op))
}

// sendDDLChange applies a schema change other than a rename. The caller
// classifies its error.
func (r *Repl) sendDDLChange(ctx context.Context, change *ChangeEvent) error {
	ns := change.Namespace

	//nolint:wrapcheck // Classified and wrapped by applyDDLChange.
	switch change.OperationType { //nolint:exhaustive // The default case logs the types it does not apply.
	case Create:
		return r.applyCreate(ctx, change)

	case Drop:
		return r.applyDrop(ctx, change)

	case DropDatabase:
		return r.applyDropDatabase(ctx, change)

	case CreateIndexes:
		event := change.Event.(CreateIndexesEvent) //nolint:forcetypeassert // DDL parsing supplied the createIndexes body.

		return r.catalog.CreateIndexes(ctx, ns.Database, ns.Collection, event.OperationDescription.Indexes)

	case DropIndexes:
		return r.applyDropIndexes(ctx, change)

	case Modify:
		event := change.Event.(ModifyEvent) //nolint:forcetypeassert // DDL parsing supplied the modify body.

		return r.doModify(ctx, ns, &event)

	case ShardCollection:
		return r.applyShardCollection(ctx, change)

	default: // reshardCollection and refineCollectionShardKey among them
		log.Ctx(ctx).Warn("Unsupported type: " + string(change.OperationType))

		return nil
	}
}

func (r *Repl) applyCreate(ctx context.Context, change *ChangeEvent) error {
	lg := log.Ctx(ctx)
	db, coll := change.Namespace.Database, change.Namespace.Collection

	event := change.Event.(CreateEvent) //nolint:forcetypeassert // DDL parsing supplied the create body.
	if event.IsTimeseries() {
		lg.Warn("Timeseries is not supported. skipping")

		return nil
	}

	if r.isMovePrimaryCreate(change) {
		r.absorbMovePrimaryCreate(ctx, change)

		return nil
	}

	// failColls never drops before a create: a name it did not create
	// must be absent, and one it did that the target still holds is the
	// create already reflected.
	if !r.catalog.CollisionResolution().OwnsCollections() {
		err := r.catalog.DropCollection(ctx, db, coll)
		if err != nil {
			return errors.Wrap(err, "drop before create")
		}
	}

	err := r.catalog.CreateCollection(ctx, db, coll, &event.OperationDescription)
	if err != nil {
		return errors.Wrap(err, "create")
	}

	r.catalog.SetCollectionUUID(ctx, db, coll, change.CollectionUUID)
	lg.Infof("Collection %q has been created", change.Namespace)

	return nil
}

// absorbMovePrimaryCreate makes a create event that isMovePrimaryCreate
// recognized idempotent: the catalog takes its UUID and nothing is sent. On top
// of that pre-8 mongos fires an invalidate right after movePrimary, so the
// expectation is armed here.
func (r *Repl) absorbMovePrimaryCreate(ctx context.Context, change *ChangeEvent) {
	lg := log.Ctx(ctx)
	db, coll := change.Namespace.Database, change.Namespace.Collection

	if r.sourceIsPre8AndMongos() {
		r.armExpectedMovePrimaryInvalidate()
	}

	known, _ := r.catalog.CollectionUUID(db, coll)
	if uuidEqual(known, change.CollectionUUID) {
		lg.Debug("create event replay detected, namespace already at this UUID; noop")

		return
	}

	lg.Info("phantom create from movePrimary, updating UUID; preserving Sharded/ShardKey/Indexes")
	r.catalog.SetCollectionUUID(ctx, db, coll, change.CollectionUUID)
}

// armExpectedMovePrimaryInvalidate signals that a movePrimary is in flight, so
// the next change-stream invalidate from a mongos source is expected and should
// be recovered rather than treated as fatal. The dispatcher calls this during DDL
// apply; the dispatcher consumes it via takeExpectedMovePrimaryInvalidate.
func (r *Repl) armExpectedMovePrimaryInvalidate() {
	r.lock.Lock()
	r.expectMovePrimaryInvalidate = true
	r.lock.Unlock()
}

func (r *Repl) applyDrop(ctx context.Context, change *ChangeEvent) error {
	lg := log.Ctx(ctx)

	if r.isMovePrimaryDrop(change) {
		lg.Infof("stale phantom drop suppressed (event UUID does not match catalog)")

		return nil
	}

	err := r.catalog.DropCollection(ctx, change.Namespace.Database, change.Namespace.Collection)
	if err != nil {
		return err //nolint:wrapcheck // Classified and wrapped by applyDDLChange.
	}

	lg.Infof("Collection %q has been dropped", change.Namespace)

	return nil
}

// applyDropDatabase replays a source dropDatabase. It reaches here when the
// namespace filter selects it or the migration claims a target database for the
// dropped source database.
//
// The catalog decides its effect from the event facts and its claims: it
// does nothing when the resolved target database is claimed for a different
// source database.
func (r *Repl) applyDropDatabase(ctx context.Context, change *ChangeEvent) error {
	db := change.Namespace.Database
	// An event older than the current claim must not drop newer target data.
	usedAt := r.claimedAt[db]
	stale := usedAt.After(change.ClusterTime)
	selected := r.resolver.Scope().DatabaseSelected(db)
	afterClone := change.ClusterTime.After(r.cloneFinishTS)

	//nolint:wrapcheck // wrapped by applyDDLChange
	return r.catalog.ApplySourceDropDatabase(ctx, db, selected, afterClone, stale)
}

func (r *Repl) applyDropIndexes(ctx context.Context, change *ChangeEvent) error {
	event := change.Event.(DropIndexesEvent) //nolint:forcetypeassert // DDL parsing supplied the dropIndexes body.

	for _, index := range event.OperationDescription.Indexes {
		err := r.catalog.DropIndex(ctx, change.Namespace.Database, change.Namespace.Collection, index.Name)
		if err != nil {
			return err //nolint:wrapcheck // Classified and wrapped by applyDDLChange.
		}
	}

	return nil
}

func (r *Repl) doModify(ctx context.Context, ns catalog.Namespace, event *ModifyEvent) error {
	opts := event.OperationDescription

	if len(opts.Unknown) != 0 {
		log.Ctx(ctx).Warn("Unknown modify options")
	}

	err := r.modifyCollectionOptions(ctx, ns, opts)
	if err != nil {
		return err
	}

	switch {
	case opts.Index != nil:
		err = r.catalog.ModifyIndex(ctx, ns.Database, ns.Collection, opts.Index)

		return errors.Wrapf(err, "Modify index: %s", opts.Index.Name)

	case opts.CappedSize != nil || opts.CappedMax != nil:
		return r.modifyCapped(ctx, ns, opts)

	case strings.HasPrefix(opts.ViewOn, catalog.TimeseriesPrefix):
		log.Ctx(ctx).Warn("Timeseries is not supported. skipping")

	case opts.ViewOn != "":
		err = r.catalog.ModifyView(ctx, ns.Database, ns.Collection, opts.ViewOn, opts.Pipeline)

		return errors.Wrap(err, "Modify view")

	case opts.ExpireAfterSeconds != nil:
		log.Ctx(ctx).Warn("Collection TTL modification is not supported")

	case opts.ChangeStreamPreAndPostImages != nil:
		log.Ctx(ctx).Warn("changeStreamPreAndPostImages is not supported")
	}

	return nil
}

// modifyCollectionOptions applies the options of a modify event that can come
// with any other.
func (r *Repl) modifyCollectionOptions(ctx context.Context, ns catalog.Namespace, opts modifyOpDesc) error {
	if opts.ChangeStreamPreAndPostImages != nil {
		err := r.catalog.ModifyChangeStreamPreAndPostImages(ctx,
			ns.Database, ns.Collection, opts.ChangeStreamPreAndPostImages.Enabled)
		if err != nil {
			return errors.Wrap(err, "Modify changeStreamPreAndPostImages")
		}
	}

	if opts.Validator != nil || opts.ValidationLevel != nil || opts.ValidationAction != nil {
		err := r.catalog.ModifyValidation(ctx,
			ns.Database, ns.Collection, opts.Validator, opts.ValidationLevel, opts.ValidationAction)
		if err != nil {
			return errors.Wrap(err, "Modify validation")
		}
	}

	return nil
}

func (r *Repl) modifyCapped(ctx context.Context, ns catalog.Namespace, opts modifyOpDesc) error {
	cappedSize := opts.CappedSize
	if cappedSize != nil && r.sourceVer.Major() == 6 {
		// MongoDB 6.x rounds capped sizes up to a 256-byte boundary
		// internally. Replicate this alignment when applying collMod events
		// from a 6.x source so source and target store identical values.
		aligned := alignCappedSize(*cappedSize)
		cappedSize = &aligned
	}

	err := r.catalog.ModifyCappedCollection(ctx, ns.Database, ns.Collection, cappedSize, opts.CappedMax)

	return errors.Wrap(err, "Resize capped collection")
}

// alignCappedSize rounds size up to a 256-byte boundary.
// MongoDB 6.x internally applies this rounding to capped collections;
// later versions do not. Use when replicating collMod cappedSize events
// from a 6.x source so the target stores an identical value.
func alignCappedSize(size int64) int64 {
	const alignment int64 = 256
	const alignmentOffset = alignment - 1

	return (size + alignmentOffset) / alignment * alignment
}

func (r *Repl) applyShardCollection(ctx context.Context, change *ChangeEvent) error {
	lg := log.Ctx(ctx)

	if !r.targetIsSharded {
		lg.Infof("Skipping shard collection for %q: target is not a sharded cluster", change.Namespace)

		return nil
	}

	event := change.Event.(ShardCollectionEvent) //nolint:forcetypeassert // DDL parsing supplied the shardCollection body.

	// The shard key can need an index that failed to create. The retry comes
	// first, not after a refusal: a replay finds the collection sharded, with
	// the index still failed in the restored catalog.
	err := r.catalog.RetryShardKeyIndexes(ctx,
		change.Namespace.Database,
		change.Namespace.Collection,
		event.OperationDescription.ShardKey)
	if err != nil {
		return err //nolint:wrapcheck // Classified and wrapped by applyDDLChange.
	}

	err = r.catalog.ShardCollection(ctx,
		change.Namespace.Database,
		change.Namespace.Collection,
		event.OperationDescription.ShardKey,
		event.OperationDescription.Unique)
	if err != nil {
		return err //nolint:wrapcheck // Classified and wrapped by applyDDLChange.
	}

	lg.Infof("Collection %q has been sharded", change.Namespace)

	return nil
}

// isMovePrimaryCreate reports whether a create event is of a collection the
// catalog already holds under a UUID. SERVER-120349: create and drop events
// from a movePrimary 'leak' into the change stream.
func (r *Repl) isMovePrimaryCreate(change *ChangeEvent) bool {
	known, exists := r.catalog.CollectionUUID(change.Namespace.Database, change.Namespace.Collection)

	return exists && known != nil && change.CollectionUUID != nil
}

// uuidEqual reports whether two BSON UUID binaries refer to the same UUID.
// Returns false if either pointer is nil.
func uuidEqual(a, b *bson.Binary) bool {
	if a == nil || b == nil {
		return false
	}

	return bytes.Equal(a.Data, b.Data)
}

// isMovePrimaryDrop reports whether a drop event is of an older generation than
// the one the catalog holds. SERVER-120349: a movePrimary 'leaks' the drop of
// the moved collection, which carries the old UUID, while the catalog has the
// new one from the create event leaked before it.
func (r *Repl) isMovePrimaryDrop(change *ChangeEvent) bool {
	known, _ := r.catalog.CollectionUUID(change.Namespace.Database, change.Namespace.Collection)

	return change.CollectionUUID != nil && known != nil && !uuidEqual(known, change.CollectionUUID)
}
