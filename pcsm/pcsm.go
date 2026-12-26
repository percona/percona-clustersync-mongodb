/*
Package pcsm coordinates initial sync, change replication and finalization
of a migration between MongoDB clusters.
*/
package pcsm

import (
	"context"
	"math"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/percona/percona-clustersync-mongodb/config"
	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/log"
	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/metrics"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/pcsm/clone"
	"github.com/percona/percona-clustersync-mongodb/pcsm/repl"
)

// State represents the state of the PCSM.
type State string

const (
	// StateFailed indicates that the pcsm has failed.
	StateFailed = "failed"
	// StateIdle indicates that the pcsm is idle.
	StateIdle = "idle"
	// StateRunning indicates that the pcsm is running.
	StateRunning = "running"
	// StatePausing indicates that a pause was accepted and work is draining.
	StatePausing = "pausing"
	// StatePaused indicates that the pcsm is paused.
	StatePaused = "paused"
	// StateFinalizing indicates that the pcsm is finalizing.
	StateFinalizing = "finalizing"
	// StateFinalized indicates that the pcsm has been finalized.
	StateFinalized = "finalized"
)

type OnStateChangedFunc func(newState State)

// Cloner defines the interface for the clone component.
type Cloner interface {
	Start(ctx context.Context) error
	Done() <-chan struct{}
	Status() clone.Status
	Checkpoint() *clone.Checkpoint
	Recover(cp *clone.Checkpoint) error
	ResetError()
}

// Replicator defines the interface for the change replication component.
type Replicator interface {
	Start(ctx context.Context, startAt, cloneFinishTS bson.Timestamp) error
	Pause(ctx context.Context) error
	Resume(ctx context.Context, cloneFinishTS bson.Timestamp) error
	Done() <-chan struct{}
	Status() repl.Status
	Checkpoint() *repl.Checkpoint
	Recover(ctx context.Context, cp *repl.Checkpoint) error
	ResetError()
	// CheckpointHeld reports a DDL event being sent, during which no checkpoint
	// of the migration may be captured.
	CheckpointHeld() bool
}

// Status represents the status of the PCSM.
type Status struct {
	// State is the current state of the PCSM.
	State State
	// Error is the error message if the operation failed.
	Error error

	// TotalLagTimeSeconds is the migration lag in logical seconds, measured
	// from the last replicated time or, before it exists, the clone's start.
	TotalLagTimeSeconds int64
	// InitialSyncLagTimeSeconds is the migration lag during the initial sync.
	InitialSyncLagTimeSeconds int64
	// InitialSyncCompleted indicates if the initial sync is completed.
	InitialSyncCompleted bool
	// PauseOnInitialSync indicates whether the migration pauses once the initial
	// sync completes.
	PauseOnInitialSync bool
	// NSCollisionResolution is the migration's namespace collision resolution.
	NSCollisionResolution catalog.CollisionResolution
	// NamespaceMapping is the migration's namespace mapping, source database to
	// target database. It is a copy, nil when the migration has no mapping.
	NamespaceMapping map[string]string

	// Repl is the status of change replication.
	Repl repl.Status
	// Clone is the status of the clone.
	Clone clone.Status
	// FinalizeStatus is the status of the finalize stage.
	// It is non-nil once /finalize has been triggered (states: finalizing, finalized,
	// or failed after a finalize attempt).
	FinalizeStatus *FinalizeStatus
}

// FinalizeStatus describes the progress of a finalization attempt.
//
// While finalize is in flight (state == finalizing) Completed is false and
// CompletedAt is zero. When finalize completes successfully (state == finalized)
// Completed is true, CompletedAt is set, and UnsuccessfulIndexes is populated
// from the catalog. Restoring a finalized checkpoint retains only Completed.
type FinalizeStatus struct {
	// Completed indicates whether the finalize stage has finished successfully.
	Completed bool
	// StartedAt is when the finalize stage was triggered.
	StartedAt time.Time
	// CompletedAt is when the finalize stage finished. Zero unless Completed.
	CompletedAt time.Time
	// UnsuccessfulIndexes lists indexes that did not complete cleanly. Empty
	// until the finalize stage completes.
	UnsuccessfulIndexes []catalog.UnsuccessfulIndex
}

// catalogFinalizer is the part of the catalog that startFinalize drives.
// Tests substitute it to hold a finalizer open; production leaves
// PCSM.finalizer nil and finalizes through the catalog itself.
type catalogFinalizer interface {
	Finalize(ctx context.Context) ([]catalog.UnsuccessfulIndex, error)
}

// ErrNotActive indicates that the execution's parent context has been canceled.
// A request admitted under an ended tenure must not launch work.
var ErrNotActive = errors.New("instance is no longer active for this request's tenure")

type tenureKey struct{}

// WithTenure attaches the ACTIVE tenure's context to the request. New work
// derives from the tenure context, while ctx still bounds the call and its
// waits. Canceling the tenure context stops its work and prevents new launches.
func WithTenure(ctx, epoch context.Context) context.Context {
	return context.WithValue(ctx, tenureKey{}, epoch)
}

// execHandle is one launched execution: its cancel and its completion.
type execHandle struct {
	cancel context.CancelFunc
	done   chan struct{}
}

// PCSM manages a migration's pipeline within one ACTIVE tenure.
type PCSM struct {
	lifecycleCtx context.Context //nolint:containedctx // Lifecycle context for background operations

	source *mongo.Client // Source MongoDB client
	target *mongo.Client // Target MongoDB client

	sourceVer       mdb.ServerVersion
	sourceIsSharded bool
	targetIsSharded bool

	settings migrationSettings

	onStateChanged OnStateChangedFunc // onStateChanged is invoked on each state change
	saveTransition TransitionSaver
	saveCurrent    CheckpointSaver
	startPending   bool

	pauseOnInitialSync bool

	state State // Current state of the PCSM

	catalog   *catalog.Catalog
	clone     Cloner
	repl      Replicator
	finalizer catalogFinalizer // Test seam for startFinalize; nil means catalog

	// finalizeStatus tracks finalize-stage state. Nil until /finalize is triggered.
	finalizeStatus *FinalizeStatus
	// finalizeActive is true only while this process owns a finalizer goroutine.
	finalizeActive bool

	err error

	// runDone covers run and its monitors, not just the change replication workers.
	// Component replacement and reuse must wait for the whole execution to end.
	// Retain the closed channel as the identity of the latest execution.
	runDone chan struct{}
	lock    sync.Mutex

	// execMu guards the execution handles. It is never held across I/O or a
	// join: Stop reads the handles, releases it, then cancels and joins.
	// Lock order is lock -> execMu, never the reverse.
	execMu       sync.Mutex
	runExec      *execHandle
	finalizeExec *execHandle
}

// New creates a new PCSM.
func New(
	lifecycleCtx context.Context,
	source, target *mongo.Client,
	sourceVer mdb.ServerVersion,
	sourceIsSharded bool,
	targetIsSharded bool,
) *PCSM {
	return &PCSM{
		lifecycleCtx:    lifecycleCtx,
		source:          source,
		target:          target,
		sourceVer:       sourceVer,
		sourceIsSharded: sourceIsSharded,
		targetIsSharded: targetIsSharded,
		state:           StateIdle,
		onStateChanged:  func(State) {},
	}
}

type checkpoint struct {
	TargetWriteConcern string   `bson:"targetWriteConcern,omitempty"`
	NSInclude          []string `bson:"nsInclude,omitempty"`
	NSExclude          []string `bson:"nsExclude,omitempty"`
	// NSMapping is the migration's namespace mapping, a document of source database
	// to target database, absent when the migration has none. Only
	// migrationSettings.checkpoint writes it. It is kept raw so that
	// checkpoint.settings can tell an absent field from one that is not a
	// document of strings.
	NSMapping bson.RawValue `bson:"nsMapping,omitempty"`
	// NSCollisionResolution is stored by every migration, the default included.
	NSCollisionResolution catalog.CollisionResolution `bson:"nsCollisionResolution"`
	// Options is absent in a checkpoint written before it was persisted.
	Options *migrationOptions `bson:"options,omitempty"`

	Catalog *catalog.Checkpoint `bson:"catalog,omitempty"`
	Clone   *clone.Checkpoint   `bson:"clone,omitempty"`
	Repl    *repl.Checkpoint    `bson:"repl,omitempty"`

	State State `bson:"state"`
	// Error preserves the failure message for status and diagnostics. Recovery
	// follows State and the component checkpoints, not the text of this error.
	Error string `bson:"error,omitempty"`
}

// Checkpoint serializes the pipeline state for the checkpoint writer.
// It returns nil while idle or while a DDL event is being sent.
func (p *PCSM) Checkpoint(_ context.Context) ([]byte, error) {
	p.lock.Lock()
	defer p.lock.Unlock()

	return p.checkpointLocked(p.state)
}

func (p *PCSM) Recover(ctx context.Context, data []byte) error {
	err := p.lockAfterRun(ctx, true)
	if err != nil {
		return err
	}
	defer p.lock.Unlock()

	if p.hasLiveWork() {
		return errors.Errorf("cannot recover: invalid PCSM state %s", p.state)
	}

	parent, err := p.executionParent(ctx)
	if err != nil {
		return err
	}

	var cp checkpoint

	err = unmarshalCheckpoint(data, &cp)
	if err != nil {
		return err
	}

	if cp.State == StateIdle {
		return nil
	}

	restored, err := p.restoreComponents(ctx, &cp)
	if err != nil {
		return err
	}

	return p.adopt(parent, &cp, restored)
}

// hasLiveWork reports whether the pipeline has work a recovery would replace
// while it runs. A finalizing pipeline whose finalizer was interrupted holds no
// live work and can be replaced like any other settled state. The caller holds
// p.lock.
func (p *PCSM) hasLiveWork() bool {
	return p.startPending || p.state == StateRunning || p.state == StatePausing ||
		(p.state == StateFinalizing && p.finalizeActive) ||
		(p.state == StatePaused && p.repl != nil && p.repl.Status().Pausing)
}

// restoredComponents is what [PCSM.Recover] builds from a checkpoint before it
// replaces the pipeline.
type restoredComponents struct {
	settings migrationSettings
	catalog  *catalog.Catalog
	clone    *clone.Clone
	repl     *repl.Repl
}

func (p *PCSM) restoreComponents(ctx context.Context, cp *checkpoint) (*restoredComponents, error) {
	settings, err := cp.settings()
	if err != nil {
		return nil, err
	}

	cat, cln, rpl := p.newComponents(&settings)

	if cp.Catalog != nil {
		err = cat.Recover(cp.Catalog)
		if err != nil {
			return nil, errors.Wrap(err, "recover catalog")
		}
	}

	if cp.Clone != nil {
		err = cln.Recover(cp.Clone)
		if err != nil {
			return nil, errors.Wrap(err, "recover clone")
		}
	}

	if cp.Repl != nil {
		err = rpl.Recover(ctx, cp.Repl)
		if err != nil {
			return nil, errors.Wrap(err, "recover repl")
		}
	}

	return &restoredComponents{settings: settings, catalog: cat, clone: cln, repl: rpl}, nil
}

// adopt replaces the pipeline with the restored one and continues a migration
// the checkpoint shows running. parent is the tenure's context. The caller holds
// p.lock.
func (p *PCSM) adopt(parent context.Context, cp *checkpoint, restored *restoredComponents) error {
	// The clone is not resumable. A checkpoint that shows it started but not
	// finished can't be continued: the copy may even have finished without
	// its completion being saved.
	cloneStatus := restored.clone.Status()
	interruptedClone := cp.State == StateRunning && cloneStatus.IsRunning()

	execCtx := parent
	var execution *execHandle
	if cp.State == StateRunning && !interruptedClone {
		var err error

		execCtx, execution, err = p.admitExecution(parent, &p.runExec)
		if err != nil {
			return err
		}
	}

	p.settings = restored.settings
	p.catalog = restored.catalog
	p.clone = restored.clone
	p.repl = restored.repl
	p.restoreState(cp)

	switch {
	case interruptedClone:
		p.failInterruptedClone()
	case execution != nil:
		// run(), not doResume: it handles both a checkpoint persisted at /start
		// time (repl not yet started) and one persisted after. doResume would
		// reject the not-yet-started case.
		p.startRun(execCtx, execution)
		go p.onStateChanged(StateRunning)
	}

	return nil
}

// restoreState sets the lifecycle state the checkpoint holds. The caller holds
// p.lock.
func (p *PCSM) restoreState(cp *checkpoint) {
	p.pauseOnInitialSync = cp.Options != nil && cp.Options.PauseOnInitialSync
	p.state = cp.State

	p.err = nil
	if cp.Error != "" {
		p.err = errors.New(cp.Error)
	}

	// Restore a minimal finalization status when the checkpoint represents a
	// completed finalize, so operators that restart the server between finalize
	// and reading /status still see at least Completed=true. StartedAt,
	// CompletedAt and UnsuccessfulIndexes are not persisted across restarts:
	// the per-index reasons are observed at finalize time and are not recorded
	// in the catalog.
	p.finalizeStatus = nil
	if cp.State == StateFinalized {
		p.finalizeStatus = &FinalizeStatus{Completed: true}
	}
}

// failInterruptedClone fails a restored migration whose clone was interrupted,
// with a clear reason. Recovery is a fresh /start, which clones again. The
// caller holds p.lock.
func (p *PCSM) failInterruptedClone() {
	p.state = StateFailed
	p.err = errors.New(
		"clone interrupted before its completion was checkpointed and is not resumable; " +
			"start a new migration to clone again; under failDbs or failColls, " +
			"what this clone copied counts as occupied",
	)

	log.New("pcsm").Error(p.err, "Migration has failed")

	go p.onStateChanged(StateFailed)
}

// SetOnStateChanged set the f function to be called on each state change.
func (p *PCSM) SetOnStateChanged(f OnStateChangedFunc) {
	if f == nil {
		f = func(State) {}
	}

	p.lock.Lock()
	p.onStateChanged = f
	p.lock.Unlock()
}

// Status returns the current status of the PCSM.
func (p *PCSM) Status(ctx context.Context) *Status {
	p.lock.Lock()
	defer p.lock.Unlock()

	if p.state == StateIdle {
		return &Status{State: StateIdle}
	}

	s := &Status{
		State:                 p.state,
		Clone:                 p.clone.Status(),
		Repl:                  p.repl.Status(),
		FinalizeStatus:        copyFinalizeStatus(p.finalizeStatus),
		PauseOnInitialSync:    p.pauseOnInitialSync,
		NSCollisionResolution: p.settings.nsCollisionResolution,
		NamespaceMapping:      p.settings.resolver.Mapping(),
	}

	s.Error = statusError(p.err, s)
	if s.Error != nil {
		// A component can fail before its execution finishes draining.
		// Report the failure without relinquishing that execution's ownership.
		s.State = StateFailed
	}

	if s.Repl.IsStarted() {
		s.InitialSyncCompleted = s.Repl.LastReplicatedTime.After(s.Clone.FinishTS)
	}

	if s.State == StateFailed {
		return s
	}

	sourceTime, err := mdb.ClusterTime(ctx, p.source)
	if err != nil {
		// Do not block status if source cluster is lost
		log.New("pcsm").Error(err, "Status: get source cluster time")
	} else {
		s.TotalLagTimeSeconds = totalLag(sourceTime, s)
	}

	if !s.InitialSyncCompleted {
		s.InitialSyncLagTimeSeconds = s.TotalLagTimeSeconds
	}

	return s
}

// copyFinalizeStatus returns a copy of fs with a fresh UnsuccessfulIndexes
// slice so callers can append or reorder without mutating the source. The
// bson.Raw Keys field inside each entry still aliases the source entry's
// bytes; do not mutate Keys in place.
func copyFinalizeStatus(fs *FinalizeStatus) *FinalizeStatus {
	if fs == nil {
		return nil
	}

	out := *fs

	if len(fs.UnsuccessfulIndexes) > 0 {
		out.UnsuccessfulIndexes = make([]catalog.UnsuccessfulIndex, len(fs.UnsuccessfulIndexes))
		copy(out.UnsuccessfulIndexes, fs.UnsuccessfulIndexes)
	}

	return &out
}

// statusError returns the pipeline's error, or that of the first failed
// component.
func statusError(pipelineErr error, s *Status) error {
	switch {
	case pipelineErr != nil:
		return pipelineErr
	case s.Repl.Err != nil:
		return errors.Wrap(s.Repl.Err, "change replication")
	case s.Clone.Err != nil:
		return errors.Wrap(s.Clone.Err, "clone")
	default:
		return nil
	}
}

// totalLag returns how many seconds the last replicated time, or before the
// first one the start of the clone, is behind sourceTime.
func totalLag(sourceTime bson.Timestamp, s *Status) int64 {
	switch {
	case !s.Repl.LastReplicatedTime.IsZero():
		return int64(sourceTime.T) - int64(s.Repl.LastReplicatedTime.T)
	case !s.Clone.StartTS.IsZero():
		return int64(sourceTime.T) - int64(s.Clone.StartTS.T)
	default:
		return 0
	}
}

// StartOptions represents the options for starting a migration.
type StartOptions struct {
	// TargetWriteConcern selects the data-write acknowledgement; empty means majority.
	TargetWriteConcern string
	// PauseOnInitialSync indicates whether to pause after the initial sync completes.
	PauseOnInitialSync bool
	// IncludeNamespaces are the namespaces to include.
	IncludeNamespaces []string
	// ExcludeNamespaces are the namespaces to exclude.
	ExcludeNamespaces []string
	// NSCollisionResolution is what the migration does on a namespace collision;
	// empty means [catalog.CollisionFailDatabases].
	NSCollisionResolution catalog.CollisionResolution
	// NamespaceMapping maps a source database to the target database it is
	// replicated into; a database without an entry keeps its name. It is
	// checked when the migration starts and cannot change during the migration.
	NamespaceMapping map[string]string

	// Clone contains clone tuning options.
	Clone clone.Options
	// Repl contains change replication options.
	Repl repl.Options
}

// Stop ends the work of a pipeline whose ACTIVE tenure is over: it cancels
// the current execution and finalizer and joins them. The state is left as it
// was and nothing is persisted; the pipeline is discarded afterwards, and the
// next tenure restores a new one from the checkpoint. Lifecycle requests of
// the ended tenure cannot launch new work.
//
// Cancellation never waits for a lock: the handles are read under execMu and
// released before the join. On ctx expiry before the join completes it returns
// an error; the cancellation stands.
func (p *PCSM) Stop(ctx context.Context) error {
	for {
		p.execMu.Lock()
		run, finalize := p.runExec, p.finalizeExec
		p.execMu.Unlock()

		if run == nil && finalize == nil {
			return nil
		}

		// A joined execution clears its handle before closing done, so the
		// next read sees only work launched meanwhile.
		for _, h := range []*execHandle{run, finalize} {
			if h == nil {
				continue
			}

			h.cancel()

			select {
			case <-h.done:
			case <-ctx.Done():
				return errors.Wrap(ctx.Err(), "stop: wait for the execution to stop")
			}
		}
	}
}

// Pause accepts a request to pause change replication. For a live pause,
// StatePaused is published only after the execution and its monitors have stopped.
func (p *PCSM) Pause(ctx context.Context) error {
	p.lock.Lock()
	defer p.lock.Unlock()

	if p.startPending {
		return errStartPending
	}

	err := p.doPause(ctx)
	if err != nil {
		log.New("pcsm").Error(err, "Pause change replication")

		return err
	}

	log.New("pcsm").Info("Change replication pause accepted")

	return nil
}

type ResumeOptions struct {
	ResumeFromFailure bool
}

// Resume resumes change replication.
func (p *PCSM) Resume(ctx context.Context, options ResumeOptions) error {
	err := p.lockAfterRun(ctx, true)
	if err != nil {
		return err
	}
	defer p.lock.Unlock()

	if p.startPending {
		return errStartPending
	}

	if p.state != StatePaused && (p.state != StateFailed || !options.ResumeFromFailure) {
		return errors.New("cannot resume: not paused or not resuming from failure")
	}

	parent, err := p.executionParent(ctx)
	if err != nil {
		return err
	}

	err = p.doResume(parent, options.ResumeFromFailure)
	if err != nil {
		log.New("pcsm").Error(err, "Resume change replication")

		return err
	}

	log.New("pcsm").Info("Change replication resume accepted")

	return nil
}

func (p *PCSM) doResume(parent context.Context, fromFailure bool) error {
	replStatus := p.repl.Status()

	if !replStatus.IsStarted() && !fromFailure {
		return errors.New("cannot resume: change replication is not started or not resuming from failure")
	}

	if !replStatus.IsPaused() && fromFailure {
		return errors.New("cannot resume: change replication is not paused or not resuming from failure")
	}

	execCtx, execution, err := p.admitExecution(parent, &p.runExec)
	if err != nil {
		return err
	}

	p.state = StateRunning
	p.resetError()

	p.startRun(execCtx, execution)
	go p.onStateChanged(StateRunning)

	return nil
}

func (p *PCSM) resetError() {
	p.err = nil
	p.clone.ResetError()
	p.repl.ResetError()
}

// Finalize waits for change replication to stop, then schedules catalog finalization.
func (p *PCSM) Finalize(ctx context.Context) error {
	parent, err := p.executionParent(ctx)
	if err != nil {
		return err
	}

	p.lock.Lock()
	defer p.lock.Unlock()

	err = p.checkFinalizeAdmission()
	if err != nil {
		return err
	}

	if p.state == StateFailed {
		return failedStateError(p.err)
	}

	err = p.checkFinalizePreconditions()
	if err != nil {
		return err
	}

	err = p.pauseForFinalize(ctx)
	if err != nil {
		return err
	}

	err = p.joinRunForFinalize(ctx, parent)
	if err != nil {
		return err
	}

	// The execution can have failed while it was joined.
	if p.state == StateFailed {
		return failedStateError(p.err)
	}

	err = p.checkStoppedForFinalize()
	if err != nil {
		return err
	}

	lg := log.New("finalize")
	if p.state == StateFinalizing {
		lg.Info("Resuming Finalization")
	} else {
		lg.Info("Starting Finalization")
	}

	return p.startFinalize(parent, lg)
}

// checkFinalizeAdmission reports why a finalize request cannot be considered at
// all. The caller holds p.lock.
func (p *PCSM) checkFinalizeAdmission() error {
	if p.startPending {
		return errStartPending
	}

	if p.finalizeActive {
		return errors.New("finalization is already in progress")
	}

	if p.state == StateIdle {
		return errors.New("clone is not completed")
	}

	return nil
}

// failedStateError returns why a failed pipeline cannot be finalized. cause is
// nil when the pipeline was restored from a checkpoint without error text.
func failedStateError(cause error) error {
	if cause == nil {
		return errors.New("failed state")
	}

	return errors.Wrap(cause, "failed state")
}

// checkFinalizePreconditions reports why the pipeline cannot start finalization.
// The caller holds p.lock and has ruled out a failed pipeline.
func (p *PCSM) checkFinalizePreconditions() error {
	// A recovered "finalizing" pipeline passed these checks in the tenure
	// that started it; only catalog finalization is left to run again.
	if p.state == StateFinalizing {
		return nil
	}

	cloneStatus, replStatus := p.clone.Status(), p.repl.Status()

	if !cloneStatus.IsFinished() {
		return errors.New("clone is not completed")
	}

	if !replStatus.IsStarted() {
		return errors.New("change replication is not started")
	}

	if !replStatus.LastReplicatedTime.After(cloneStatus.FinishTS) {
		return errors.New("initial sync is not completed")
	}

	return nil
}

// pauseForFinalize asks a running change replication to stop. The caller holds
// p.lock.
func (p *PCSM) pauseForFinalize(ctx context.Context) error {
	if p.state != StateRunning {
		return nil
	}

	replStatus := p.repl.Status()
	if !replStatus.Pausing && replStatus.Err == nil {
		err := p.doPause(ctx)
		// Failure can start draining between the status read and Pause.
		// The join that follows reports its cause, which a pause rejection
		// would hide.
		if err != nil && p.repl.Status().Err == nil {
			return err
		}
	}

	return nil
}

// joinRunForFinalize waits for the captured execution to end and checks that
// the pipeline is still the one the request was accepted for. The caller holds
// p.lock, which is released during the wait. parent is the tenure's context.
func (p *PCSM) joinRunForFinalize(ctx, parent context.Context) error {
	// Join the entire captured execution, never under the lifecycle lock.
	// Recovered repl has never run here: its open Done is not ours to join.
	done, rpl, finalizeStatus := p.runDone, p.repl, p.finalizeStatus
	if done != nil {
		p.lock.Unlock()
		select {
		case <-ctx.Done():
			p.lock.Lock()

			return errors.Wrap(ctx.Err(), "wait for pause before finalization")
		case <-done:
		}
		p.lock.Lock()
	}

	// The drain may have ended because the tenure context was canceled.
	// An ended tenure must not start catalog work.
	if parent.Err() != nil {
		return ErrNotActive
	}

	if ctx.Err() != nil {
		return errors.Wrap(ctx.Err(), "wait for pause before finalization")
	}

	if p.runDone != done || p.repl != rpl {
		return errors.New("cannot finalize: pipeline execution changed")
	}

	if p.finalizeActive || p.finalizeStatus != finalizeStatus {
		return errors.New("finalization is already in progress or has completed")
	}

	return nil
}

// checkStoppedForFinalize reports why the joined pipeline did not settle in a
// state that finalization can start from. The caller holds p.lock and has ruled
// out a failed pipeline.
func (p *PCSM) checkStoppedForFinalize() error {
	err := p.repl.Status().Err
	if err != nil {
		// no need to set the PCSM failed status here.
		// [PCSM.setFailed] is called in [PCSM.run].
		return errors.Wrap(err, "post-pause change replication")
	}

	if p.state != StatePaused && p.state != StateFinalizing && p.state != StateFinalized {
		return errors.Errorf("cannot finalize: invalid PCSM state %s", p.state)
	}

	return nil
}

// startFinalize launches catalog finalization on an execution derived from
// parent. The caller must hold p.lock. A finalizer ended by cancellation did
// not finish: Completed stays false and the state stays finalizing, so an
// explicit /finalize after a PCSM failover runs it again.
func (p *PCSM) startFinalize(parent context.Context, lg log.Logger) error {
	execCtx, execution, err := p.admitExecution(parent, &p.finalizeExec)
	if err != nil {
		return err
	}

	p.finalizeStatus = &FinalizeStatus{StartedAt: time.Now()}
	p.finalizeActive = true
	p.state = StateFinalizing

	finalizer := p.finalizer
	if finalizer == nil {
		finalizer = p.catalog
	}

	done := execution.done

	go func() {
		defer func() {
			execution.cancel()

			p.execMu.Lock()
			if p.finalizeExec != nil && p.finalizeExec.done == done {
				p.finalizeExec = nil
			}
			p.execMu.Unlock()

			close(done)
		}()

		unsuccessful, err := finalizer.Finalize(execCtx)
		if err != nil {
			p.failFinalization(execCtx, err, lg)

			return
		}

		p.completeFinalization(execCtx, unsuccessful, lg)
	}()

	lg.Info("Finalizing")

	go p.onStateChanged(StateFinalizing)

	return nil
}

// checkpointLocked captures the components for state, which can be a
// candidate transition not yet published to readers.
func (p *PCSM) checkpointLocked(state State) ([]byte, error) {
	if state == StateIdle {
		return nil, nil
	}

	// prevent catalog changes during checkpoint
	p.catalog.LockWrite()
	defer p.catalog.UnlockWrite()

	// While a DDL event is being sent the catalog can already reflect it and
	// the change replication checkpoint still has it pending: no checkpoint
	// then. A periodic write skips it; the event's own save follows.
	if p.repl.CheckpointHeld() {
		return nil, nil
	}

	cp := p.settings.checkpoint(state, p.pauseOnInitialSync)
	cp.Catalog = p.catalog.Checkpoint()
	cp.Clone = p.clone.Checkpoint()
	cp.Repl = p.repl.Checkpoint()

	switch {
	case p.err != nil:
		cp.Error = p.err.Error()
	case cp.Repl != nil && cp.Repl.Error != "":
		cp.Error = errors.Wrap(errors.New(cp.Repl.Error), "change replication").Error()
	case cp.Clone != nil && cp.Clone.Error != "":
		cp.Error = errors.Wrap(errors.New(cp.Clone.Error), "clone").Error()
	}

	if cp.Error != "" {
		cp.State = StateFailed
	} else if cp.State == StatePausing {
		// Persist recovery intent using the existing checkpoint shape. A
		// pending operator pause must not auto-resume after a PCSM failover.
		cp.State = StatePaused
	}

	return bson.Marshal(cp) //nolint:wrapcheck // The callers name it a checkpoint error.
}

// lockAfterRun returns with p.lock held on success. A stopped execution may
// still be reporting failure or exiting its monitors; let it finish before
// validating the next transition. A recorded component failure also joins
// here, even before run publishes its final state. Healthy active states are
// rejected by the caller. Resume and Recover join a pending pause; Start
// rejects it without waiting because it admits none of the states that pause
// can settle into.
func (p *PCSM) lockAfterRun(ctx context.Context, joinPause bool) error {
	p.lock.Lock()

	for p.runDone != nil {
		if !p.isRunEnding(joinPause) {
			break
		}

		done := p.runDone
		select {
		case <-done:
			return nil
		default:
		}
		p.lock.Unlock()

		select {
		case <-ctx.Done():
			return errors.Wrap(ctx.Err(), "wait for previous execution")
		case <-done:
		}

		p.lock.Lock()
		// Another caller may have started an execution while the lock was
		// released.
	}

	return nil
}

// isRunEnding reports whether the current execution ends without a further
// request, so waiting for it is right. The caller holds p.lock.
func (p *PCSM) isRunEnding(joinPause bool) bool {
	switch p.state {
	case StateFinalizing:
		return false
	case StatePausing:
		return joinPause
	case StateRunning:
		return p.clone.Status().Err != nil || p.repl.Status().Err != nil
	default: // left by an execution that is ending
		return true
	}
}

// executionParent returns the context new work derives from: the ACTIVE tenure context
// carried by ctx when there is one, otherwise the lifecycle context. A
// canceled tenure context is refused with ErrNotActive, before any state changes.
func (p *PCSM) executionParent(ctx context.Context) (context.Context, error) {
	epoch, ok := ctx.Value(tenureKey{}).(context.Context)
	if !ok || epoch == nil {
		return p.lifecycleCtx, nil
	}

	if epoch.Err() != nil {
		return nil, ErrNotActive
	}

	return epoch, nil
}

// newComponents builds the migration's catalog, clone and change
// replication components from s. It installs checkpoint savers for catalog
// claims, the clone's start and DDL replay.
// The clone and repl resolve auto tuning in place, so each gets its own copy.
func (p *PCSM) newComponents(s *migrationSettings) (*catalog.Catalog, *clone.Clone, *repl.Repl) {
	cat := catalog.NewCatalog(p.source, p.target, p.sourceVer, s.nsCollisionResolution, s.resolver)
	cat.SetClaimSaver(p.saveCheckpoint)

	cloneOptions := s.clone
	cloneOptions.WriteConcern = s.writeConcern
	replOptions := s.repl
	replOptions.WriteConcern = s.writeConcern

	cln := clone.NewClone(p.source, p.target, cat, s.resolver, &cloneOptions, p.targetIsSharded)
	cln.SetStartSaver(p.saveCheckpoint)
	rpl := repl.NewRepl(
		p.source, p.target, cat, s.resolver, &replOptions,
		p.sourceVer, p.sourceIsSharded, p.targetIsSharded,
	)
	rpl.SetCheckpointSaver(p.saveCheckpoint)

	return cat, cln, rpl
}

// admitExecution checks the parent context and registers the handle atomically with
// Stop's handle read. The caller holds p.lock and must launch the execution
// after preparing its state, with no fallible work left after admission.
// Stop can cancel and join this handle even before its goroutine is launched.
func (p *PCSM) admitExecution(
	parent context.Context,
	slot **execHandle,
) (context.Context, *execHandle, error) {
	p.execMu.Lock()
	defer p.execMu.Unlock()

	if parent.Err() != nil {
		return nil, nil, ErrNotActive
	}

	execCtx, cancel := context.WithCancel(parent)
	execution := &execHandle{cancel: cancel, done: make(chan struct{})}
	*slot = execution

	return execCtx, execution, nil
}

// startRun launches an admitted execution after the caller prepared its state.
// The caller holds p.lock and has joined any previous execution through
// lockAfterRun.
func (p *PCSM) startRun(execCtx context.Context, execution *execHandle) {
	done := execution.done
	p.runDone = done

	go func() {
		defer execution.cancel()

		p.run(execCtx)

		p.lock.Lock()
		if p.runDone == done && p.state == StatePausing && execCtx.Err() == nil {
			// run has joined its monitors. A canceled tenure's pipeline is
			// discarded, so only a completed operator pause settles here.
			p.state = StatePaused
			go p.onStateChanged(StatePaused)
			log.New("pcsm").Info("Change replication paused")
		}

		p.execMu.Lock()
		if p.runExec != nil && p.runExec.done == done {
			p.runExec = nil
		}
		p.execMu.Unlock()

		close(done)
		p.lock.Unlock()
	}()
}

// run executes the clone, then change replication and its monitors.
func (p *PCSM) run(ctx context.Context) {
	ctx, cancel := context.WithCancel(ctx)
	var monitors sync.WaitGroup
	defer func() {
		cancel()
		monitors.Wait()
	}()

	lg := log.New("pcsm")

	lg.Info("Starting pipeline execution")

	cloneStatus, ok := p.runClone(ctx)
	if !ok {
		return
	}

	replStatus := p.repl.Status()
	if !p.startRepl(ctx, &replStatus, &cloneStatus) {
		return
	}

	if replStatus.LastReplicatedTime.Before(cloneStatus.FinishTS) {
		monitors.Go(func() { p.monitorInitialSync(ctx) })
	}
	monitors.Go(func() { p.monitorMigrationLag(ctx) })

	<-p.repl.Done()

	replStatus = p.repl.Status()
	if replStatus.Err != nil {
		p.setFailed(errors.Wrap(replStatus.Err, "change replication"))
	}
}

// runClone runs the clone when it has not finished and reports
// whether change replication may start. A clone ended by the cancellation of the
// tenure is not a failure: the pipeline is discarded with the tenure.
//
// The clone's Start checks target namespaces before copying, so a namespace
// collision leaves the clone unstarted and a new /start admitted.
func (p *PCSM) runClone(ctx context.Context) (clone.Status, bool) {
	cloneStatus := p.clone.Status()
	if cloneStatus.IsFinished() {
		return cloneStatus, true
	}

	err := p.clone.Start(ctx)
	if err != nil {
		if ctx.Err() == nil {
			p.setFailed(errors.Wrap(err, "start clone"))
		}

		return cloneStatus, false
	}

	<-p.clone.Done()

	cloneStatus = p.clone.Status()
	if ctx.Err() != nil {
		return cloneStatus, false
	}

	if cloneStatus.Err != nil {
		p.setFailed(errors.Wrap(cloneStatus.Err, "clone"))

		return cloneStatus, false
	}

	// Persist the completed clone and its claims before change
	// replication starts, and wait for the acknowledgment: a restore must never
	// take the clone for an interrupted one, nor replay catch-up against an
	// earlier catalog.
	err = p.saveCheckpoint(ctx)
	switch {
	case errors.Is(err, errNoCheckpointWriter):
		p.notifyStateChanged(StateRunning)
	case err != nil:
		if ctx.Err() == nil {
			p.setFailed(errors.Wrap(err, "save finished clone"))
		}

		return cloneStatus, false
	}

	return cloneStatus, true
}

// notifyStateChanged invokes the state-change callback the way every
// transition does, for a caller that does not hold p.lock.
func (p *PCSM) notifyStateChanged(state State) {
	p.lock.Lock()
	f := p.onStateChanged
	p.lock.Unlock()

	go f(state)
}

// startRepl starts or resumes change replication and reports whether it is
// running. A failure while the execution is being canceled is the end of the
// tenure, not a pipeline failure.
func (p *PCSM) startRepl(ctx context.Context, replStatus *repl.Status, cloneStatus *clone.Status) bool {
	var err error
	if replStatus.IsStarted() {
		err = p.repl.Resume(ctx, cloneStatus.FinishTS)
		err = errors.Wrap(err, "resume change replication")
	} else {
		err = p.repl.Start(ctx, cloneStatus.StartTS, cloneStatus.FinishTS)
		err = errors.Wrap(err, "start change replication")
	}

	if err == nil {
		return true
	}

	if ctx.Err() == nil {
		p.setFailed(err)
	}

	return false
}

func (p *PCSM) monitorInitialSync(ctx context.Context) {
	lg := log.New("monitor:initial-sync-lag-time")

	t := time.NewTicker(time.Second)
	defer t.Stop()

	cloneStatus := p.clone.Status()
	if cloneStatus.Err != nil {
		return
	}

	replStatus := p.repl.Status()
	if replStatus.Err != nil {
		return
	}

	if replStatus.LastReplicatedTime.After(cloneStatus.FinishTS) {
		return
	}

	lastPrintAt := time.Time{}

	for {
		select {
		case <-ctx.Done():
			return

		case <-t.C:
		}

		replStatus = p.repl.Status()
		if replStatus.LastReplicatedTime.After(cloneStatus.FinishTS) {
			elapsed := time.Since(replStatus.StartTime)
			lg.With(log.Elapsed(elapsed)).
				Infof("Catch-up completed in %s", elapsed.Round(time.Second))
			elapsed = time.Since(cloneStatus.StartTime)
			lg.With(log.Elapsed(elapsed)).
				Infof("Initial Sync completed in %s", elapsed.Round(time.Second))

			p.pauseOnInitialSyncOnce(ctx, lg)

			return
		}

		lagTime := max(int64(cloneStatus.FinishTS.T)-int64(replStatus.LastReplicatedTime.T), 0)
		metrics.SetCatchUpLagSeconds(uint32(min(lagTime, math.MaxUint32)))

		now := time.Now()
		if now.Sub(lastPrintAt) >= config.InitialSyncCheckInterval {
			lg.Debugf("Remaining logical seconds until Initial Sync completed: %d", lagTime)
			lastPrintAt = now
		}
	}
}

// pauseOnInitialSyncOnce pauses a migration started with pauseOnInitialSync. The
// flag is cleared once the pause is accepted, under the same lock, so a
// checkpoint that records that pause does not request another one on restore.
func (p *PCSM) pauseOnInitialSyncOnce(ctx context.Context, lg log.Logger) {
	p.lock.Lock()
	defer p.lock.Unlock()

	if !p.pauseOnInitialSync {
		return
	}

	lg.Info("Pausing [PauseOnInitialSync]")

	err := p.doPause(ctx)
	if err != nil {
		lg.Error(err, "PauseOnInitialSync")

		return
	}

	p.pauseOnInitialSync = false

	log.New("pcsm").Info("Change replication pause accepted")
}

func (p *PCSM) monitorMigrationLag(ctx context.Context) {
	lg := log.New("monitor:lag-time")

	t := time.NewTicker(time.Second)
	defer t.Stop()

	lastPrintAt := time.Time{}

	for {
		select {
		case <-ctx.Done():
			return

		case <-t.C:
		}

		sourceTS, err := mdb.ClusterTime(ctx, p.source)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return
			}

			lg.Error(err, "source cluster time")

			continue
		}

		replStatus := p.repl.Status()
		timeDiff := max(int64(sourceTS.T)-int64(replStatus.LastReplicatedTime.T), 0)
		if timeDiff == 1 && replStatus.LastReplicatedTime.I == 1 {
			timeDiff = 0 // likely the oplog note from [Repl]. can approximate the 1 increment.
		}

		lagTime := uint32(min(timeDiff, math.MaxUint32))
		metrics.SetMigrationLagSeconds(lagTime)

		now := time.Now()
		if now.Sub(lastPrintAt) >= config.PrintLagTimeInterval {
			lg.Infof("Migration lag: %d", lagTime)
			lastPrintAt = now
		}
	}
}

func (p *PCSM) doPause(ctx context.Context) error {
	if p.state == StatePausing {
		return nil
	}

	if p.state != StateRunning {
		return errors.New("cannot pause: not running")
	}

	replStatus := p.repl.Status()

	if !replStatus.IsRunning() {
		return errors.New("cannot pause: Change Replication is not running")
	}

	p.state = StatePausing
	err := p.repl.Pause(ctx)
	if err != nil {
		p.state = StateRunning

		return errors.Wrap(err, "pause change replication")
	}

	go p.onStateChanged(StatePausing)

	return nil
}

// errNoCheckpointWriter is returned by a save requested without a tenure's
// writer: nothing was saved, so nothing that waits for the save may be sent.
var errNoCheckpointWriter = errors.New("no checkpoint writer")

// saveCheckpoint has the tenure's writer save the migration's checkpoint as of the
// write and returns once the writer acknowledges it. The writer captures the
// checkpoint, so one built here cannot overwrite a newer state, such as a pause
// accepted meanwhile. Without a writer it fails: a caller acts only on an
// acknowledged save.
func (p *PCSM) saveCheckpoint(ctx context.Context) error {
	p.lock.Lock()
	save := p.saveCurrent
	p.lock.Unlock()

	if save == nil {
		return errNoCheckpointWriter
	}

	return save(ctx)
}

func (p *PCSM) setFailed(err error) {
	p.lock.Lock()
	p.state = StateFailed
	p.err = err
	go p.onStateChanged(StateFailed)
	p.lock.Unlock()

	log.New("pcsm").Error(err, "Migration has failed")
}
