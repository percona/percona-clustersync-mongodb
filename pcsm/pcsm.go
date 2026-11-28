/*
Package pcsm provides functionality for cloning and replicating data between MongoDB clusters.

This package includes the following main components:

  - PCSM: Manages the overall replication process, including cloning and change replication.

  - Clone: Handles the cloning of data from a source MongoDB cluster to a target MongoDB cluster.

  - Repl: Handles the replication of changes from a source MongoDB cluster to a target MongoDB cluster.

  - Catalog: Manages collections and indexes in the target MongoDB cluster.
*/
package pcsm

import (
	"context"
	"fmt"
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
	"github.com/percona/percona-clustersync-mongodb/pcsm/authsync"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/pcsm/clone"
	"github.com/percona/percona-clustersync-mongodb/pcsm/repl"
	"github.com/percona/percona-clustersync-mongodb/sel"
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

// Replicator defines the interface for the replication component.
type Replicator interface {
	Start(ctx context.Context, startAt bson.Timestamp) error
	Pause(ctx context.Context) error
	Resume(ctx context.Context) error
	Done() <-chan struct{}
	Status() repl.Status
	Checkpoint() *repl.Checkpoint
	Recover(ctx context.Context, cp *repl.Checkpoint) error
	ResetError()
}

// Status represents the status of the PCSM.
type Status struct {
	// State is the current state of the PCSM.
	State State
	// Error is the error message if the operation failed.
	Error error

	// TotalLagTimeSeconds is the current lag time in logical seconds between source and target clusters.
	TotalLagTimeSeconds int64
	// InitialSyncLagTimeSeconds is the lag time during the initial sync.
	InitialSyncLagTimeSeconds int64
	// InitialSyncCompleted indicates if the initial sync is completed.
	InitialSyncCompleted bool
	// PauseOnInitialSync indicates whether the run pauses once the initial
	// sync completes.
	PauseOnInitialSync bool

	// Repl is the status of the replication process.
	Repl repl.Status
	// Clone is the status of the cloning process.
	Clone clone.Status
	// FinalizeStatus is the status of the finalize stage.
	// It is non-nil once /finalize has been triggered (states: finalizing, finalized,
	// or failed after a finalize attempt).
	FinalizeStatus *FinalizeStatus
	// UsersAndRoles is the status of the users and roles sync. Nil when the
	// run does not sync users and roles.
	UsersAndRoles *authsync.Status
}

// FinalizeStatus describes the progress of a finalize run.
//
// While finalize is in flight (state == finalizing) Completed is false and
// CompletedAt is zero. When finalize completes successfully (state == finalized)
// Completed is true, CompletedAt is set, and UnsuccessfulIndexes is populated
// from the catalog.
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
	Finalize(ctx context.Context) []catalog.UnsuccessfulIndex
}

// ErrNotActive is returned by Start, Resume, Recover and Finalize when the
// ACTIVE epoch the request was admitted under has ended: the instance is no
// longer ACTIVE for that tenure and must not launch work.
var ErrNotActive = errors.New("instance is no longer active for this request's epoch")

type epochKey struct{}

// WithEpoch returns a ctx carrying epoch, the context of the ACTIVE tenure the
// caller was admitted under. Work launched from that ctx derives from epoch,
// so canceling the epoch ends it, and a launch is refused once the epoch is
// canceled. The ctx itself keeps bounding the call and its waits.
func WithEpoch(ctx, epoch context.Context) context.Context {
	return context.WithValue(ctx, epochKey{}, epoch)
}

// execHandle is one launched execution: its cancel and its completion.
type execHandle struct {
	cancel context.CancelFunc
	done   chan struct{}
}

// PCSM manages the replication process.
type PCSM struct {
	lifecycleCtx context.Context //nolint:containedctx // Lifecycle context for background operations

	source *mongo.Client // Source MongoDB client
	target *mongo.Client // Target MongoDB client

	sourceVer       mdb.ServerVersion
	sourceIsSharded bool
	targetIsSharded bool

	nsInclude []string
	nsExclude []string
	nsFilter  sel.NSFilter // Namespace filter

	onStateChanged OnStateChangedFunc // onStateChanged is invoked on each state change

	pauseOnInitialSync bool
	targetWriteConcern string
	// cloneOptions and replOptions are the run's tuning as requested, with
	// zero values still auto, so a checkpoint never pins the resolved values.
	cloneOptions clone.Options
	replOptions  repl.Options
	// usersAndRolesOptions is nil when the run does not sync users and roles.
	usersAndRolesOptions *authsync.Options

	state State // Current state of the PCSM

	catalog   *catalog.Catalog // Catalog for managing collections and indexes
	clone     Cloner           // Clone process
	repl      Replicator       // Replication process
	finalizer catalogFinalizer // Test seam for startFinalize; nil means catalog
	// usersAndRoles syncs users and roles; nil when the run does not.
	usersAndRoles *authsync.Syncer

	// finalizeStatus tracks finalize-stage state. Nil until /finalize is triggered.
	finalizeStatus *FinalizeStatus
	// finalizeActive is true only while this process owns a finalizer goroutine.
	finalizeActive bool

	err error

	// runDone covers run and its monitors, not just the replication workers.
	// Component replacement and reuse must wait for this ownership to end.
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
	// Options is absent in a checkpoint written before it was persisted.
	Options *runOptions `bson:"options,omitempty"`

	Catalog       *catalog.Checkpoint  `bson:"catalog,omitempty"`
	Clone         *clone.Checkpoint    `bson:"clone,omitempty"`
	Repl          *repl.Checkpoint     `bson:"repl,omitempty"`
	UsersAndRoles *authsync.Checkpoint `bson:"usersAndRoles,omitempty"`

	State State `bson:"state"`
	// Error preserves the failure message for status and diagnostics. Recovery
	// follows State and the component checkpoints, not the text of this error.
	Error string `bson:"error,omitempty"`
}

// Checkpoint captures the pipeline state as one snapshot. It returns nil
// while idle.
func (p *PCSM) Checkpoint(_ context.Context) ([]byte, error) {
	p.lock.Lock()
	defer p.lock.Unlock()

	if p.state == StateIdle {
		return nil, nil
	}

	// prevent catalog changes during checkpoint
	p.catalog.LockWrite()
	defer p.catalog.UnlockWrite()

	cp := &checkpoint{
		NSInclude: p.nsInclude,
		NSExclude: p.nsExclude,
		Options: newRunOptions(p.pauseOnInitialSync, &p.cloneOptions, &p.replOptions,
			p.usersAndRolesOptions),

		Catalog: p.catalog.Checkpoint(),
		Clone:   p.clone.Checkpoint(),
		Repl:    p.repl.Checkpoint(),

		State: p.state,
	}

	if p.usersAndRoles != nil {
		cp.UsersAndRoles = p.usersAndRoles.Checkpoint()
	}

	if p.targetWriteConcern != "majority" {
		cp.TargetWriteConcern = p.targetWriteConcern
	}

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
		// pending operator pause must not auto-resume after failover.
		cp.State = StatePaused
	}

	return bson.Marshal(cp) //nolint:wrapcheck
}

func (p *PCSM) Recover(ctx context.Context, data []byte) error {
	err := p.lockAfterRun(ctx, true)
	if err != nil {
		return err
	}
	defer p.lock.Unlock()

	// A finalizing pipeline whose finalizer was interrupted holds no live work
	// and can be replaced like any other settled state.
	if p.state == StateRunning || p.state == StatePausing || (p.state == StateFinalizing && p.finalizeActive) ||
		(p.state == StatePaused && p.repl != nil && p.repl.Status().Pausing) {
		return errors.Errorf("cannot recover: invalid PCSM state %s", p.state)
	}

	parent, err := p.executionParent(ctx)
	if err != nil {
		return err
	}

	var cp checkpoint

	err = bson.Unmarshal(data, &cp)
	if err != nil {
		return errors.Wrap(err, "unmarshal")
	}

	if cp.State == StateIdle {
		return nil
	}

	wc, err := config.ParseTargetWriteConcern(cp.TargetWriteConcern)
	if err != nil {
		return errors.Wrap(err, "recover target write concern")
	}

	runOpts := cp.Options
	if runOpts == nil {
		runOpts = &runOptions{}
	}

	nsFilter := sel.MakeFilter(cp.NSInclude, cp.NSExclude)
	cat := catalog.NewCatalog(p.source, p.target, p.sourceVer)
	// Restore the run's data-write concern and requested tuning. The
	// components resolve auto values in place, so they get their own copies.
	cloneOptions := runOpts.cloneOptions()
	cloneOptions.WriteConcern = wc
	replOptions := runOpts.replOptions()
	replOptions.WriteConcern = wc
	cln := clone.NewClone(p.source, p.target, cat, nsFilter, &cloneOptions, p.targetIsSharded)
	rpl := repl.NewRepl(
		p.source, p.target, cat, nsFilter, &replOptions,
		p.sourceVer, p.sourceIsSharded, p.targetIsSharded,
	)

	if cp.Catalog != nil {
		err = cat.Recover(cp.Catalog)
		if err != nil {
			return errors.Wrap(err, "recover catalog")
		}
	}

	if cp.Clone != nil {
		err = cln.Recover(cp.Clone)
		if err != nil {
			return errors.Wrap(err, "recover clone")
		}
	}

	if cp.Repl != nil {
		err = rpl.Recover(ctx, cp.Repl)
		if err != nil {
			return errors.Wrap(err, "recover repl")
		}
	}

	var usersAndRoles *authsync.Syncer
	if opts := runOpts.usersAndRolesOptions(); opts != nil {
		usersAndRoles = authsync.New(p.source, p.target, p.targetIsSharded, *opts)
		usersAndRoles.Recover(cp.UsersAndRoles)
	}

	// Restore a minimal finalization status when the checkpoint represents a
	// completed finalize, so operators that restart the server between finalize
	// and reading /status still see at least Completed=true. StartedAt,
	// CompletedAt and UnsuccessfulIndexes are not persisted across restarts:
	// the per-index reasons are observed at finalize time and are not recorded
	// in the catalog.
	var finalizeStatus *FinalizeStatus
	if cp.State == StateFinalized {
		finalizeStatus = &FinalizeStatus{Completed: true}
	}

	cloneStatus := cln.Status()
	interruptedClone := cp.State == StateRunning && cloneStatus.IsRunning()
	execCtx := parent
	var execution *execHandle
	if cp.State == StateRunning && !interruptedClone {
		execCtx, execution, err = p.admitExecution(parent, &p.runExec)
		if err != nil {
			return err
		}
	}

	p.nsInclude = cp.NSInclude
	p.targetWriteConcern = fmt.Sprint(wc.W)
	p.nsExclude = cp.NSExclude
	p.nsFilter = nsFilter
	p.pauseOnInitialSync = runOpts.PauseOnInitialSync
	p.cloneOptions = runOpts.cloneOptions()
	p.replOptions = runOpts.replOptions()
	p.usersAndRolesOptions = runOpts.usersAndRolesOptions()
	p.catalog = cat
	p.clone = cln
	p.repl = rpl
	p.usersAndRoles = usersAndRoles
	p.finalizeStatus = finalizeStatus
	p.state = cp.State
	p.err = nil

	if cp.Error != "" {
		p.err = errors.New(cp.Error)
	}

	if cp.State == StateRunning {
		// The initial clone is not resumable. If it was interrupted mid-flight
		// (started but not finished), fail with a clear reason. Recovery is a
		// fresh /start, which re-clones from scratch.
		if interruptedClone {
			err := errors.New(
				"initial clone interrupted by failover and is not resumable; " +
					"start a new run to re-clone from scratch",
			)
			p.state = StateFailed
			p.err = err

			log.New("pcsm").Error(err, "Cluster Replication has failed")

			go p.onStateChanged(StateFailed)

			return nil
		}

		// run(), not doResume: it handles both a checkpoint persisted at /start
		// time (repl not yet started) and one persisted after. doResume would
		// reject the not-yet-started case.
		p.startRun(execCtx, execution)
		go p.onStateChanged(StateRunning)
	}

	return nil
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
		State:              p.state,
		Clone:              p.clone.Status(),
		Repl:               p.repl.Status(),
		FinalizeStatus:     copyFinalizeStatus(p.finalizeStatus),
		PauseOnInitialSync: p.pauseOnInitialSync,
	}

	if p.usersAndRoles != nil {
		usersAndRoles := p.usersAndRoles.Status()
		s.UsersAndRoles = &usersAndRoles
	}

	switch {
	case p.err != nil:
		s.Error = p.err
	case s.Repl.Err != nil:
		s.Error = errors.Wrap(s.Repl.Err, "change replication")
	case s.Clone.Err != nil:
		s.Error = errors.Wrap(s.Clone.Err, "clone")
	}
	if s.Error != nil {
		// A component can fail before its execution finishes draining.
		// Report the failure without relinquishing that execution's ownership.
		s.State = StateFailed
	}

	if s.Repl.IsStarted() {
		s.InitialSyncCompleted = s.Repl.LastReplicatedOpTime.After(s.Clone.FinishTS)
	}

	if s.State == StateFailed {
		return s
	}

	sourceTime, err := mdb.ClusterTime(ctx, p.source)
	if err != nil {
		// Do not block status if source cluster is lost
		log.New("pcsm").Error(err, "Status: get source cluster time")
	} else {
		switch {
		case !s.Repl.LastReplicatedOpTime.IsZero():
			totalLag := int64(sourceTime.T) - int64(s.Repl.LastReplicatedOpTime.T)
			s.TotalLagTimeSeconds = totalLag
		case !s.Clone.StartTS.IsZero():
			totalLag := int64(sourceTime.T) - int64(s.Clone.StartTS.T)
			s.TotalLagTimeSeconds = totalLag
		}
	}

	if !s.InitialSyncCompleted {
		s.InitialSyncLagTimeSeconds = s.TotalLagTimeSeconds
	}

	return s
}

func (p *PCSM) resetError() {
	p.err = nil
	p.clone.ResetError()
	p.repl.ResetError()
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

// StartOptions represents the options for starting the PCSM.
type StartOptions struct {
	// TargetWriteConcern selects the data-write acknowledgement; empty means majority.
	TargetWriteConcern string
	// PauseOnInitialSync indicates whether to pause after the initial sync completes.
	PauseOnInitialSync bool
	// IncludeNamespaces are the namespaces to include.
	IncludeNamespaces []string
	// ExcludeNamespaces are the namespaces to exclude.
	ExcludeNamespaces []string

	// Clone contains clone tuning options.
	Clone clone.Options
	// Repl contains replication behavior options.
	Repl repl.Options

	// SyncUsersAndRoles enables the users and roles sync for the run.
	SyncUsersAndRoles bool
	// UsersAndRoles contains the users and roles sync options. Ignored unless
	// SyncUsersAndRoles is set.
	UsersAndRoles authsync.Options
}

// Start starts the replication process with the given options.
func (p *PCSM) Start(ctx context.Context, options *StartOptions) error {
	err := p.lockAfterRun(ctx, false)
	if err != nil {
		return err
	}
	defer p.lock.Unlock()

	switch p.state {
	case StateRunning, StatePausing, StateFinalizing:
		err := errors.New("already running")
		log.New("pcsm:start").Error(err, "")

		return err

	case StateFailed:
		// Allow a fresh /start (re-clone from scratch) only if the clone never
		// finished. A failure after the clone completed is a repl-phase failure,
		// recovered with resume --from-failure, so it is still rejected here.
		if p.clone != nil {
			cloneStatus := p.clone.Status()
			if cloneStatus.IsFinished() {
				err := errors.New("already running")
				log.New("pcsm:start").Error(err, "")

				return err
			}
		}

	case StatePaused:
		err := errors.New("paused")
		log.New("pcsm:start").Error(err, "")

		return err
	}

	if options == nil {
		options = &StartOptions{}
	}

	parent, err := p.executionParent(ctx)
	if err != nil {
		return err
	}

	wc, err := config.ParseTargetWriteConcern(options.TargetWriteConcern)
	if err != nil {
		return errors.Wrap(err, "start target write concern")
	}
	cloneOptions := options.Clone
	cloneOptions.WriteConcern = wc
	replOptions := options.Repl
	replOptions.WriteConcern = wc

	execCtx, execution, err := p.admitExecution(parent, &p.runExec)
	if err != nil {
		return err
	}

	p.err = nil
	p.targetWriteConcern = fmt.Sprint(wc.W)

	p.nsInclude = options.IncludeNamespaces
	p.nsExclude = options.ExcludeNamespaces
	p.nsFilter = sel.MakeFilter(p.nsInclude, p.nsExclude)
	p.pauseOnInitialSync = options.PauseOnInitialSync
	// Requested, before NewRepl resolves auto values in its copy.
	p.cloneOptions = options.Clone
	p.replOptions = options.Repl
	p.catalog = catalog.NewCatalog(p.source, p.target, p.sourceVer)
	p.clone = clone.NewClone(p.source, p.target, p.catalog, p.nsFilter, &cloneOptions, p.targetIsSharded)
	p.repl = repl.NewRepl(
		p.source, p.target, p.catalog, p.nsFilter, &replOptions,
		p.sourceVer, p.sourceIsSharded, p.targetIsSharded,
	)
	previousUsersAndRoles := p.usersAndRoles
	p.usersAndRolesOptions = nil
	p.usersAndRoles = nil
	if options.SyncUsersAndRoles {
		usersAndRolesOptions := options.UsersAndRoles
		p.usersAndRolesOptions = &usersAndRolesOptions
		p.usersAndRoles = authsync.New(p.source, p.target, p.targetIsSharded, usersAndRolesOptions)
		// The users and roles a previous run synced are still on the target:
		// they stay PCSM's to update and drop.
		if previousUsersAndRoles != nil {
			p.usersAndRoles.Recover(previousUsersAndRoles.Checkpoint())
		}
	}
	p.finalizeStatus = nil
	p.state = StateRunning

	p.startRun(execCtx, execution)

	// Persist idle->running immediately: a crash before the first periodic
	// checkpoint would otherwise leave no recovery data to resume from.
	go p.onStateChanged(StateRunning)

	return nil
}

// lockAfterRun returns with p.lock held on success. A stopped run may still be
// reporting failure or exiting its monitors; let it finish before validating
// the next transition. A recorded component failure also joins here, even
// before run publishes its final state. Healthy active states are rejected by
// the caller. Resume and Recover join a pending pause; Start rejects it without
// waiting because it admits none of the states that pause can settle into.
func (p *PCSM) lockAfterRun(ctx context.Context, joinPause bool) error {
	p.lock.Lock()

	for p.runDone != nil {
		if p.state == StateFinalizing || (p.state == StatePausing && !joinPause) ||
			(p.state == StateRunning && p.clone.Status().Err == nil && p.repl.Status().Err == nil) {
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
			return errors.Wrap(ctx.Err(), "wait for previous run")
		case <-done:
		}

		p.lock.Lock()
		// Another caller may have started a run while the lock was released.
	}

	return nil
}

// executionParent returns the context new work derives from: the epoch
// carried by ctx when there is one, otherwise the lifecycle context. A
// canceled epoch is refused with ErrNotActive, before any state changes.
func (p *PCSM) executionParent(ctx context.Context) (context.Context, error) {
	epoch, ok := ctx.Value(epochKey{}).(context.Context)
	if !ok || epoch == nil {
		return p.lifecycleCtx, nil
	}

	if epoch.Err() != nil {
		return nil, ErrNotActive
	}

	return epoch, nil
}

// admitExecution checks the epoch and publishes ownership atomically with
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
// The caller holds p.lock and has joined any previous run through lockAfterRun.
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
			log.New("pcsm").Info("Cluster Replication paused")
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

// notifyStateChanged invokes the state-change callback the way every
// transition does, for a caller that does not hold p.lock.
func (p *PCSM) notifyStateChanged(state State) {
	p.lock.Lock()
	f := p.onStateChanged
	p.lock.Unlock()

	go f(state)
}

// Stop ends the work of a pipeline whose ACTIVE tenure is over: it cancels
// the current run and finalizer and joins them. The state is left as it was
// and nothing is persisted; the pipeline is discarded afterwards, and the next
// tenure restores a new one from the checkpoint. Lifecycle requests of the
// ended tenure are refused by their epoch.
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

func (p *PCSM) setFailed(err error) {
	p.lock.Lock()
	p.state = StateFailed
	p.err = err
	go p.onStateChanged(StateFailed)
	p.lock.Unlock()

	log.New("pcsm").Error(err, "Cluster Replication has failed")
}

// run executes the cluster replication.
func (p *PCSM) run(ctx context.Context) {
	ctx, cancel := context.WithCancel(ctx)
	var monitors sync.WaitGroup
	defer func() {
		cancel()
		monitors.Wait()
	}()

	lg := log.New("pcsm")

	lg.Info("Starting Cluster Replication")

	if !p.startUsersAndRolesSync(ctx, &monitors) {
		return
	}

	cloneStatus, ok := p.runClone(ctx)
	if !ok {
		return
	}

	replStatus := p.repl.Status()
	if !p.startRepl(ctx, &replStatus, &cloneStatus) {
		return
	}

	if replStatus.LastReplicatedOpTime.Before(cloneStatus.FinishTS) {
		monitors.Go(func() { p.monitorInitialSync(ctx) })
	}
	monitors.Go(func() { p.monitorLagTime(ctx) })

	<-p.repl.Done()

	replStatus = p.repl.Status()
	if replStatus.Err != nil {
		p.setFailed(errors.Wrap(replStatus.Err, "change replication"))
	}
}

// startUsersAndRolesSync starts the users and roles sync of a run that has
// it, and reports whether the run may continue. Before a new clone, the first
// pass runs here and its failure fails the run: missing privileges show up
// at once, not after the clone. A resumed or restored run starts it in the
// background like every later pass, whose errors are reported in the status
// and retried. The passes stop with the run.
func (p *PCSM) startUsersAndRolesSync(ctx context.Context, monitors *sync.WaitGroup) bool {
	syncer := p.usersAndRoles
	if syncer == nil {
		return true
	}

	immediate := true

	cloneStatus := p.clone.Status()
	if !cloneStatus.IsFinished() {
		log.New("pcsm").Info("Syncing users and roles")

		err := mdb.RunWithRetry(ctx, syncer.Sync, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)
		if err != nil {
			if ctx.Err() == nil {
				p.setFailed(errors.Wrap(err, "sync users and roles"))
			}

			return false
		}

		immediate = false
	}

	monitors.Go(func() { syncer.Run(ctx, immediate) })

	return true
}

// runClone runs the initial clone when it has not finished and reports
// whether replication may start. A clone ended by the cancellation of the
// tenure is not a failure: the pipeline is discarded with the tenure.
func (p *PCSM) runClone(ctx context.Context) (clone.Status, bool) {
	cloneStatus := p.clone.Status()
	if cloneStatus.IsFinished() {
		return cloneStatus, true
	}

	err := p.clone.Start(ctx)
	if err != nil {
		p.setFailed(errors.Wrap(err, "start clone"))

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

	// Persist the completed clone before replication starts, so a restore in
	// the next tenure never takes it for an interrupted one.
	p.notifyStateChanged(StateRunning)

	return cloneStatus, true
}

// startRepl starts or resumes change replication and reports whether it is
// running. A failure while the execution is being canceled is the end of the
// tenure, not a pipeline failure.
func (p *PCSM) startRepl(ctx context.Context, replStatus *repl.Status, cloneStatus *clone.Status) bool {
	var err error
	if replStatus.IsStarted() {
		err = errors.Wrap(p.repl.Resume(ctx), "resume change replication")
	} else {
		err = errors.Wrap(p.repl.Start(ctx, cloneStatus.StartTS), "start change replication")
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

	if replStatus.LastReplicatedOpTime.After(cloneStatus.FinishTS) {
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
		if replStatus.LastReplicatedOpTime.After(cloneStatus.FinishTS) {
			elapsed := time.Since(replStatus.StartTime)
			lg.With(log.Elapsed(elapsed)).
				Infof("Clone event backlog processed in %s", elapsed.Round(time.Second))
			elapsed = time.Since(cloneStatus.StartTime)
			lg.With(log.Elapsed(elapsed)).
				Infof("Initial Sync completed in %s", elapsed.Round(time.Second))

			p.pauseOnInitialSyncOnce(ctx, lg)

			return
		}

		lagTime := max(int64(cloneStatus.FinishTS.T)-int64(replStatus.LastReplicatedOpTime.T), 0)
		metrics.SetInitialSyncLagTimeSeconds(uint32(min(lagTime, math.MaxUint32))) //nolint:gosec

		now := time.Now()
		if now.Sub(lastPrintAt) >= config.InitialSyncCheckInterval {
			lg.Debugf("Remaining logical seconds until Initial Sync completed: %d", lagTime)
			lastPrintAt = now
		}
	}
}

// pauseOnInitialSyncOnce pauses a run started with pauseOnInitialSync. The
// flag is cleared with the pause, under one lock, so the checkpoint of the
// pause records it as done: a restored run can find the initial sync
// incomplete again, since ticks don't move the resume checkpoint, and must not
// pause twice.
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

	log.New("pcsm").Info("Cluster Replication pause accepted")
}

func (p *PCSM) monitorLagTime(ctx context.Context) {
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
		timeDiff := max(int64(sourceTS.T)-int64(replStatus.LastReplicatedOpTime.T), 0)
		if timeDiff == 1 && replStatus.LastReplicatedOpTime.I == 1 {
			timeDiff = 0 // likely the oplog note from [Repl]. can approximate the 1 increment.
		}

		lagTime := uint32(min(timeDiff, math.MaxUint32)) //nolint:gosec
		metrics.SetLagTimeSeconds(lagTime)

		now := time.Now()
		if now.Sub(lastPrintAt) >= config.PrintLagTimeInterval {
			lg.Infof("Lag Time: %d", lagTime)
			lastPrintAt = now
		}
	}
}

// Pause accepts a request to pause replication. StatePaused is published only
// after the execution and its monitors have stopped.
func (p *PCSM) Pause(ctx context.Context) error {
	p.lock.Lock()
	defer p.lock.Unlock()

	err := p.doPause(ctx)
	if err != nil {
		log.New("pcsm").Error(err, "Pause Cluster Replication")

		return err
	}

	log.New("pcsm").Info("Cluster Replication pause accepted")

	return nil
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

		return errors.Wrap(err, "pause replication")
	}

	go p.onStateChanged(StatePausing)

	return nil
}

type ResumeOptions struct {
	ResumeFromFailure bool
}

// Resume resumes the replication process.
func (p *PCSM) Resume(ctx context.Context, options ResumeOptions) error {
	err := p.lockAfterRun(ctx, true)
	if err != nil {
		return err
	}
	defer p.lock.Unlock()

	if p.state != StatePaused && (p.state != StateFailed || !options.ResumeFromFailure) {
		return errors.New("cannot resume: not paused or not resuming from failure")
	}

	parent, err := p.executionParent(ctx)
	if err != nil {
		return err
	}

	err = p.doResume(parent, options.ResumeFromFailure)
	if err != nil {
		log.New("pcsm").Error(err, "Resume Cluster Replication")

		return err
	}

	log.New("pcsm").Info("Cluster Replication resumed")

	return nil
}

func (p *PCSM) doResume(parent context.Context, fromFailure bool) error {
	replStatus := p.repl.Status()

	if !replStatus.IsStarted() && !fromFailure {
		return errors.New("cannot resume: replication is not started or not resuming from failure")
	}

	if !replStatus.IsPaused() && fromFailure {
		return errors.New("cannot resume: replication is not paused or not resuming from failure")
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

// Finalize finalizes the replication process.
func (p *PCSM) Finalize(ctx context.Context) error {
	parent, err := p.executionParent(ctx)
	if err != nil {
		return err
	}

	p.lock.Lock()
	defer p.lock.Unlock()

	if p.finalizeActive {
		return errors.New("finalization is already in progress")
	}
	if p.state == StateIdle {
		return errors.New("clone is not completed")
	}

	// A recovered "finalizing" pipeline passed these checks in the tenure
	// that started it; only catalog finalization is left to run again.
	if p.state != StateFinalizing {
		status := &Status{
			State: p.state, Error: p.err,
			Clone: p.clone.Status(), Repl: p.repl.Status(),
		}
		status.InitialSyncCompleted = status.Repl.IsStarted() &&
			status.Repl.LastReplicatedOpTime.After(status.Clone.FinishTS)
		err = checkFinalizePreconditions(status)
		if err != nil {
			return err
		}
	}

	if p.state == StateRunning {
		replStatus := p.repl.Status()
		if !replStatus.Pausing && replStatus.Err == nil {
			err = p.doPause(ctx)
			// Failure can start draining between the status read and Pause.
			// Join below rather than hide its cause behind a pause rejection.
			if err != nil && p.repl.Status().Err == nil {
				return err
			}
		}
	}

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

	// The drain may have ended because the epoch was canceled: an instance
	// that lost the lease meanwhile must not start catalog work.
	if parent.Err() != nil {
		return ErrNotActive
	}
	if ctx.Err() != nil {
		return errors.Wrap(ctx.Err(), "wait for pause before finalization")
	}
	if p.runDone != done || p.repl != rpl {
		return errors.New("cannot finalize: replication execution changed")
	}
	if p.finalizeActive || p.finalizeStatus != finalizeStatus {
		return errors.New("finalization is already in progress or has completed")
	}
	if p.state == StateFailed {
		return errors.Wrap(p.err, "failed state")
	}

	err = p.repl.Status().Err
	if err != nil {
		// no need to set the PCSM failed status here.
		// [PCSM.setFailed] is called in [PCSM.run].
		return errors.Wrap(err, "post-pause change replication")
	}
	if p.state != StatePaused && p.state != StateFinalizing && p.state != StateFinalized {
		return errors.Errorf("cannot finalize: invalid PCSM state %s", p.state)
	}

	lg := log.New("finalize")
	if p.state == StateFinalizing {
		lg.Info("Resuming Finalization")
	} else {
		lg.Info("Starting Finalization")
	}

	return p.startFinalize(parent, lg)
}

// checkFinalizePreconditions reports why the pipeline cannot start finalization.
func checkFinalizePreconditions(status *Status) error {
	if status.State == StateFailed {
		return errors.Wrap(status.Error, "failed state")
	}

	if !status.Clone.IsFinished() {
		return errors.New("clone is not completed")
	}

	if !status.Repl.IsStarted() {
		return errors.New("change replication is not started")
	}

	if !status.InitialSyncCompleted {
		return errors.New("initial sync is not completed")
	}

	return nil
}

// startFinalize launches catalog finalization on an execution derived from
// parent. The caller must hold p.lock. A finalizer ended by cancellation did
// not finish: Completed stays false and the state stays finalizing, so an
// explicit /finalize after a promotion runs it again.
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

	usersAndRoles := p.usersAndRoles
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

		if usersAndRoles != nil {
			// The last pass picks up changes made since replication paused.
			// Its error is reported in the users and roles status and does
			// not stop the catalog finalization.
			_ = usersAndRoles.Sync(execCtx)
		}

		unsuccessful := finalizer.Finalize(execCtx)

		p.lock.Lock()
		if execCtx.Err() != nil {
			p.finalizeActive = false
			p.lock.Unlock()

			lg.Warn("Finalization interrupted; reissue /finalize once ACTIVE")

			return
		}

		p.finalizeStatus.UnsuccessfulIndexes = unsuccessful
		p.finalizeStatus.CompletedAt = time.Now()
		p.finalizeStatus.Completed = true
		p.finalizeActive = false
		p.state = StateFinalized
		startedAt := p.finalizeStatus.StartedAt
		p.lock.Unlock()

		lg.With(log.Elapsed(time.Since(startedAt))).
			Info("Finalization is completed")

		go p.onStateChanged(StateFinalized)
	}()

	lg.Info("Finalizing")

	go p.onStateChanged(StateFinalizing)

	return nil
}
