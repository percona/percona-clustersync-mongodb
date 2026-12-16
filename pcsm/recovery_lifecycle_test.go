package pcsm //nolint:testpackage // Drives the unexported run/monitor lifecycle directly.

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/pcsm/clone"
	"github.com/percona/percona-clustersync-mongodb/pcsm/repl"
)

type drainingReplicator struct {
	mockReplicator

	resumed         atomic.Bool
	pausing         atomic.Bool
	settled         atomic.Bool
	tailCaptured    atomic.Bool
	failureReported atomic.Bool
	lastOp          atomic.Uint32
	doneObserved    chan struct{}
	observeDone     sync.Once
	tailObserved    chan struct{}
	releaseTail     chan struct{}
	drainError      error
	failOnPause     bool
}

func (r *drainingReplicator) Resume(ctx context.Context, cloneFinishTS bson.Timestamp) error {
	r.resumed.Store(true)

	return r.mockReplicator.Resume(ctx, cloneFinishTS)
}

func (r *drainingReplicator) Pause(context.Context) error {
	if r.failOnPause {
		r.failureReported.Store(true)
	}
	if r.failureReported.Load() {
		r.pausing.Store(true)

		return errors.New("already pausing")
	}
	r.pausing.Store(true)

	return nil
}

func (r *drainingReplicator) Done() <-chan struct{} {
	r.observeDone.Do(func() { close(r.doneObserved) })

	return r.doneCh
}

func (r *drainingReplicator) Status() repl.Status {
	status := repl.Status{
		StartTime:            time.Unix(1, 0),
		LastReplicatedOpTime: bson.Timestamp{T: max(1, r.lastOp.Load())},
		Pausing:              r.pausing.Load(),
	}
	if r.failureReported.Load() {
		status.Err = r.drainError
	}
	if r.settled.Load() {
		status.PauseTime = time.Unix(2, 0)
		status.Err = r.drainError
		if r.tailCaptured.CompareAndSwap(false, true) {
			close(r.tailObserved)
			<-r.releaseTail
		}
	}

	return status
}

func TestRecoverIsNotOverwrittenByPreviousRun(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		// Given: the tenure's end drained the replicator, but PCSM.run is still exiting.
		p, _, release := pausedPipelineWithExitingRun(t, finishedLifecycleCloner())
		defer release()

		// When: recovery is requested before the old execution returns.
		data, err := bson.Marshal(checkpoint{State: StatePaused})
		require.NoError(t, err)
		recovered := make(chan error, 1)
		go func() { recovered <- p.Recover(t.Context(), data) }()
		synctest.Wait()
		select {
		case early := <-recovered:
			t.Fatalf("recovery returned before the previous execution exited: %v", early)
		default:
		}

		release()
		require.NoError(t, <-recovered)
		synctest.Wait()

		// Then: the old execution's error cannot overwrite the recovered state.
		p.lock.Lock()
		defer p.lock.Unlock()
		require.Equal(t, State(StatePaused), p.state)
		require.NoError(t, p.err)
	})
}

func TestRecoverCancellationPreservesPreviousRun(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		// Given: the old execution still owns the paused pipeline.
		p, old, release := pausedPipelineWithExitingRun(t, finishedLifecycleCloner())
		defer release()
		data, err := bson.Marshal(checkpoint{State: StatePaused})
		require.NoError(t, err)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		recovered := make(chan error, 1)
		go func() { recovered <- p.Recover(ctx, data) }()
		synctest.Wait()

		// When: recovery is canceled while joining the old execution.
		cancel()
		require.ErrorIs(t, <-recovered, context.Canceled)

		// Then: cancellation neither replaces components nor abandons ownership.
		p.lock.Lock()
		require.Same(t, old, p.repl)
		require.Equal(t, State(StatePausing), p.state)
		p.lock.Unlock()
		release()
		synctest.Wait()
		p.lock.Lock()
		require.Equal(t, State(StateFailed), p.state)
		require.ErrorIs(t, p.err, old.drainError)
		p.lock.Unlock()
		require.NoError(t, p.Recover(t.Context(), data))
	})
}

func TestResumeRechecksFailureAfterPreviousRun(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		// Given: the paused pipeline has an unreported drain error.
		p, old, release := pausedPipelineWithExitingRun(t, finishedLifecycleCloner())
		defer release()

		// When: an ordinary resume overlaps the old execution's failure reporting.
		resumed := make(chan error, 1)
		go func() { resumed <- p.Resume(t.Context(), ResumeOptions{}) }()
		synctest.Wait()
		select {
		case early := <-resumed:
			t.Fatalf("resume returned before the previous execution exited: %v", early)
		default:
		}
		release()

		// Then: resume must validate the settled state, not clear the old error.
		require.ErrorContains(t, <-resumed, "cannot resume")
		p.lock.Lock()
		defer p.lock.Unlock()
		require.Equal(t, State(StateFailed), p.state)
		require.ErrorIs(t, p.err, old.drainError)
	})
}

type exitingMonitorCloner struct {
	mockCloner

	repl     *drainingReplicator
	gated    atomic.Bool
	observed chan struct{}
	release  chan struct{}
}

func (c *exitingMonitorCloner) attachRepl(r *drainingReplicator) { c.repl = r }

func (c *exitingMonitorCloner) Status() clone.Status {
	// Only monitorInitialSync reads the clone status after change replication
	// has resumed; every other reader runs before. Gate on that event, not on
	// how many readers came first.
	if c.repl != nil && c.repl.resumed.Load() && c.gated.CompareAndSwap(false, true) {
		close(c.observed)
		<-c.release
	}

	return c.status
}

func TestRecoverJoinsPreviousRunMonitors(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		// Given: the initial-sync monitor still holds the old component.
		cln := &exitingMonitorCloner{
			observed: make(chan struct{}),
			release:  make(chan struct{}),
		}
		cln.status = finishedLifecycleCloner().status
		cln.status.FinishTS = bson.Timestamp{T: 2}
		releaseMonitor := sync.OnceFunc(func() { close(cln.release) })
		defer releaseMonitor()
		p, _, releaseRun := pausedPipelineWithExitingRun(t, cln)
		defer releaseRun()
		<-cln.observed
		releaseRun()
		synctest.Wait()

		// When: run has reported its error, but its monitor has not exited.
		data, err := bson.Marshal(checkpoint{State: StatePaused})
		require.NoError(t, err)
		recovered := make(chan error, 1)
		go func() { recovered <- p.Recover(t.Context(), data) }()
		synctest.Wait()
		select {
		case early := <-recovered:
			t.Fatalf("recovery returned before the previous monitor exited: %v", early)
		default:
		}

		// Then: replacement waits for the monitor as well as run.
		releaseMonitor()
		require.NoError(t, <-recovered)
		p.lock.Lock()
		defer p.lock.Unlock()
		require.Equal(t, State(StatePaused), p.state)
		require.NoError(t, p.err)
		require.NotSame(t, cln, p.clone)
	})
}

func finishedLifecycleCloner() *mockCloner {
	return &mockCloner{status: clone.Status{
		FinishTime: time.Unix(1, 0), FinishTS: bson.Timestamp{T: 1},
	}}
}

func pausedPipelineWithExitingRun(t *testing.T, cln Cloner) (*PCSM, *drainingReplicator, func()) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	runCtx, stopRun := context.WithCancel(ctx)
	t.Cleanup(stopRun)
	old := &drainingReplicator{
		doneObserved: make(chan struct{}),
		tailObserved: make(chan struct{}),
		releaseTail:  make(chan struct{}),
		drainError:   errors.New("previous execution failed during drain"),
	}
	old.doneCh = make(chan struct{})
	release := sync.OnceFunc(func() { close(old.releaseTail) })
	t.Cleanup(release)
	p := &PCSM{
		lifecycleCtx:   runCtx,
		state:          StatePaused,
		clone:          cln,
		repl:           old,
		onStateChanged: func(State) {},
	}
	if rc, ok := cln.(interface{ attachRepl(r *drainingReplicator) }); ok {
		rc.attachRepl(old)
	}
	require.NoError(t, p.Resume(ctx, ResumeOptions{}))
	await := func(signal <-chan struct{}) {
		t.Helper()
		select {
		case <-signal:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	await(old.doneObserved)
	require.NoError(t, p.Pause(ctx))
	stopRun()
	old.pausing.Store(false)
	old.settled.Store(true)
	close(old.doneCh)
	await(old.tailObserved)

	return p, old, release
}
