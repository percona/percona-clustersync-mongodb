package pcsm //nolint:testpackage // Exercises unexported recovered lifecycle state directly.

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/pcsm/clone"
	"github.com/percona/percona-clustersync-mongodb/sel"
	"github.com/percona/percona-clustersync-mongodb/util"
)

const finalizeProbeTimeout = 5 * time.Second

// The normal StateRunning path still waits for a replicator that has run and
// closed Done before starting catalog finalization.
func TestFinalizeCompletesWhenReplicatorHasRun(t *testing.T) {
	t.Parallel()

	p := recoveredFinalizingPipeline(t.Context(), t)
	p.state = StateRunning
	repl := p.repl.(*mockReplicator) //nolint:forcetypeassert // fixture-owned type
	repl.pauseTime = time.Time{}
	repl.pauseCalled = make(chan struct{}, 1)
	repl.doneCalled = make(chan struct{}, 1)
	done := startRunning(t.Context(), t, p)

	finalized := make(chan error, 1)
	go func() { finalized <- p.Finalize(t.Context()) }()

	select {
	case <-repl.pauseCalled:
	case <-time.After(finalizeProbeTimeout):
		require.FailNow(t, "Finalize did not pause a running replicator")
	}

	select {
	case <-repl.doneCalled:
	case <-time.After(finalizeProbeTimeout):
		require.FailNow(t, "Finalize did not wait for the running replicator's Done channel")
	}

	close(repl.doneCh)

	select {
	case err := <-finalized:
		require.NoError(t, err)
	case <-time.After(finalizeProbeTimeout):
		require.FailNow(t, "Finalize did not return even though the replicator had finished")
	}
	awaitEvent(t.Context(), t, done, "run did not finish before finalization")
}

// A recovered "finalizing" pipeline skips checkFinalizePreconditions: it
// passed them before the previous ACTIVE was lost. The unfinished clone and
// never-started replicator below cannot occur in a real finalizing
// checkpoint; they are there so that re-running the checks would fail.
func TestFinalizeAfterFailoverSkipsCompletedPreconditions(t *testing.T) {
	t.Parallel()

	p := recoveredFinalizingPipeline(t.Context(), t)
	p.clone = &mockCloner{}
	p.repl = &mockReplicator{doneCh: make(chan struct{})}

	finalized := make(chan error, 1)
	go func() { finalized <- p.Finalize(t.Context()) }()

	select {
	case err := <-finalized:
		require.NoError(t, err)
	case <-time.After(finalizeProbeTimeout):
		require.FailNow(t, "Finalize did not resume after a PCSM failover")
	}
}

// Finalization is not resumed automatically on a PCSM failover, so re-issuing
// finalize is the recovery action from a restored "finalizing" state.
func TestFinalizeAfterFailoverTerminates(t *testing.T) {
	t.Parallel()

	p := recoveredFinalizingPipeline(t.Context(), t)

	finalized := make(chan error, 1)
	go func() { finalized <- p.Finalize(t.Context()) }()

	select {
	case err := <-finalized:
		require.NoError(t, err)
	case <-time.After(finalizeProbeTimeout):
		require.FailNow(t, "Finalize never returned: it blocks on <-repl.Done() for a "+
			"replicator that was recovered but never run, so that channel can "+
			"never close and an instance that became ACTIVE cannot leave 'finalizing'")
	}
}

func TestFinalizeAfterFailoverFromPausedTerminates(t *testing.T) {
	t.Parallel()

	p := recoveredFinalizingPipeline(t.Context(), t)
	p.state = StatePaused

	finalized := make(chan error, 1)
	go func() { finalized <- p.Finalize(t.Context()) }()

	select {
	case err := <-finalized:
		require.NoError(t, err)
	case <-time.After(finalizeProbeTimeout):
		require.FailNow(t, "Finalize did not return for a recovered paused replicator")
	}

	reported := make(chan *Status, 1)
	go func() { reported <- p.Status(t.Context()) }()

	select {
	case status := <-reported:
		require.Contains(t, []State{StateFinalizing, StateFinalized}, status.State)
	case <-time.After(finalizeProbeTimeout):
		require.FailNow(t, "Status did not return after finalizing a recovered paused pipeline")
	}
}

func TestFinalizeAgainAfterRecoveredFinalizationTerminates(t *testing.T) {
	t.Parallel()

	p := recoveredFinalizingPipeline(t.Context(), t)
	finalizedState := make(chan struct{}, 2)
	p.SetOnStateChanged(func(state State) {
		if state == StateFinalized {
			finalizedState <- struct{}{}
		}
	})

	firstFinalize := make(chan error, 1)
	go func() { firstFinalize <- p.Finalize(t.Context()) }()

	select {
	case err := <-firstFinalize:
		require.NoError(t, err)
	case <-time.After(finalizeProbeTimeout):
		require.FailNow(t, "first Finalize did not return after a PCSM failover")
	}

	select {
	case <-finalizedState:
	case <-time.After(finalizeProbeTimeout):
		require.FailNow(t, "recovered finalization did not report StateFinalized")
	}

	secondFinalize := make(chan error, 1)
	go func() { secondFinalize <- p.Finalize(t.Context()) }()

	select {
	case err := <-secondFinalize:
		require.NoError(t, err)
	case <-time.After(finalizeProbeTimeout):
		require.FailNow(t, "second Finalize did not return after recovered finalization completed")
	}

	reported := make(chan *Status, 1)
	go func() { reported <- p.Status(t.Context()) }()

	select {
	case status := <-reported:
		require.Contains(t, []State{StateFinalizing, StateFinalized}, status.State)
	case <-time.After(finalizeProbeTimeout):
		require.FailNow(t, "Status did not return after second Finalize")
	}
}

// Re-issued finalize must return before status is queried. The empty catalog
// can finish immediately, so either finalizing or finalized is valid here.
func TestStatusReportsResumedFinalizeAfterFailover(t *testing.T) {
	t.Parallel()

	p := recoveredFinalizingPipeline(t.Context(), t)

	finalized := make(chan error, 1)
	go func() {
		finalized <- p.Finalize(t.Context())
	}()

	select {
	case err := <-finalized:
		require.NoError(t, err)
	case <-time.After(finalizeProbeTimeout):
		require.FailNow(t, "Finalize did not return after a PCSM failover")
	}

	reported := make(chan *Status, 1)
	go func() { reported <- p.Status(t.Context()) }()

	select {
	case status := <-reported:
		require.Contains(t, []State{StateFinalizing, StateFinalized}, status.State)
		require.NotNil(t, status.FinalizeStatus)
	case <-time.After(finalizeProbeTimeout):
		require.FailNow(t, "Status did not return after resumed finalization")
	}
}

// blockingCatalogFinalizer stands in for the catalog: it reports entry, then
// holds Finalize open until released or canceled.
type blockingCatalogFinalizer struct {
	entered chan struct{}
	release chan struct{}
}

func (f *blockingCatalogFinalizer) Finalize(ctx context.Context) ([]catalog.UnsuccessfulIndex, error) {
	select {
	case f.entered <- struct{}{}:
	case <-ctx.Done():
		return nil, nil
	}

	select {
	case <-f.release:
	case <-ctx.Done():
	}

	return nil, nil
}

// startFinalize must set finalizeActive before its goroutine runs, so that a
// second /finalize is rejected for as long as catalog finalization is live.
func TestStartFinalizeMarksFinalizerActiveWhileCatalogFinalizeRuns(t *testing.T) {
	t.Parallel()

	p := recoveredFinalizingPipeline(t.Context(), t)
	finalizer := &blockingCatalogFinalizer{
		entered: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	p.finalizer = finalizer

	firstFinalize := make(chan error, 1)
	go func() { firstFinalize <- p.Finalize(t.Context()) }()

	select {
	case err := <-firstFinalize:
		require.NoError(t, err)
	case <-time.After(finalizeProbeTimeout):
		require.FailNow(t, "Finalize did not launch catalog finalization")
	}

	select {
	case <-finalizer.entered:
	case <-time.After(finalizeProbeTimeout):
		require.FailNow(t, "catalog finalizer did not start")
	}

	secondFinalize := make(chan error, 1)
	go func() { secondFinalize <- p.Finalize(t.Context()) }()

	select {
	case err := <-secondFinalize:
		require.EqualError(t, err, "finalization is already in progress")
	case <-time.After(finalizeProbeTimeout):
		require.FailNow(t, "second Finalize did not return while the catalog finalizer was running")
	}

	reported := make(chan *Status, 1)
	go func() { reported <- p.Status(t.Context()) }()

	select {
	case status := <-reported:
		require.Equal(t, State(StateFinalizing), status.State)
		require.NotNil(t, status.FinalizeStatus)
	case <-time.After(finalizeProbeTimeout):
		require.FailNow(t, "Status did not return while the catalog finalizer was running")
	}

	close(finalizer.release)
}

func TestFinalizeRejectsSecondCallWhileFinalizerActive(t *testing.T) {
	t.Parallel()

	p := recoveredFinalizingPipeline(t.Context(), t)
	p.finalizeStatus = &FinalizeStatus{StartedAt: time.Now()}
	// startFinalize is the only production writer of this process-local flag.
	// Set it directly to hold the active window without racing the empty catalog.
	p.finalizeActive = true

	finalized := make(chan error, 1)
	go func() { finalized <- p.Finalize(t.Context()) }()

	select {
	case err := <-finalized:
		require.EqualError(t, err, "finalization is already in progress")
	case <-time.After(finalizeProbeTimeout):
		require.FailNow(t, "second Finalize did not return while finalizer was active")
	}

	reported := make(chan *Status, 1)
	go func() { reported <- p.Status(t.Context()) }()

	select {
	case status := <-reported:
		require.Equal(t, State(StateFinalizing), status.State)
		require.NotNil(t, status.FinalizeStatus)
	case <-time.After(finalizeProbeTimeout):
		require.FailNow(t, "Status did not return while finalizer was active")
	}
}

// The error text of a checkpoint is optional: a failed pipeline restored
// without it must be refused, not reported as finalized.
func TestFinalizeRefusesFailedStateWithoutErrorText(t *testing.T) {
	t.Parallel()

	p := recoveredFinalizingPipeline(t.Context(), t)
	p.state = StateFailed

	require.EqualError(t, p.Finalize(t.Context()), "failed state")
	require.EqualValues(t, StateFailed, p.state)
	require.Nil(t, p.finalizeStatus)
}

// The state is checked again after the join: the execution can have failed
// meanwhile.
func TestFinalizeRefusesFailureWithoutErrorTextDuringJoin(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		p := recoveredFinalizingPipeline(t.Context(), t)
		p.state = StatePaused
		done := make(chan struct{})
		p.runDone = done

		finalized := make(chan error, 1)
		go func() { finalized <- p.Finalize(t.Context()) }()
		synctest.Wait()
		require.Empty(t, finalized, "Finalize did not wait for the execution")

		p.lock.Lock()
		p.state = StateFailed
		p.lock.Unlock()
		close(done)

		require.EqualError(t, <-finalized, "failed state")
		require.EqualValues(t, StateFailed, p.state)
		require.Nil(t, p.finalizeStatus)
	})
}

// recoveredFinalizingPipeline reproduces the state HA standby is left in
// after becoming ACTIVE while the previous ACTIVE was finalizing.
//
// Recover restores StateFinalizing and rebuilds a replicator with an open
// Done channel, but it does not restore an in-process finalizer goroutine.
// The empty catalog lets resumed finalization complete without MongoDB clients.
func recoveredFinalizingPipeline(ctx context.Context, t *testing.T) *PCSM {
	t.Helper()

	return &PCSM{
		lifecycleCtx: t.Context(),
		source:       unreachableSource(ctx, t),
		state:        StateFinalizing,
		catalog:      catalog.NewCatalog(nil, nil, mdb.ServerVersion{}, catalog.CollisionFailDatabases, sel.Resolver{}),
		clone: &mockCloner{status: clone.Status{
			StartTime:  time.Unix(1, 0),
			FinishTime: time.Unix(2, 0),
			FinishTS:   bson.Timestamp{T: 1},
		}},
		repl: &mockReplicator{
			doneCh:     make(chan struct{}),
			startTime:  time.Unix(1, 0),
			pauseTime:  time.Unix(2, 0),
			lastOpTime: bson.Timestamp{T: 100},
		},
		onStateChanged: func(State) {},
	}
}

// unreachableSource returns a client that fails server selection immediately.
// Tests need StateFinalizing, so client is supplied and status treats the lookup
// failure as "source cluster is lost" and carries on.
func unreachableSource(ctx context.Context, t *testing.T) *mongo.Client {
	t.Helper()

	client, err := mongo.Connect(options.Client().
		ApplyURI("mongodb://127.0.0.1:1").
		SetServerSelectionTimeout(10 * time.Millisecond).
		SetConnectTimeout(10 * time.Millisecond))
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, util.CtxWithTimeout(context.WithoutCancel(ctx), finalizeProbeTimeout, client.Disconnect))
	})

	return client
}
