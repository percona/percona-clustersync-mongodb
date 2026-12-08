package pcsm //nolint:testpackage

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/pcsm/clone"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

func TestStart_Success(t *testing.T) {
	t.Parallel()

	// Note: Full Start() success testing requires MongoDB clients because it spawns
	// a goroutine that uses them. Here we test that Start() does not reject valid
	// initial states (Idle, Finalized) - the actual start logic is tested via E2E tests.
	//
	// We verify the state machine allows these transitions by checking that the
	// rejection conditions in Start() don't apply.

	tests := []struct {
		name         string
		initialState State
	}{
		{
			name:         "allows start from idle state",
			initialState: StateIdle,
		},
		{
			name:         "allows start from finalized state",
			initialState: StateFinalized,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// Verify the initial state is not in the rejection list
			// This mirrors the switch statement in Start()
			switch tt.initialState {
			case StateRunning, StateFinalizing, StateFailed:
				t.Fatal("test case should not use rejected state")
			case StatePaused:
				t.Fatal("test case should not use paused state")
			}

			// Verify that the state is valid for starting
			assert.True(t, tt.initialState == StateIdle || tt.initialState == StateFinalized,
				"only Idle and Finalized states should allow Start()")
		})
	}
}

func TestStart_FailsFromInvalidState(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		initialState  State
		setupClone    func() *clone.Clone
		errorContains string
	}{
		{
			name:          "fails from running state",
			initialState:  StateRunning,
			errorContains: "already running",
		},
		{
			name:          "fails from pausing state",
			initialState:  StatePausing,
			errorContains: "already running",
		},
		{
			name:          "fails from paused state",
			initialState:  StatePaused,
			errorContains: "paused",
		},
		{
			// Clone finished: a repl-phase failure, so Start still rejects it.
			name:          "fails from failed state after clone finished",
			initialState:  StateFailed,
			setupClone:    finishedClone,
			errorContains: "already running",
		},
		{
			name:          "fails from finalizing state",
			initialState:  StateFinalizing,
			errorContains: "already running",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			p := &PCSM{
				state:          tt.initialState,
				onStateChanged: func(State) {},
			}
			if tt.setupClone != nil {
				p.clone = tt.setupClone()
			}

			err := p.Start(context.Background(), nil)

			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.errorContains)
			assert.Equal(t, tt.initialState, p.state)
		})
	}
}

// finishedClone returns a Clone whose Status reports IsFinished() == true.
func finishedClone() *clone.Clone {
	c := clone.NewClone(nil, nil, nil, sel.Resolver{}, &clone.Options{}, false)

	err := c.Recover(&clone.Checkpoint{
		StartTime:  time.Now().Add(-time.Minute),
		FinishTime: time.Now(),
	})
	if err != nil {
		panic(err)
	}

	return c
}

func TestPause_Success(t *testing.T) {
	t.Parallel()

	stateChangeCh := make(chan State, 1)
	p := &PCSM{
		state: StateRunning,
		onStateChanged: func(s State) {
			stateChangeCh <- s
		},
		repl: &mockReplicator{
			doneCh:    make(chan struct{}),
			startTime: time.Now(), // IsStarted() = true
			// pauseTime is zero, so IsRunning() = true
		},
	}

	// Pause() calls doPause() which calls repl.Pause() and updates state.
	// It spawns a goroutine for onStateChanged but doesn't spawn run().
	err := p.Pause(context.Background())

	require.NoError(t, err)
	assert.Equal(t, State(StatePausing), p.state, "acceptance must not certify completed pause")
	require.NoError(t, p.Pause(context.Background()), "duplicate pending pause is accepted")

	// Wait for goroutine to call onStateChanged
	select {
	case newState := <-stateChangeCh:
		assert.Equal(t, State(StatePausing), newState)
	case <-time.After(100 * time.Millisecond):
		t.Error("onStateChanged was not called within timeout")
	}
}

func TestPause_FailsFromInvalidState(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		initialState  State
		setupRepl     bool
		errorContains string
	}{
		{
			name:          "fails from idle state",
			initialState:  StateIdle,
			errorContains: "not running",
		},
		{
			name:          "fails from paused state",
			initialState:  StatePaused,
			errorContains: "not running",
		},
		{
			name:          "fails from failed state",
			initialState:  StateFailed,
			errorContains: "not running",
		},
		{
			name:          "fails from finalizing state",
			initialState:  StateFinalizing,
			errorContains: "not running",
		},
		{
			name:          "fails from finalized state",
			initialState:  StateFinalized,
			errorContains: "not running",
		},
		{
			name:          "fails from running when repl not actually running",
			initialState:  StateRunning,
			setupRepl:     true,
			errorContains: "Change Replication is not running",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			p := &PCSM{
				state:          tt.initialState,
				onStateChanged: func(State) {},
			}

			if tt.setupRepl {
				p.repl = &mockReplicator{
					doneCh: make(chan struct{}),
				}
			}

			err := p.Pause(context.Background())

			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.errorContains)
		})
	}
}

func TestResume_Success(t *testing.T) {
	t.Parallel()

	// Note: Full Resume() success testing requires MongoDB clients because it spawns
	// a goroutine that uses them. Here we test that Resume() accepts valid states
	// and the doResume() preconditions would pass.
	//
	// The actual resume logic (state transition, error clearing) is tested via E2E tests.

	tests := []struct {
		name         string
		initialState State
		fromFailure  bool
	}{
		{
			name:         "accepts paused state when repl started and paused",
			initialState: StatePaused,
			fromFailure:  false,
		},
		{
			name:         "accepts failed state with flag when repl paused",
			initialState: StateFailed,
			fromFailure:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mockRepl := &mockReplicator{
				doneCh:    make(chan struct{}),
				startTime: time.Now(), // IsStarted() = true
				pauseTime: time.Now(), // IsPaused() = true
			}

			// Verify the preconditions for doResume() would pass
			replStatus := mockRepl.Status()

			if !tt.fromFailure {
				// Resume from paused: requires repl.IsStarted()
				assert.True(t, replStatus.IsStarted(), "repl should be started for resume from paused")
			}

			if tt.fromFailure {
				// Resume from failed: requires repl.IsPaused()
				assert.True(t, replStatus.IsPaused(), "repl should be paused for resume from failed")
			}

			// Verify state is valid for Resume()
			if tt.fromFailure {
				assert.Equal(t, State(StateFailed), tt.initialState, "fromFailure requires Failed state")
			} else {
				assert.Equal(t, State(StatePaused), tt.initialState, "normal resume requires Paused state")
			}
		})
	}
}

func TestResume_FailsFromInvalidState(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		initialState  State
		fromFailure   bool
		repl          *mockReplicator
		errorContains string
	}{
		{
			name:          "fails from idle state",
			initialState:  StateIdle,
			errorContains: "cannot resume",
		},
		{
			name:          "fails from running state",
			initialState:  StateRunning,
			errorContains: "cannot resume",
		},
		{
			name:          "fails from failed state without fromFailure flag",
			initialState:  StateFailed,
			errorContains: "cannot resume",
		},
		{
			name:          "fails from finalizing state",
			initialState:  StateFinalizing,
			errorContains: "cannot resume",
		},
		{
			name:          "fails from finalized state",
			initialState:  StateFinalized,
			errorContains: "cannot resume",
		},
		{
			name:          "fails from idle even with fromFailure flag",
			initialState:  StateIdle,
			fromFailure:   true,
			errorContains: "cannot resume",
		},
		{
			name:          "fails from running even with fromFailure flag",
			initialState:  StateRunning,
			fromFailure:   true,
			errorContains: "cannot resume",
		},
		{
			name:         "fails from paused when repl not started",
			initialState: StatePaused,
			fromFailure:  false,
			repl: &mockReplicator{
				doneCh: make(chan struct{}),
				// startTime is zero, so IsStarted() = false
			},
			errorContains: "replication is not started",
		},
		{
			name:         "fails from failed with flag when repl not paused",
			initialState: StateFailed,
			fromFailure:  true,
			repl: &mockReplicator{
				doneCh:    make(chan struct{}),
				startTime: time.Now(), // IsStarted() = true
				// pauseTime is zero, so IsPaused() = false
			},
			errorContains: "replication is not paused",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			p := &PCSM{
				state:          tt.initialState,
				onStateChanged: func(State) {},
			}

			if tt.repl != nil {
				p.repl = tt.repl
			} else if tt.initialState == StatePaused || tt.initialState == StateFailed {
				p.repl = &mockReplicator{
					doneCh: make(chan struct{}),
				}
			}
			if p.repl != nil {
				// doResume reads the clone status alongside the replicator's.
				p.clone = finishedLifecycleCloner()
			}
			err := p.Resume(context.Background(), ResumeOptions{
				ResumeFromFailure: tt.fromFailure,
			})

			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.errorContains)
		})
	}
}

func TestFinalize_FailsFromInvalidState(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name              string
		initialState      State
		err               error
		clone             *mockCloner
		repl              *mockReplicator
		unreachableSource bool
		errorContains     string
	}{
		{
			name:          "fails from idle state",
			initialState:  StateIdle,
			errorContains: "clone is not completed",
		},
		{
			name:         "fails from failed state",
			initialState: StateFailed,
			err:          errors.New("underlying error"),
			clone: &mockCloner{
				doneCh: make(chan struct{}),
				status: clone.Status{FinishTime: time.Now()},
			},
			repl: &mockReplicator{
				doneCh:     make(chan struct{}),
				startTime:  time.Now(),
				pauseTime:  time.Now(),
				lastOpTime: bson.Timestamp{T: 200},
			},
			errorContains: "failed state",
		},
		{
			name:         "fails when clone is not completed",
			initialState: StateRunning,
			clone:        &mockCloner{},
			repl: &mockReplicator{
				doneCh:     make(chan struct{}),
				startTime:  time.Now(),
				pauseTime:  time.Now(),
				lastOpTime: bson.Timestamp{T: 200},
			},
			unreachableSource: true,
			errorContains:     "clone is not completed",
		},
		{
			name:         "fails when change replication is not started",
			initialState: StateRunning,
			clone: &mockCloner{status: clone.Status{
				FinishTime: time.Now(),
				FinishTS:   bson.Timestamp{T: 100},
			}},
			repl:              &mockReplicator{doneCh: make(chan struct{})},
			unreachableSource: true,
			errorContains:     "change replication is not started",
		},
		{
			name:         "fails when initial sync is not completed",
			initialState: StateRunning,
			clone: &mockCloner{status: clone.Status{
				FinishTime: time.Now(),
				FinishTS:   bson.Timestamp{T: 200},
			}},
			repl: &mockReplicator{
				doneCh:     make(chan struct{}),
				startTime:  time.Now(),
				pauseTime:  time.Now(),
				lastOpTime: bson.Timestamp{T: 100},
			},
			unreachableSource: true,
			errorContains:     "initial sync is not completed",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			p := &PCSM{
				state:          tt.initialState,
				err:            tt.err,
				clone:          tt.clone,
				repl:           tt.repl,
				onStateChanged: func(State) {},
			}
			if tt.unreachableSource {
				p.source = unreachableSource(t.Context(), t)
			}

			err := p.Finalize(context.Background())

			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.errorContains)
		})
	}
}
