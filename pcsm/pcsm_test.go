package pcsm //nolint:testpackage

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/pcsm/clone"
	"github.com/percona/percona-clustersync-mongodb/pcsm/repl"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

func TestNew(t *testing.T) {
	t.Parallel()

	p := New(t.Context(), nil, nil, mdb.ServerVersion{}, false, false)

	assert.Equal(t, State(StateIdle), p.state, "initial state should be StateIdle")
	assert.Nil(t, p.source, "source should be nil when passed nil")
	assert.Nil(t, p.target, "target should be nil when passed nil")
	assert.NotNil(t, p.onStateChanged, "onStateChanged should be initialized to non-nil")

	// Verify onStateChanged is callable (no-op function)
	assert.NotPanics(t, func() {
		p.onStateChanged(StateRunning)
	}, "onStateChanged should be callable without panic")
}

func TestCheckpoint(t *testing.T) {
	t.Parallel()

	t.Run("returns nil when idle", func(t *testing.T) {
		t.Parallel()

		p := &PCSM{
			state:          StateIdle,
			onStateChanged: func(State) {},
		}

		data, err := p.Checkpoint(context.Background())

		require.NoError(t, err)
		assert.Nil(t, data)
	})

	t.Run("returns valid BSON when paused", func(t *testing.T) {
		t.Parallel()

		p := &PCSM{
			state:          StatePaused,
			onStateChanged: func(State) {},
			catalog:        catalog.NewCatalog(nil, nil, mdb.ServerVersion{}, catalog.CollisionFailDatabases, sel.Resolver{}),
			clone:          &mockCloner{doneCh: make(chan struct{})},
			repl:           &mockReplicator{doneCh: make(chan struct{})},
		}

		data, err := p.Checkpoint(context.Background())

		require.NoError(t, err)
		require.NotNil(t, data)

		// Verify it's valid BSON by unmarshaling
		var cp checkpoint
		err = bson.Unmarshal(data, &cp)
		require.NoError(t, err)
		assert.Equal(t, State(StatePaused), cp.State)
	})

	t.Run("pending pause keeps legacy recovery intent and failure priority", func(t *testing.T) {
		t.Parallel()
		for _, cause := range []string{"", "final drain write failed"} {
			t.Run(cause, func(t *testing.T) {
				t.Parallel()
				r := &mockReplicator{checkpoint: &repl.Checkpoint{
					StartTime: time.Unix(1, 0), Error: cause,
					CheckpointOpTime: bson.Timestamp{T: 7, I: 3},
				}}
				p := &PCSM{
					state: StatePausing, repl: r, clone: finishedLifecycleCloner(),
					catalog:        catalog.NewCatalog(nil, nil, mdb.ServerVersion{}, catalog.CollisionFailDatabases, sel.Resolver{}),
					onStateChanged: func(State) {},
				}
				data, err := p.Checkpoint(t.Context())
				require.NoError(t, err)
				var cp checkpoint
				require.NoError(t, bson.Unmarshal(data, &cp))
				if cause == "" {
					require.Equal(t, State(StatePaused), cp.State)
					require.Empty(t, cp.Error)
					p.state = StatePaused
					legacy, err := p.Checkpoint(t.Context())
					require.NoError(t, err)
					require.Equal(t, legacy, data, "pending pause must add no checkpoint fields")
				} else {
					require.Equal(t, State(StateFailed), cp.State)
					require.Contains(t, cp.Error, cause)
				}

				require.Equal(t, bson.Timestamp{T: 7, I: 3}, cp.Repl.CheckpointOpTime)
			})
		}
	})

	t.Run("includes namespace filters", func(t *testing.T) {
		t.Parallel()

		p := &PCSM{
			state:          StatePaused,
			onStateChanged: func(State) {},
			settings: runSettings{
				nsInclude: []string{"db1.*", "db2.coll"},
				nsExclude: []string{"db1.excluded"},
			},
			catalog: catalog.NewCatalog(nil, nil, mdb.ServerVersion{}, catalog.CollisionFailDatabases, sel.Resolver{}),
			clone:   &mockCloner{doneCh: make(chan struct{})},
			repl:    &mockReplicator{doneCh: make(chan struct{})},
		}

		data, err := p.Checkpoint(context.Background())

		require.NoError(t, err)

		var cp checkpoint
		err = bson.Unmarshal(data, &cp)
		require.NoError(t, err)
		assert.Equal(t, []string{"db1.*", "db2.coll"}, cp.NSInclude)
		assert.Equal(t, []string{"db1.excluded"}, cp.NSExclude)
	})

	t.Run("includes error when present", func(t *testing.T) {
		t.Parallel()

		p := &PCSM{
			state:          StateFailed,
			onStateChanged: func(State) {},
			err:            errors.New("test error"),
			catalog:        catalog.NewCatalog(nil, nil, mdb.ServerVersion{}, catalog.CollisionFailDatabases, sel.Resolver{}),
			clone:          &mockCloner{doneCh: make(chan struct{})},
			repl:           &mockReplicator{doneCh: make(chan struct{})},
		}

		data, err := p.Checkpoint(context.Background())

		require.NoError(t, err)

		var cp checkpoint
		err = bson.Unmarshal(data, &cp)
		require.NoError(t, err)
		assert.Equal(t, "test error", cp.Error)
	})

	t.Run("includes clone checkpoint", func(t *testing.T) {
		t.Parallel()

		cloneCP := &clone.Checkpoint{
			TotalSize:  1000,
			CopiedSize: 500,
		}

		p := &PCSM{
			state:          StatePaused,
			onStateChanged: func(State) {},
			catalog:        catalog.NewCatalog(nil, nil, mdb.ServerVersion{}, catalog.CollisionFailDatabases, sel.Resolver{}),
			clone:          &mockCloner{doneCh: make(chan struct{}), checkpoint: cloneCP},
			repl:           &mockReplicator{doneCh: make(chan struct{})},
		}

		data, err := p.Checkpoint(context.Background())

		require.NoError(t, err)

		var cp checkpoint
		err = bson.Unmarshal(data, &cp)
		require.NoError(t, err)
		require.NotNil(t, cp.Clone)
		assert.Equal(t, uint64(1000), cp.Clone.TotalSize)
		assert.Equal(t, uint64(500), cp.Clone.CopiedSize)
	})

	t.Run("includes repl checkpoint", func(t *testing.T) {
		t.Parallel()

		replCP := &repl.Checkpoint{
			EventsRead:    100,
			EventsApplied: 50,
		}

		p := &PCSM{
			state:          StatePaused,
			onStateChanged: func(State) {},
			catalog:        catalog.NewCatalog(nil, nil, mdb.ServerVersion{}, catalog.CollisionFailDatabases, sel.Resolver{}),
			clone:          &mockCloner{doneCh: make(chan struct{})},
			repl:           &mockReplicator{doneCh: make(chan struct{}), checkpoint: replCP},
		}

		data, err := p.Checkpoint(context.Background())

		require.NoError(t, err)

		var cp checkpoint
		err = bson.Unmarshal(data, &cp)
		require.NoError(t, err)
		require.NotNil(t, cp.Repl)
		assert.Equal(t, int64(100), cp.Repl.EventsRead)
		assert.Equal(t, int64(50), cp.Repl.EventsApplied)
	})

	// Note: Catalog checkpoint test is skipped because catalog.Checkpoint() returns nil
	// when there are no databases, and we can't populate the catalog without MongoDB.
	// This is covered by E2E tests.
}

func TestRecover_QuiescentPipeline(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name           string
		state          State
		finalizeActive bool
		repl           Replicator
	}{
		{name: "fails when running", state: StateRunning},
		{name: "fails when pausing without a settled execution", state: StatePausing},
		{name: "fails when finalizing with a live finalizer", state: StateFinalizing, finalizeActive: true},
		{
			name:  "fails when paused and still pausing",
			state: StatePaused,
			repl:  &mockReplicator{pausing: true},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			p := &PCSM{
				state:          tt.state,
				finalizeActive: tt.finalizeActive,
				repl:           tt.repl,
				onStateChanged: func(State) {},
			}

			data, err := bson.Marshal(checkpoint{State: StatePaused})
			require.NoError(t, err)

			err = p.Recover(context.Background(), data)

			require.ErrorContains(t, err, "cannot recover:")
			require.ErrorContains(t, err, string(tt.state))
			assert.Equal(t, tt.state, p.state)
			assert.Equal(t, tt.repl, p.repl)
		})
	}

	for _, tt := range []struct {
		name  string
		state State
	}{
		{name: "succeeds when paused and settled", state: StatePaused},
		{name: "succeeds when failed", state: StateFailed},
		{name: "succeeds when finalizing with no live finalizer", state: StateFinalizing},
		{name: "succeeds when finalized", state: StateFinalized},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doneCh := make(chan struct{})
			close(doneCh)

			oldCatalog := catalog.NewCatalog(nil, nil, mdb.ServerVersion{}, catalog.CollisionFailDatabases, sel.Resolver{})
			p := &PCSM{
				state:          tt.state,
				onStateChanged: func(State) {},
				catalog:        oldCatalog,
				clone:          &mockCloner{doneCh: doneCh},
				repl:           &mockReplicator{doneCh: doneCh, pauseTime: time.Unix(1, 0)},
				finalizeStatus: &FinalizeStatus{Completed: true},
				err:            errors.New("stale pipeline error"),
				settings:       runSettings{nsInclude: []string{"old.*"}, nsExclude: []string{"old.excluded"}},
			}

			cp := checkpoint{
				State:     StatePaused,
				NSInclude: []string{"new.*"},
				NSExclude: []string{"new.excluded"},
			}
			data, err := bson.Marshal(cp)
			require.NoError(t, err)

			err = p.Recover(context.Background(), data)

			require.NoError(t, err)
			assert.Equal(t, cp.State, p.state)
			assert.NotSame(t, oldCatalog, p.catalog)
			assert.IsType(t, &clone.Clone{}, p.clone)
			assert.IsType(t, &repl.Repl{}, p.repl)
			assert.Equal(t, cp.NSInclude, p.settings.nsInclude)
			assert.Equal(t, cp.NSExclude, p.settings.nsExclude)
			assert.Nil(t, p.finalizeStatus)
			require.NoError(t, p.err)
		})
	}

	t.Run("succeeds when paused with nil replicator", func(t *testing.T) {
		t.Parallel()

		p := &PCSM{
			state:          StatePaused,
			onStateChanged: func(State) {},
		}
		data, err := bson.Marshal(checkpoint{State: StatePaused})
		require.NoError(t, err)

		err = p.Recover(context.Background(), data)

		require.NoError(t, err)
		assert.Equal(t, State(StatePaused), p.state)
		assert.NotNil(t, p.repl)
	})
}

func TestRecover(t *testing.T) {
	t.Parallel()

	t.Run("fails with malformed BSON", func(t *testing.T) {
		t.Parallel()

		p := &PCSM{
			state:          StateIdle,
			onStateChanged: func(State) {},
		}

		err := p.Recover(context.Background(), []byte{0xFF, 0xFF, 0xFF})

		require.Error(t, err)
		assert.Contains(t, err.Error(), "unmarshal")
	})

	t.Run("succeeds with idle checkpoint", func(t *testing.T) {
		t.Parallel()

		cp := checkpoint{State: StateIdle}
		data, err := bson.Marshal(cp)
		require.NoError(t, err)

		p := &PCSM{
			state:          StateIdle,
			onStateChanged: func(State) {},
		}

		err = p.Recover(context.Background(), data)

		require.NoError(t, err)
		assert.Equal(t, State(StateIdle), p.state)
	})

	t.Run("recovers paused state", func(t *testing.T) {
		t.Parallel()

		cp := checkpoint{
			State:     StatePaused,
			NSInclude: []string{"db1.*"},
			NSExclude: []string{"db1.excluded"},
		}
		data, err := bson.Marshal(cp)
		require.NoError(t, err)

		p := &PCSM{
			state:          StateIdle,
			onStateChanged: func(State) {},
		}

		err = p.Recover(context.Background(), data)

		require.NoError(t, err)
		assert.Equal(t, State(StatePaused), p.state)
		assert.Equal(t, []string{"db1.*"}, p.settings.nsInclude)
		assert.Equal(t, []string{"db1.excluded"}, p.settings.nsExclude)
		assert.NotNil(t, p.catalog)
		assert.NotNil(t, p.clone)
		assert.NotNil(t, p.repl)
	})

	t.Run("restores error from checkpoint", func(t *testing.T) {
		t.Parallel()

		cp := checkpoint{
			State: StateFailed,
			Error: "previous error",
		}
		data, err := bson.Marshal(cp)
		require.NoError(t, err)

		p := &PCSM{
			state:          StateIdle,
			onStateChanged: func(State) {},
		}

		err = p.Recover(context.Background(), data)

		require.NoError(t, err)
		assert.Equal(t, State(StateFailed), p.state)
		require.Error(t, p.err)
		assert.Equal(t, "previous error", p.err.Error())
	})

	t.Run("fails an interrupted clone instead of resuming", func(t *testing.T) {
		t.Parallel()

		// A running checkpoint with a started-but-unfinished clone means the
		// clone was interrupted by a PCSM failover. Recover must fail instead of
		// resuming.
		cp := checkpoint{
			State: StateRunning,
			Clone: &clone.Checkpoint{
				TotalSize:  1000,
				CopiedSize: 250,
				StartTime:  time.Now().Add(-time.Minute),
				// FinishTime zero: started but not finished.
			},
		}
		data, err := bson.Marshal(cp)
		require.NoError(t, err)

		stateCh := make(chan State, 1)
		p := &PCSM{
			state:          StateIdle,
			onStateChanged: func(s State) { stateCh <- s },
		}

		err = p.Recover(context.Background(), data)
		require.NoError(t, err)

		assert.Equal(t, State(StateFailed), p.state)
		require.Error(t, p.err)
		assert.Contains(t, p.err.Error(), "not resumable")

		select {
		case s := <-stateCh:
			assert.Equal(t, State(StateFailed), s)
		case <-time.After(time.Second):
			t.Fatal("onStateChanged was not called with StateFailed")
		}
	})

	t.Run("restores finalization status on StateFinalized", func(t *testing.T) {
		t.Parallel()

		keys, err := bson.Marshal(bson.D{{"email", 1}})
		require.NoError(t, err)

		cat := catalog.NewCatalog(nil, nil, mdb.ServerVersion{}, catalog.CollisionFailDatabases, sel.Resolver{})
		cat.AddFailedIndexes(context.Background(), "mydb", "users",
			[]*mdb.IndexSpecification{{Name: "email_idx", KeysDocument: keys}})

		cp := checkpoint{
			State:   StateFinalized,
			Catalog: cat.Checkpoint(),
		}
		data, err := bson.Marshal(cp)
		require.NoError(t, err)

		p := &PCSM{
			state:          StateIdle,
			onStateChanged: func(State) {},
		}

		err = p.Recover(context.Background(), data)
		require.NoError(t, err)

		assert.Equal(t, State(StateFinalized), p.state)
		require.NotNil(t, p.finalizeStatus)
		assert.True(t, p.finalizeStatus.Completed)
		assert.True(t, p.finalizeStatus.StartedAt.IsZero(),
			"StartedAt is not persisted across recovery")
		assert.True(t, p.finalizeStatus.CompletedAt.IsZero(),
			"CompletedAt is not persisted across recovery")
		// UnsuccessfulIndexes is not reconstructed across restarts: the
		// per-index reasons are observed at finalize time and are not
		// recorded in the catalog.
		assert.Empty(t, p.finalizeStatus.UnsuccessfulIndexes)
	})

	t.Run("leaves finalization status nil for non-finalized recovery", func(t *testing.T) {
		t.Parallel()

		keys, err := bson.Marshal(bson.D{{"email", 1}})
		require.NoError(t, err)

		cat := catalog.NewCatalog(nil, nil, mdb.ServerVersion{}, catalog.CollisionFailDatabases, sel.Resolver{})
		cat.AddFailedIndexes(context.Background(), "mydb", "users",
			[]*mdb.IndexSpecification{{Name: "email_idx", KeysDocument: keys}})

		cp := checkpoint{
			State:   StatePaused,
			Catalog: cat.Checkpoint(),
		}
		data, err := bson.Marshal(cp)
		require.NoError(t, err)

		p := &PCSM{
			state:          StateIdle,
			onStateChanged: func(State) {},
		}

		err = p.Recover(context.Background(), data)
		require.NoError(t, err)

		assert.Nil(t, p.finalizeStatus)
	})

	// Note: Recovery from StateRunning triggers doResume() which spawns run() goroutine.
	// This requires real MongoDB clients to function properly. The goroutine will exit
	// gracefully when the mocks don't behave like real clients. This path is tested via E2E.
}

func TestSetOnStateChanged(t *testing.T) {
	t.Parallel()

	t.Run("sets callback function", func(t *testing.T) {
		t.Parallel()

		p := &PCSM{
			state:          StateIdle,
			onStateChanged: func(State) {},
		}

		called := false
		var receivedState State

		p.SetOnStateChanged(func(s State) {
			called = true
			receivedState = s
		})

		// Manually invoke to verify it was set
		p.lock.Lock()
		callback := p.onStateChanged
		p.lock.Unlock()

		callback(StateRunning)

		assert.True(t, called, "callback should have been called")
		assert.Equal(t, State(StateRunning), receivedState)
	})

	t.Run("replaces nil with no-op", func(t *testing.T) {
		t.Parallel()

		p := &PCSM{
			state:          StateIdle,
			onStateChanged: func(State) {},
		}

		p.SetOnStateChanged(nil)

		p.lock.Lock()
		callback := p.onStateChanged
		p.lock.Unlock()

		assert.NotNil(t, callback, "callback should not be nil after setting nil")
		assert.NotPanics(t, func() {
			callback(StateRunning)
		}, "no-op callback should not panic")
	})
}

func TestStatus_ReportsComponentFailureBeforeRunStops(t *testing.T) {
	t.Parallel()

	cause := errors.New("component failed while stopping")
	for _, tt := range []struct {
		name     string
		state    State
		cloneErr error
		replErr  error
		wantErr  string
	}{
		{
			name: "clone failure", state: StateRunning, cloneErr: cause,
			wantErr: "clone: component failed while stopping",
		},
		{
			name: "replication failure", state: StateRunning, replErr: cause,
			wantErr: "change replication: component failed while stopping",
		},
		{
			name: "pause drain failure", state: StatePausing, replErr: cause,
			wantErr: "change replication: component failed while stopping",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			p := &PCSM{
				source:  unreachableSource(t.Context(), t),
				state:   tt.state,
				clone:   &mockCloner{status: clone.Status{Err: tt.cloneErr}},
				repl:    &mockReplicator{err: tt.replErr},
				runDone: make(chan struct{}),
			}

			status := p.Status(t.Context())

			require.ErrorIs(t, status.Error, cause)
			require.EqualError(t, status.Error, tt.wantErr)
			assert.Equal(t, State(StateFailed), status.State)
		})
	}
}

func TestStatus(t *testing.T) {
	t.Parallel()

	t.Run("returns idle status when idle", func(t *testing.T) {
		t.Parallel()

		p := &PCSM{
			state:          StateIdle,
			onStateChanged: func(State) {},
		}

		status := p.Status(context.Background())

		assert.Equal(t, State(StateIdle), status.State)
		require.NoError(t, status.Error)
		assert.False(t, status.InitialSyncCompleted)
	})

	// Note: Tests below use StateFailed because Status() calls mdb.ClusterTime()
	// for non-Idle/non-Failed states, which requires a real MongoDB client.
	// Using StateFailed allows testing status fields without calling ClusterTime().

	t.Run("includes clone status", func(t *testing.T) {
		t.Parallel()

		cloneStatus := clone.Status{
			EstimatedTotalSizeBytes: 1000,
			CopiedSizeBytes:         500,
			StartTime:               time.Now(),
		}

		p := &PCSM{
			state:          StateFailed,
			onStateChanged: func(State) {},
			clone:          &mockCloner{doneCh: make(chan struct{}), status: cloneStatus},
			repl:           &mockReplicator{doneCh: make(chan struct{})},
		}

		status := p.Status(context.Background())

		assert.Equal(t, uint64(1000), status.Clone.EstimatedTotalSizeBytes)
		assert.Equal(t, uint64(500), status.Clone.CopiedSizeBytes)
	})

	t.Run("includes repl status", func(t *testing.T) {
		t.Parallel()

		now := time.Now()

		p := &PCSM{
			state:          StateFailed,
			onStateChanged: func(State) {},
			clone:          &mockCloner{doneCh: make(chan struct{})},
			repl: &mockReplicator{
				doneCh:     make(chan struct{}),
				startTime:  now,
				lastOpTime: bson.Timestamp{T: 100, I: 1},
			},
		}

		status := p.Status(context.Background())

		assert.Equal(t, now, status.Repl.StartTime)
		assert.Equal(t, bson.Timestamp{T: 100, I: 1}, status.Repl.LastReplicatedOpTime)
	})

	t.Run("error from pcsm", func(t *testing.T) {
		t.Parallel()

		p := &PCSM{
			state:          StateFailed,
			onStateChanged: func(State) {},
			err:            errors.New("pcsm error"),
			clone:          &mockCloner{doneCh: make(chan struct{})},
			repl:           &mockReplicator{doneCh: make(chan struct{})},
		}

		status := p.Status(context.Background())

		require.Error(t, status.Error)
		assert.Equal(t, "pcsm error", status.Error.Error())
	})

	t.Run("error from repl wraps", func(t *testing.T) {
		t.Parallel()

		p := &PCSM{
			state:          StateFailed,
			onStateChanged: func(State) {},
			clone:          &mockCloner{doneCh: make(chan struct{})},
			repl: &mockReplicator{
				doneCh: make(chan struct{}),
				err:    errors.New("repl error"),
			},
		}

		status := p.Status(context.Background())

		require.Error(t, status.Error)
		assert.Contains(t, status.Error.Error(), "change replication")
		assert.Contains(t, status.Error.Error(), "repl error")
	})

	t.Run("error from clone wraps", func(t *testing.T) {
		t.Parallel()

		p := &PCSM{
			state:          StateFailed,
			onStateChanged: func(State) {},
			clone: &mockCloner{
				doneCh: make(chan struct{}),
				status: clone.Status{Err: errors.New("clone error")},
			},
			repl: &mockReplicator{doneCh: make(chan struct{})},
		}

		status := p.Status(context.Background())

		require.Error(t, status.Error)
		assert.Contains(t, status.Error.Error(), "clone")
		assert.Contains(t, status.Error.Error(), "clone error")
	})

	t.Run("pcsm error takes priority", func(t *testing.T) {
		t.Parallel()

		p := &PCSM{
			state:          StateFailed,
			onStateChanged: func(State) {},
			err:            errors.New("pcsm error"),
			clone: &mockCloner{
				doneCh: make(chan struct{}),
				status: clone.Status{Err: errors.New("clone error")},
			},
			repl: &mockReplicator{
				doneCh: make(chan struct{}),
				err:    errors.New("repl error"),
			},
		}

		status := p.Status(context.Background())

		require.Error(t, status.Error)
		assert.Equal(t, "pcsm error", status.Error.Error())
	})

	t.Run("initial sync completed", func(t *testing.T) {
		t.Parallel()

		p := &PCSM{
			state:          StateFailed,
			onStateChanged: func(State) {},
			clone: &mockCloner{
				doneCh: make(chan struct{}),
				status: clone.Status{
					FinishTS: bson.Timestamp{T: 100, I: 1},
				},
			},
			repl: &mockReplicator{
				doneCh:     make(chan struct{}),
				startTime:  time.Now(),
				lastOpTime: bson.Timestamp{T: 200, I: 1}, // After clone finish
			},
		}

		status := p.Status(context.Background())

		assert.True(t, status.InitialSyncCompleted)
	})

	t.Run("initial sync not completed", func(t *testing.T) {
		t.Parallel()

		p := &PCSM{
			state:          StateFailed,
			onStateChanged: func(State) {},
			clone: &mockCloner{
				doneCh: make(chan struct{}),
				status: clone.Status{
					FinishTS: bson.Timestamp{T: 200, I: 1},
				},
			},
			repl: &mockReplicator{
				doneCh:     make(chan struct{}),
				startTime:  time.Now(),
				lastOpTime: bson.Timestamp{T: 100, I: 1}, // Before clone finish
			},
		}

		status := p.Status(context.Background())

		assert.False(t, status.InitialSyncCompleted)
	})

	t.Run("initial sync not completed when repl not started", func(t *testing.T) {
		t.Parallel()

		p := &PCSM{
			state:          StateFailed,
			onStateChanged: func(State) {},
			clone: &mockCloner{
				doneCh: make(chan struct{}),
				status: clone.Status{
					FinishTS: bson.Timestamp{T: 100, I: 1},
				},
			},
			repl: &mockReplicator{
				doneCh: make(chan struct{}),
				// startTime is zero - repl not started
			},
		}

		status := p.Status(context.Background())

		assert.False(t, status.InitialSyncCompleted)
	})

	// Note: TotalLagTimeSeconds calculation requires mdb.ClusterTime() with real MongoDB.
	// This is tested via E2E tests.
}
