package repl //nolint:testpackage // Exercises the DDL replay protocol's internals.

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

// ddlCatalog scripts target listings and records the DDL sends.
type ddlCatalog struct {
	*mockCatalog

	states     map[string]mdb.NamespaceState
	listings   int
	renames    int
	reconciled int
	onRename   func()
	renameErr  error
}

func (c *ddlCatalog) TargetNamespaceStates(
	_ context.Context, db string, colls ...string,
) (map[string]mdb.NamespaceState, error) {
	c.listings++
	states := make(map[string]mdb.NamespaceState, len(colls))
	for _, coll := range colls {
		if s, ok := c.states[db+"."+coll]; ok {
			states[coll] = s
		}
	}

	return states, nil
}

func (c *ddlCatalog) Rename(context.Context, string, string, string, string) error {
	c.renames++
	if c.onRename != nil {
		c.onRename()
	}

	return c.renameErr
}

func (c *ddlCatalog) ReconcileRename(context.Context, string, string, string, string) error {
	c.reconciled++

	return nil
}

func TestApplyDDL_SavesAroundTargetWritingDDL(t *testing.T) {
	t.Parallel()

	predTS, ddlTS := bson.Timestamp{T: 20, I: 1}, bson.Timestamp{T: 20, I: 2}
	predecessor, own := testToken(predTS, 1), testToken(ddlTS, 2)
	cat := &ddlCatalog{
		mockCatalog: &mockCatalog{},
		states:      map[string]mdb.NamespaceState{"shop.a": present(1)},
	}
	r := newDDLTestRepl(t, cat)
	r.lastHandled, r.lastHandledTS = predecessor, predTS
	r.resumePoint = bson.Timestamp{T: 10}

	var saves []*Checkpoint
	var heldAtSend bool
	r.SetCheckpointSaver(func(context.Context) error {
		assert.False(t, r.CheckpointHeld(), "a save never runs while the event is being sent")
		saves = append(saves, r.Checkpoint())

		return nil
	})
	cat.onRename = func() {
		heldAtSend = r.CheckpointHeld()
		require.Len(t, saves, 1, "the rename is sent only after its pending save")
	}

	require.True(t, r.applyDDL(t.Context(), renameChange(t, ddlTS, own, "shop", "b")))

	require.Equal(t, 1, cat.renames)
	assert.True(t, heldAtSend, "no checkpoint may be captured while the rename is sent")
	require.Len(t, saves, 2)

	pre := saves[0]
	require.NotNil(t, pre.PendingDDL)
	assert.Equal(t, Rename, pre.PendingDDL.Op)
	assert.Equal(t, ddlTS, pre.PendingDDL.ClusterTime)
	assert.Equal(t, []TargetNamespace{
		{DB: "shop", Coll: "a", State: present(1)},
		{DB: "shop", Coll: "b"},
	}, pre.PendingDDL.Pre)
	assert.Equal(t, predecessor, pre.ResumeToken, "the pending save resumes right before the event")
	assert.Equal(t, 1, cat.listings, "both names of a same-database rename share one listing")

	post := saves[1]
	assert.Nil(t, post.PendingDDL)
	assert.Equal(t, own, post.ResumeToken, "the applied save resumes right after the event")
	assert.Equal(t, ddlTS, post.ResumePoint)
	assert.False(t, r.CheckpointHeld())
}

func TestApplyDDL_UnacknowledgedSaveSendsNothing(t *testing.T) {
	t.Parallel()

	for name, saveErr := range map[string]error{
		"unconfirmed": errors.New("checkpoint outcome could not be confirmed"),
		"fenced":      errors.New("not active"),
		"no writer":   errors.New("no checkpoint writer"),
		"canceled":    context.Canceled,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			cat := &ddlCatalog{mockCatalog: &mockCatalog{}}
			r := newDDLTestRepl(t, cat)
			floor := bson.Timestamp{T: 10}
			r.resumePoint = floor
			r.SetCheckpointSaver(func(context.Context) error {
				if errors.Is(saveErr, context.Canceled) {
					cancel()
				}

				return saveErr
			})

			ddlTS := bson.Timestamp{T: 20}
			change := renameChange(t, ddlTS, testToken(ddlTS, 1), "shop", "b")
			require.False(t, r.applyDDL(ctx, change))

			assert.Zero(t, cat.renames, "nothing is sent without an acknowledged save")
			assert.False(t, r.CheckpointHeld())
			status := r.Status()
			assert.Equal(t, floor, status.ResumePoint)
			if errors.Is(saveErr, context.Canceled) {
				assert.NoError(t, status.Err, "a canceled execution is not failed")
			} else {
				assert.ErrorIs(t, status.Err, saveErr)
			}
		})
	}
}

func TestApplyDDL_DDLSendingNothingIsNotSaved(t *testing.T) {
	t.Parallel()

	cat := &ddlCatalog{mockCatalog: &mockCatalog{}}
	r := newDDLTestRepl(t, cat)
	saves := 0
	r.SetCheckpointSaver(func(context.Context) error {
		saves++

		return nil
	})

	ts := bson.Timestamp{T: 20}
	change := indexChange(t, ts, testToken(ts, 1), nil, bson.E{Key: "hidden", Value: true})

	require.True(t, r.applyDDL(t.Context(), change))
	assert.Zero(t, saves, "a collMod that only changes the catalog is not checkpointed")
	assert.Nil(t, r.Checkpoint().ResumeToken)
}

// Finalize sets the TTL of the catalog. A restored checkpoint that holds the old
// one next to documents written after the change would let the target delete them,
// so the change is saved before the events after it, although it sends nothing.
func TestApplyDDL_TTLChangeIsSaved(t *testing.T) {
	t.Parallel()

	predTS, ddlTS := bson.Timestamp{T: 20, I: 1}, bson.Timestamp{T: 20, I: 2}
	predecessor, own := testToken(predTS, 1), testToken(ddlTS, 2)
	saveErr := errors.New("checkpoint outcome could not be confirmed")

	for name, failing := range map[string]bool{"acknowledged": false, "unacknowledged": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			cat := &mockCatalog{}
			r := newDDLTestRepl(t, cat)
			r.lastHandled, r.lastHandledTS = predecessor, predTS

			var tokens []bson.Raw
			var changesAtSave []int
			r.SetCheckpointSaver(func(context.Context) error {
				tokens = append(tokens, r.Checkpoint().ResumeToken)
				changesAtSave = append(changesAtSave, len(cat.indexChanges))
				if failing && len(cat.indexChanges) != 0 {
					return saveErr
				}

				return nil
			})

			change := indexChange(t, ddlTS, own, nil, bson.E{Key: "expireAfterSeconds", Value: int64(86400)})
			require.Equal(t, !failing, r.applyDDL(t.Context(), change), "no event after it runs without the save")

			require.Len(t, cat.indexChanges, 1)
			assert.EqualValues(t, 86400, *cat.indexChanges[0].ExpireAfterSeconds)
			assert.Equal(t, []int{0, 1}, changesAtSave)
			assert.Equal(t, []bson.Raw{predecessor, own}, tokens)
			if failing {
				require.ErrorIs(t, r.Status().Err, saveErr)
			}
		})
	}
}

// Writes of an unknown source collection inside the clone window are skipped, so
// the target can hold old dates. A TTL set on it would delete their documents.
func TestApplyDDL_TTLChangeOfUnknownGenerationFails(t *testing.T) {
	t.Parallel()

	for _, resolution := range []catalog.CollisionResolution{
		catalog.CollisionFailDatabases, catalog.CollisionFailCollections,
	} {
		for name, placed := range map[string]bson.Timestamp{
			"moved after the clone window":  {T: 25},
			"moved inside the clone window": {T: 5},
		} {
			t.Run(string(resolution)+"/"+name, func(t *testing.T) {
				t.Parallel()

				cat := &movedCatalog{mockCatalog: &mockCatalog{resolution: resolution}, uuid: testUUID(1)}
				r := newDDLTestRepl(t, cat)
				cat.pool = func() *workerPool { return r.pool }
				r.sourceIsSharded = true
				r.cloneFinishTS = bson.Timestamp{T: 10}
				r.uuidMap = cat.UUIDMap()
				r.placementTime = func(context.Context, string) (bson.Timestamp, error) { return placed, nil }
				r.SetCheckpointSaver(func(context.Context) error { return nil })

				ts := bson.Timestamp{T: 30}
				change := indexChange(t, ts, testToken(ts, 1), testUUID(2),
					bson.E{Key: "expireAfterSeconds", Value: int64(60)})
				ok := r.applyDDL(t.Context(), change)

				if placed.After(r.cloneFinishTS) {
					require.True(t, ok)
					assert.Len(t, cat.indexChanges, 1)

					return
				}

				require.False(t, ok)
				require.ErrorContains(t, r.Status().Err, "belongs to a collection the migration never created or copied")
				assert.Empty(t, cat.indexChanges)
			})
		}
	}
}

func TestApplyDDL_ReplayedRename(t *testing.T) {
	t.Parallel()

	ddlTS := bson.Timestamp{T: 20}
	sameDB := []TargetNamespace{{DB: "shop", Coll: "a", State: present(1)}, {DB: "shop", Coll: "b"}}
	crossDB := []TargetNamespace{{DB: "shop", Coll: "a", State: present(1)}, {DB: "archive", Coll: "b"}}
	for _, tt := range []struct {
		name      string
		toDB      string
		pre       []TargetNamespace
		now       map[string]mdb.NamespaceState
		sent      bool
		ambiguous bool
	}{
		{
			name: "not started", toDB: "shop", pre: sameDB,
			now: map[string]mdb.NamespaceState{"shop.a": present(1)}, sent: true,
		},
		{name: "applied", toDB: "shop", pre: sameDB, now: map[string]mdb.NamespaceState{"shop.b": present(1)}},
		{name: "neither present", toDB: "shop", pre: sameDB, now: nil, ambiguous: true},
		{
			name: "destination taken by another collection", toDB: "shop", pre: sameDB,
			now: map[string]mdb.NamespaceState{"shop.b": present(9)}, ambiguous: true,
		},
		{
			name: "cross-database not started", toDB: "archive", pre: crossDB,
			now: map[string]mdb.NamespaceState{"shop.a": present(1)}, sent: true,
		},
		{
			name: "cross-database applied", toDB: "archive", pre: crossDB,
			now: map[string]mdb.NamespaceState{"archive.b": present(2)},
		},
		{
			name: "cross-database partial", toDB: "archive", pre: crossDB,
			now: map[string]mdb.NamespaceState{"shop.a": present(1), "archive.b": present(2)}, ambiguous: true,
		},
		{name: "cross-database neither present", toDB: "archive", pre: crossDB, now: nil, ambiguous: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cat := &ddlCatalog{mockCatalog: &mockCatalog{}, states: tt.now}
			r := newDDLTestRepl(t, cat)
			r.pending = &PendingDDL{
				Op: Rename, ClusterTime: ddlTS, DB: "shop", Coll: "a", ToDB: tt.toDB, ToColl: "b", Pre: tt.pre,
			}
			saves := 0
			r.SetCheckpointSaver(func(context.Context) error {
				saves++

				return nil
			})

			ok := r.applyDDL(t.Context(), renameChange(t, ddlTS, testToken(ddlTS, 1), tt.toDB, "b"))
			if tt.ambiguous {
				require.False(t, ok)
				require.ErrorIs(t, r.Status().Err, ErrAmbiguousRename)
				assert.Zero(t, cat.renames)
				assert.NotNil(t, r.Checkpoint().PendingDDL, "the event stays pending")

				return
			}

			require.True(t, ok)
			assert.Equal(t, 1, saves, "a replayed event is already saved as pending; only its applied save follows")
			assert.Nil(t, r.Checkpoint().PendingDDL)
			if tt.sent {
				assert.Equal(t, 1, cat.renames)
				assert.Zero(t, cat.reconciled)
			} else {
				assert.Zero(t, cat.renames, "a reflected rename sends nothing")
				assert.Equal(t, 1, cat.reconciled, "the catalog follows the reflected rename")
			}
		})
	}
}

func TestApplyDDL_PendingEventMustComeFirst(t *testing.T) {
	t.Parallel()

	cat := &ddlCatalog{mockCatalog: &mockCatalog{}}
	r := newDDLTestRepl(t, cat)
	r.pending = &PendingDDL{
		Op: Rename, ClusterTime: bson.Timestamp{T: 20}, DB: "shop", Coll: "a", ToDB: "shop", ToColl: "b",
	}

	other := renameChange(t, bson.Timestamp{T: 20}, testToken(bson.Timestamp{T: 20}, 1), "shop", "c")
	require.False(t, r.applyDDL(t.Context(), other))
	require.ErrorContains(t, r.Status().Err, "was not redelivered first")
	assert.Zero(t, cat.renames)
}

// Every shard emits its own event for a DDL on a sharded collection. Copies
// that share a cluster time share their resume position too, so startAfter the
// first one skips the others: a save must never hold such a copy as pending
// behind its own position.
func TestDispatchEvents_ShardCopyOfDDL(t *testing.T) {
	t.Parallel()

	predTS, ddlTS := bson.Timestamp{T: 20, I: 1}, bson.Timestamp{T: 20, I: 2}
	predecessor, own := testToken(predTS, 1), testToken(ddlTS, 2)
	laterTS := bson.Timestamp{T: 20, I: 3}

	// Each event follows a dropIndexes on shop.a at ddlTS with the token own.
	tests := []struct {
		name string
		ts   bson.Timestamp
		id   bson.Raw
		coll string
		// restored makes the first event the redelivery of a pending one.
		restored    bool
		wantDropped int
		wantSaves   int
	}{
		{name: "copy", ts: ddlTS, id: own, coll: "a", wantDropped: 1, wantSaves: 2},
		{name: "copy with other type bits", ts: ddlTS, id: withTypeBits(t, own), coll: "a", wantDropped: 1, wantSaves: 2},
		{name: "copy after a restore", ts: ddlTS, id: own, coll: "a", restored: true, wantDropped: 1, wantSaves: 1},
		{
			name: "copy with other type bits after a restore",
			ts:   ddlTS, id: withTypeBits(t, own), coll: "a", restored: true, wantDropped: 1, wantSaves: 1,
		},
		{
			name: "copy at another cluster time",
			ts:   laterTS, id: testToken(laterTS, 2), coll: "a", wantDropped: 2, wantSaves: 4,
		},
		{
			name: "other event at the same cluster time",
			ts:   ddlTS, id: testToken(ddlTS, 3), coll: "a", wantDropped: 2, wantSaves: 4,
		},
		{name: "same token in another namespace", ts: ddlTS, id: own, coll: "b", wantDropped: 2, wantSaves: 4},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cat := &mockCatalog{}
			r := newDDLTestRepl(t, cat)
			r.resumePoint = bson.Timestamp{T: 10}
			r.seedDispatcher(streamStart{token: predecessor})

			if tt.restored {
				r.pending = &PendingDDL{Op: DropIndexes, ClusterTime: ddlTS, DB: "shop", Coll: "a"}
				r.resumeToken, r.resumeTokenTS = predecessor, predTS
			}

			var saves []*Checkpoint
			r.SetCheckpointSaver(func(context.Context) error {
				saves = append(saves, r.Checkpoint())

				return nil
			})

			events := make(chan *ChangeEvent, 2)
			events <- dropIndexesChange(t, ddlTS, own, "a")
			events <- dropIndexesChange(t, tt.ts, tt.id, tt.coll)
			close(events)

			r.dispatchEvents(t.Context(), events, r.pending)

			require.NoError(t, r.Status().Err)
			assert.Len(t, cat.droppedIndexes, tt.wantDropped)
			require.Len(t, saves, tt.wantSaves)

			got := r.Checkpoint()
			assert.Nil(t, got.PendingDDL)
			assert.True(t, mdb.SameResumePosition(tt.id, got.ResumeToken))
			assert.Equal(t, tt.ts, got.ResumePoint)
			assert.EqualValues(t, 2, got.EventsApplied, "a copy passed over counts as applied")
		})
	}
}

// withTypeBits returns token as the server writes it when a value in it has
// another numeric type: the position stays, only "_typeBits" is added.
func withTypeBits(t *testing.T, token bson.Raw) bson.Raw {
	t.Helper()

	raw, err := bson.Marshal(bson.D{
		{Key: "_data", Value: token.Lookup("_data")},
		{Key: "_typeBits", Value: bson.Binary{Data: []byte{0x82, 0x00, 0x04}}},
	})
	require.NoError(t, err)

	return raw
}

// dropIndexesChange builds the source event of a dropIndexes on shop.coll.
func dropIndexesChange(t *testing.T, ts bson.Timestamp, id bson.Raw, coll string) *ChangeEvent {
	t.Helper()

	raw, err := bson.Marshal(bson.D{
		{Key: "_id", Value: id},
		{Key: "operationType", Value: DropIndexes},
		{Key: "clusterTime", Value: ts},
		{Key: "ns", Value: bson.D{{Key: "db", Value: "shop"}, {Key: "coll", Value: coll}}},
		{Key: "operationDescription", Value: bson.D{
			{Key: "indexes", Value: bson.A{bson.D{
				{Key: "v", Value: 2}, {Key: "key", Value: bson.D{{Key: "x", Value: 1}}}, {Key: "name", Value: "x_1"},
			}}},
		}},
	})
	require.NoError(t, err)

	change := &ChangeEvent{RawData: raw}
	require.NoError(t, parseEventHeader(raw, &change.EventHeader))

	return change
}

func TestAdvanceCheckpoint_RetiresTokenOnlyPastIt(t *testing.T) {
	t.Parallel()

	tokenTS := bson.Timestamp{T: 20, I: 3}
	r := &Repl{resumeToken: testToken(tokenTS, 1), resumeTokenTS: tokenTS}

	r.advanceCheckpoint(tokenTS)
	require.NotNil(t, r.resumeToken, "events sharing the token's cluster time may follow it")

	r.pending = &PendingDDL{}
	r.advanceCheckpoint(bson.Timestamp{T: 30})
	require.NotNil(t, r.resumeToken, "a pending event keeps the token right before it")

	r.pending = nil
	r.advanceCheckpoint(bson.Timestamp{T: 30, I: 1})
	require.Nil(t, r.resumeToken, "a resume point strictly past the token retires it")
	require.Equal(t, bson.Timestamp{T: 30, I: 1}, r.resumePoint)
}

func TestWorkerPool_ForgetDrainedUnpinsIdleWorkers(t *testing.T) {
	t.Parallel()

	pool := makeTestPoolLive(t, []bulkWriter{&mockBulkWriter{}, &mockBulkWriter{}})
	ns := catalog.Namespace{Database: "shop", Collection: "a"}
	route := func(ts bson.Timestamp, key int) {
		change := makeChangeEvent(bson.D{{Key: "_id", Value: key}}, ns)
		change.OperationType = Insert
		change.ClusterTime = ts
		pool.Route(change, ns)
	}

	// Route to both workers, drain them at a barrier.
	keys := map[int]int{}
	for key := 0; len(keys) < 2; key++ {
		raw, err := bson.Marshal(bson.D{{Key: "documentKey", Value: bson.D{{Key: "_id", Value: key}}}})
		require.NoError(t, err)
		w := hashDocumentKey(bson.Raw(raw).Lookup("documentKey").Value, 2)
		if _, ok := keys[w]; !ok {
			keys[w] = key
			route(bson.Timestamp{T: 10 + uint32(w)}, key) //nolint:gosec // A worker index, 0 or 1.
		}
	}
	require.NoError(t, pool.Barrier())
	pool.ForgetDrained()
	pool.ReleaseBarrier()
	require.True(t, pool.ResumeBound().IsZero(), "drained workers impose no constraint")

	// Only worker 1 gets events after the barrier; idle worker 0 must not pin.
	route(bson.Timestamp{T: 50}, keys[1])
	require.Eventually(t, pool.Idle, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, bson.Timestamp{T: 50}, pool.ResumeBound())
}

func TestReadPosition_ReopensAfterLastQueuedEvent(t *testing.T) {
	t.Parallel()

	start := streamStart{at: bson.Timestamp{T: 5}}
	pos := &readPosition{start: start}
	require.Equal(t, &start.at, buildStreamOptions(t, pos.options()).StartAtOperationTime,
		"nothing queued: reopen where the execution started")

	first := testToken(bson.Timestamp{T: 6}, 1)
	pos.queued(first, false)
	opts := buildStreamOptions(t, pos.options())
	require.Equal(t, first, opts.StartAfter, "reopen right behind the last queued event")
	require.Nil(t, opts.StartAtOperationTime, "never reopen from a cluster time once an event is queued")
	require.False(t, pos.invalidated)

	invalidate := testToken(bson.Timestamp{T: 7}, 1)
	pos.queued(invalidate, true)
	require.Equal(t, invalidate, buildStreamOptions(t, pos.options()).StartAfter)
	require.True(t, pos.invalidated)

	restored := testToken(bson.Timestamp{T: 4}, 1)
	require.Equal(t, restored,
		buildStreamOptions(t, (&readPosition{start: streamStart{token: restored}}).options()).StartAfter,
		"an execution restored from a token starts right after it")
}

func buildStreamOptions(t *testing.T, b *options.ChangeStreamOptionsBuilder) *options.ChangeStreamOptions {
	t.Helper()

	opts := &options.ChangeStreamOptions{}
	for _, set := range b.List() {
		require.NoError(t, set(opts))
	}

	return opts
}

func TestRecover_KeepsInvalidateTokenKind(t *testing.T) {
	t.Parallel()

	token := testToken(bson.Timestamp{T: 40}, 1)
	r := &Repl{
		doneCh: make(chan struct{}), startTime: time.Now(), pauseTime: time.Now(),
		resumeToken: token, resumeTokenTS: bson.Timestamp{T: 40}, resumeTokenInvalidate: true,
	}
	cp := r.Checkpoint()
	require.True(t, cp.ResumeTokenInvalidate, "a migration resuming after an invalidate must reopen with startAfter")
}

func TestStopRun_SavesPauseTokenAfterCleanDrain(t *testing.T) {
	t.Parallel()

	lastTS := bson.Timestamp{T: 40, I: 2}
	last := testToken(lastTS, 1)

	t.Run("drained pause", func(t *testing.T) {
		t.Parallel()

		r := &Repl{doneCh: make(chan struct{}), startTime: time.Now()}
		pool := makeTestPoolLive(t, []bulkWriter{&mockBulkWriter{}})
		r.stopExecution(t.Context(), pool, handledEvent{token: last, ts: lastTS})
		assert.Equal(t, last, r.Checkpoint().ResumeToken)
	})

	t.Run("canceled run", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		r := &Repl{doneCh: make(chan struct{}), startTime: time.Now()}
		r.stopExecution(ctx, makeTestPoolLive(t, []bulkWriter{&mockBulkWriter{}}), handledEvent{token: last, ts: lastTS})
		assert.Nil(t, r.Checkpoint().ResumeToken, "an abandoned drain proves nothing applied")
	})

	t.Run("failed run", func(t *testing.T) {
		t.Parallel()

		r := &Repl{doneCh: make(chan struct{}), startTime: time.Now(), err: errors.New("boom")}
		pool := makeTestPoolLive(t, []bulkWriter{&mockBulkWriter{}})
		r.stopExecution(t.Context(), pool, handledEvent{token: last, ts: lastTS})
		assert.Nil(t, r.Checkpoint().ResumeToken)
	})
}

func TestMatchDDLGeneration(t *testing.T) {
	t.Parallel()

	u1, u2 := testUUID(1), testUUID(2)
	uuidMap := catalog.UUIDMap{
		hex.EncodeToString(u1.Data): {Database: "shop", Collection: "b"},
	}
	cloneFinish := bson.Timestamp{T: 50}
	inside, after := bson.Timestamp{T: 40}, bson.Timestamp{T: 60}

	for _, tt := range []struct {
		name       string
		op         OperationType
		uuid       *bson.Binary
		ts         bson.Timestamp
		resolution catalog.CollisionResolution
		to         string
		want       generation
		actsOn     string
	}{
		{
			name: "view replays by name", op: Modify, ts: after, resolution: catalog.CollisionFailDatabases,
			want: generationActs, actsOn: "a",
		},
		{name: "create copied under any name", op: Create, uuid: u1, ts: inside, want: generationSkipped},
		{name: "create of a new collection", op: Create, uuid: u2, ts: inside, want: generationActs, actsOn: "a"},
		{name: "create after the window", op: Create, uuid: u1, ts: after, want: generationActs, actsOn: "a"},
		{
			name: "known UUID acts on its current name", op: CreateIndexes, uuid: u1, ts: inside,
			want: generationActs, actsOn: "b",
		},
		{name: "rename the clone reflects", op: Rename, uuid: u1, ts: inside, to: "b", want: generationSkipped},
		{name: "rename from the current name", op: Rename, uuid: u1, ts: inside, to: "c", want: generationActs, actsOn: "b"},
		{name: "known UUID after the window", op: Drop, uuid: u1, ts: after, want: generationActs, actsOn: "a"},
		{
			name: "gone before the inventory", op: Drop, uuid: u2, ts: inside, resolution: catalog.CollisionFailDatabases,
			want: generationSkipped,
		},
		{
			name: "unknown after the window, failing", op: CreateIndexes, uuid: u2, ts: after,
			resolution: catalog.CollisionFailDatabases, want: generationUnknown,
		},
		{
			name: "unknown after the window, dropping", op: CreateIndexes, uuid: u2, ts: after,
			resolution: catalog.CollisionDropCollections, want: generationActs, actsOn: "a",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			r := &Repl{catalog: &mockCatalog{resolution: tt.resolution}, cloneFinishTS: cloneFinish}
			change := &ChangeEvent{
				OperationType: tt.op, ClusterTime: tt.ts, CollectionUUID: tt.uuid,
				Namespace: catalog.Namespace{Database: "shop", Collection: "a"},
			}
			if tt.op == Rename {
				change.Event = RenameEvent{OperationDescription: renameOpDesc{
					To: catalog.Namespace{Database: "shop", Collection: tt.to},
				}}
			}

			got := r.matchDDLGeneration(uuidMap, change)
			require.Equal(t, tt.want, got)
			if tt.actsOn != "" {
				assert.Equal(t, tt.actsOn, change.Namespace.Collection)
			}
			if tt.actsOn == "b" {
				require.NotNil(t, change.SourceNamespace, "the event's own name is kept for matching")
				assert.Equal(t, "a", change.SourceNamespace.Collection)
			}
		})
	}
}

// claimCatalog records the claims of a failColls migration.
type claimCatalog struct {
	*mockCatalog

	claims   []catalog.Namespace
	saved    []bool
	claimErr error
}

func (c *claimCatalog) CollectionClaimed(_, _ string) bool { return false }

func (c *claimCatalog) ClaimCollection(_ context.Context, ns catalog.Namespace, save bool) error {
	c.claims = append(c.claims, ns)
	c.saved = append(c.saved, save)

	return c.claimErr
}

func TestDispatchDML_FailCollsClaimsBeforeTheFirstWrite(t *testing.T) {
	t.Parallel()

	for name, claimErr := range map[string]error{
		"claimed":   nil,
		"collision": &catalog.TargetDatabaseError{Err: catalog.NamespaceCollisionError{Namespaces: []string{"shop.a"}}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			cat := &claimCatalog{
				mockCatalog: &mockCatalog{resolution: catalog.CollisionFailCollections}, claimErr: claimErr,
			}
			r := newDDLTestRepl(t, cat)
			change := makeChangeEvent(bson.D{{Key: "_id", Value: 1}}, catalog.Namespace{Database: "shop", Collection: "a"})
			change.OperationType = Insert
			change.ClusterTime = bson.Timestamp{T: 30}

			var lastRouted bson.Timestamp
			ok := r.dispatchDML(t.Context(), change, &lastRouted)

			require.Equal(t, []catalog.Namespace{{Database: "shop", Collection: "a"}}, cat.claims)
			assert.Equal(t, []bool{true}, cat.saved, "the claim is saved before the write is routed")
			if claimErr != nil {
				require.False(t, ok)
				require.ErrorIs(t, r.Status().Err, claimErr)
				assert.True(t, lastRouted.IsZero(), "nothing is routed after a failed claim")

				return
			}

			require.True(t, ok)
			assert.Equal(t, change.ClusterTime, lastRouted)
		})
	}
}

// movedCatalog holds shop.a under one source UUID, as copied by the clone and
// claimed under failColls, and records whether every routed event was
// committed when a new UUID is set.
type movedCatalog struct {
	*mockCatalog

	uuid    *bson.Binary
	pool    func() *workerPool
	drained []bool
}

func (c *movedCatalog) CollectionUUID(db, coll string) (*bson.Binary, bool) {
	if db != "shop" || coll != "a" {
		return nil, false
	}

	return c.uuid, true
}

func (c *movedCatalog) SetCollectionUUID(_ context.Context, _, _ string, uuid *bson.Binary) {
	drained := true
	for _, w := range c.pool().workers {
		drained = drained && w.eventsCommitted.Load() == w.eventsRouted.Load()
	}

	c.drained = append(c.drained, drained)
	c.uuid = uuid
}

func (c *movedCatalog) UUIDMap() catalog.UUIDMap {
	return catalog.UUIDMap{hex.EncodeToString(c.uuid.Data): {Database: "shop", Collection: "a"}}
}

func (c *movedCatalog) CollectionClaimed(_, _ string) bool { return true }

// On a sharded 8.3 source movePrimary gives shop.a a new UUID with no event:
// its first insert after the move carries it. A move after the clone window
// takes the UUID once every earlier write is applied; one inside the window
// stops the migration.
func TestDispatchDML_MovedCollectionUnderANewUUID(t *testing.T) {
	t.Parallel()

	ns := catalog.Namespace{Database: "shop", Collection: "a"}
	oldUUID := &bson.Binary{Subtype: 4, Data: []byte("0123456789abcdef")}
	newUUID := &bson.Binary{Subtype: 4, Data: []byte("fedcba9876543210")}
	cloneFinish := bson.Timestamp{T: 10}

	for _, resolution := range []catalog.CollisionResolution{
		catalog.CollisionFailDatabases, catalog.CollisionFailCollections,
	} {
		for name, placed := range map[string]bson.Timestamp{
			"moved after the clone window":  {T: 25},
			"moved inside the clone window": {T: 5},
		} {
			t.Run(string(resolution)+"/"+name, func(t *testing.T) {
				t.Parallel()

				cat := &movedCatalog{mockCatalog: &mockCatalog{resolution: resolution}, uuid: oldUUID}
				r := newDDLTestRepl(t, cat)
				cat.pool = func() *workerPool { return r.pool }
				r.sourceIsSharded = true
				r.cloneFinishTS = cloneFinish
				r.uuidMap = cat.UUIDMap()
				r.placementTime = func(context.Context, string) (bson.Timestamp, error) { return placed, nil }

				insert := func(id int, uuid *bson.Binary, ts bson.Timestamp) *ChangeEvent {
					change := makeChangeEvent(bson.D{{Key: "_id", Value: id}}, ns)
					change.OperationType = Insert
					change.CollectionUUID = uuid
					change.ClusterTime = ts

					return change
				}

				var lastRouted bson.Timestamp
				require.True(t, r.dispatchDML(t.Context(), insert(1, oldUUID, bson.Timestamp{T: 20}), &lastRouted))

				moved := insert(2, newUUID, bson.Timestamp{T: 30})
				ok := r.dispatchDML(t.Context(), moved, &lastRouted)

				if placed.After(cloneFinish) {
					require.True(t, ok)
					assert.Equal(t, []bool{true}, cat.drained,
						"every write of the old UUID is applied before the catalog stops knowing it")
					assert.Equal(t, newUUID, cat.uuid)
					assert.Equal(t, moved.ClusterTime, r.Status().ResumePoint,
						"a restore holding the new UUID resumes at the event that carried it")
					assert.Equal(t, moved.ClusterTime, lastRouted)

					return
				}

				require.False(t, ok)
				require.ErrorContains(t, r.Status().Err, "belongs to a collection the migration never created or copied")
				assert.Empty(t, cat.drained, "a move inside the clone window is no evidence of the generation")
			})
		}
	}
}

// A rename the server applied but whose reply was lost is retried and finds
// its old name gone; the saved target state tells the outcome.
func TestApplyDDL_RenameSourceMissingOnFirstDelivery(t *testing.T) {
	t.Parallel()

	notFound := mongo.CommandError{Code: 26, Name: "NamespaceNotFound", Message: "source collection does not exist"}
	ddlTS := bson.Timestamp{T: 20}
	for _, tt := range []struct {
		name       string
		before     map[string]mdb.NamespaceState
		after      map[string]mdb.NamespaceState
		reconciled bool
		ambiguous  bool
	}{
		{
			name:       "applied, reply lost",
			before:     map[string]mdb.NamespaceState{"shop.a": present(1)},
			after:      map[string]mdb.NamespaceState{"shop.b": present(1)},
			reconciled: true,
		},
		{name: "never on the target", before: nil, after: nil},
		{
			name:      "vanished",
			before:    map[string]mdb.NamespaceState{"shop.a": present(1)},
			after:     nil,
			ambiguous: true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cat := &ddlCatalog{mockCatalog: &mockCatalog{}, states: tt.before, renameErr: notFound}
			cat.onRename = func() { cat.states = tt.after }
			r := newDDLTestRepl(t, cat)

			ok := r.applyDDL(t.Context(), renameChange(t, ddlTS, testToken(ddlTS, 1), "shop", "b"))
			if tt.ambiguous {
				require.False(t, ok)
				require.ErrorIs(t, r.Status().Err, ErrAmbiguousRename)

				return
			}

			require.True(t, ok)
			require.NoError(t, r.Status().Err)
			assert.Equal(t, tt.reconciled, cat.reconciled == 1, "the catalog follows an applied rename")
		})
	}
}

func TestMatchDDLGeneration_CloneCopiedAfterTheEvent(t *testing.T) {
	t.Parallel()

	u1 := testUUID(1)
	uuidMap := catalog.UUIDMap{hex.EncodeToString(u1.Data): {Database: "shop", Collection: "c"}}
	r := &Repl{
		catalog:       &mockCatalog{addedAt: bson.Timestamp{T: 30}},
		cloneFinishTS: bson.Timestamp{T: 50},
	}
	rename := func(ts uint32, to string) *ChangeEvent {
		return &ChangeEvent{
			OperationType: Rename, ClusterTime: bson.Timestamp{T: ts}, CollectionUUID: u1,
			Namespace: catalog.Namespace{Database: "shop", Collection: "a"},
			Event: RenameEvent{OperationDescription: renameOpDesc{
				To: catalog.Namespace{Database: "shop", Collection: to},
			}},
		}
	}

	assert.Equal(t, generationSkipped, r.matchDDLGeneration(uuidMap, rename(20, "b")),
		"a rename before the copy is reflected by it")
	assert.Equal(t, generationSkipped, r.matchDDLGeneration(uuidMap, rename(30, "b")),
		"so is one at the cluster time the clone captured")
	assert.Equal(t, generationActs, r.matchDDLGeneration(uuidMap, rename(40, "b")),
		"a rename after the copy acts on the copy's name")
}

// A view has no source UUID, so its events go by name. One older than the copy
// of a collection that took the name must not reach that copy.
func TestMatchDDLGeneration_CollectionTookViewName(t *testing.T) {
	t.Parallel()

	copiedAt := bson.Timestamp{T: 30}
	for _, tt := range []struct {
		name string
		held *bson.Binary // the UUID the catalog holds under the name
		ts   uint32
		want generation
	}{
		{name: "before the copy", held: testUUID(1), ts: 20, want: generationSkipped},
		{name: "at the time of the copy", held: testUUID(1), ts: 30, want: generationSkipped},
		{name: "after the copy", held: testUUID(1), ts: 40, want: generationActs},
		{name: "after the clone window", held: testUUID(1), ts: 60, want: generationActs},
		{name: "no collection under the name", ts: 20, want: generationActs},
	} {
		for _, op := range []OperationType{Create, Modify, Drop} {
			t.Run(tt.name+"/"+string(op), func(t *testing.T) {
				t.Parallel()

				r := &Repl{
					catalog: &mockCatalog{
						collectionUUIDResult: tt.held, collectionUUIDExists: tt.held != nil, addedAt: copiedAt,
					},
					cloneFinishTS: bson.Timestamp{T: 50},
				}

				assert.Equal(t, tt.want, r.matchDDLGeneration(nil, &ChangeEvent{
					OperationType: op, ClusterTime: bson.Timestamp{T: tt.ts},
					Namespace: catalog.Namespace{Database: "shop", Collection: "v"},
				}))
			})
		}
	}
}

// A rename attempt whose reply is lost is followed by an attempt judged as a
// replay of the pending event: applied, it sends nothing more.
func TestApplyDDL_RetryAfterLostReplyIsJudgedAsReplay(t *testing.T) {
	t.Parallel()

	ddlTS := bson.Timestamp{T: 20}
	cat := &ddlCatalog{
		mockCatalog: &mockCatalog{},
		states:      map[string]mdb.NamespaceState{"shop.a": present(1)},
		renameErr:   mongo.CommandError{Code: 189, Name: "PrimarySteppedDown", Message: "reply lost"},
	}
	cat.onRename = func() { cat.states = map[string]mdb.NamespaceState{"shop.b": present(1)} }
	r := newDDLTestRepl(t, cat)

	require.True(t, r.applyDDL(t.Context(), renameChange(t, ddlTS, testToken(ddlTS, 1), "shop", "b")))
	require.NoError(t, r.Status().Err)
	assert.Equal(t, 1, cat.renames, "the applied rename is not sent again")
	assert.Equal(t, 1, cat.reconciled)
}

func TestJudgeRename_DestinationClearedForTheRename(t *testing.T) {
	t.Parallel()

	cat := &ddlCatalog{mockCatalog: &mockCatalog{}, states: map[string]mdb.NamespaceState{"shop.a": present(1)}}
	r := newDDLTestRepl(t, cat)
	outcome, err := r.judgeRename(t.Context(), &PendingDDL{
		Op: Rename, DB: "shop", Coll: "a", ToDB: "archive", ToColl: "b",
		Pre: []TargetNamespace{{DB: "shop", Coll: "a", State: present(1)}, {DB: "archive", Coll: "b", State: present(7)}},
	})
	require.NoError(t, err)
	assert.Equal(t, renameNotStarted, outcome, "the migration's own destination dropped, the rename itself not run")
}

func TestHandleInvalidate_ExpectedSavesItsToken(t *testing.T) {
	t.Parallel()

	token := testToken(bson.Timestamp{T: 123, I: 1}, 1)
	for _, ver := range []mdb.ServerVersion{{7, 0, 0, 0}, {8, 0, 0, 0}} {
		r := newInvalidateTestRepl(true, ver)
		r.armExpectedMovePrimaryInvalidate()
		change := &ChangeEvent{ID: token, OperationType: Invalidate, ClusterTime: bson.Timestamp{T: 123, I: 1}}
		require.NoError(t, r.handleInvalidate(t.Context(), change, &mockPool{}))
		assert.Equal(t, token, r.resumeToken, "a restore resumes after the accepted invalidate")
		assert.True(t, r.resumeTokenInvalidate)
	}
}

// A pending save that failed leaves nothing pending in memory: a resume in
// this process saves the event again before sending it, instead of taking it
// for one a checkpoint holds.
func TestApplyDDL_FailedPendingSaveIsSavedAgainOnResume(t *testing.T) {
	t.Parallel()

	predTS, ddlTS := bson.Timestamp{T: 20, I: 1}, bson.Timestamp{T: 20, I: 2}
	predecessor, own := testToken(predTS, 1), testToken(ddlTS, 2)
	cat := &ddlCatalog{mockCatalog: &mockCatalog{}, states: map[string]mdb.NamespaceState{"shop.a": present(1)}}
	r := newDDLTestRepl(t, cat)
	r.lastHandled, r.lastHandledTS = predecessor, predTS
	r.resumePoint = bson.Timestamp{T: 10}
	saved := testToken(bson.Timestamp{T: 15}, 1)
	r.resumeToken, r.resumeTokenTS = saved, bson.Timestamp{T: 15}

	r.SetCheckpointSaver(func(context.Context) error { return errors.New("checkpoint outcome could not be confirmed") })
	require.False(t, r.applyDDL(t.Context(), renameChange(t, ddlTS, own, "shop", "b")))
	assert.Nil(t, r.pending, "an unsaved event is not pending")
	assert.Equal(t, saved, r.resumeToken, "the resume position stays the saved one")

	var saves []*Checkpoint
	r.SetCheckpointSaver(func(context.Context) error {
		saves = append(saves, r.Checkpoint())

		return nil
	})
	cat.onRename = func() { require.Len(t, saves, 1, "the rename is sent only after its pending save") }
	require.True(t, r.applyDDL(t.Context(), renameChange(t, ddlTS, own, "shop", "b")))
	require.Equal(t, 1, cat.renames)
	require.NotNil(t, saves[0].PendingDDL)
}

// On an invalidate the first InvalidResumeToken reopens with startAfter; a
// refusal of that reopen too is terminal until an event is queued.
func TestReadPosition_InvalidateTokenRejectedTwiceIsTerminal(t *testing.T) {
	t.Parallel()

	rejected := mongo.CommandError{Code: 260, Name: "InvalidResumeToken"}
	pos := &readPosition{start: streamStart{token: testToken(bson.Timestamp{T: 4}, 1), invalidated: true}}
	pos.invalidated = true

	assert.False(t, isChangeStreamUnrecoverable(pos.watchError(rejected)), "the first rejection reopens")
	assert.True(t, isChangeStreamUnrecoverable(pos.watchError(rejected)), "startAfter refused too")

	pos.queued(testToken(bson.Timestamp{T: 5}, 1), true)
	assert.False(t, isChangeStreamUnrecoverable(pos.watchError(rejected)), "a new invalidate reopens again")

	pos.queued(testToken(bson.Timestamp{T: 6}, 1), false)
	assert.True(t, isChangeStreamUnrecoverable(pos.watchError(rejected)), "not on an invalidate")
}

// testToken builds a resume token whose KeyString starts with ts, followed by
// tag so that tokens of one cluster time differ.
func testToken(ts bson.Timestamp, tag byte) bson.Raw {
	key := make([]byte, 10)
	key[0] = 0x82
	binary.BigEndian.PutUint32(key[1:5], ts.T)
	binary.BigEndian.PutUint32(key[5:9], ts.I)
	key[9] = tag

	raw, err := bson.Marshal(bson.D{{Key: "_data", Value: hex.EncodeToString(key)}})
	if err != nil {
		panic(err)
	}

	return raw
}

func present(uuid byte) mdb.NamespaceState {
	return mdb.NamespaceState{Exists: true, UUID: testUUID(uuid)}
}

func newDDLTestRepl(t *testing.T, cat Catalog) *Repl {
	t.Helper()

	// A failed event parks a pause goroutine until doneCh closes. No
	// execution closes it here: the test does.
	doneCh := make(chan struct{})
	t.Cleanup(func() { close(doneCh) })

	return &Repl{
		catalog: cat, resolver: sel.Resolver{},
		pool:      makeTestPoolLive(t, []bulkWriter{&mockBulkWriter{}}),
		claimedAt: map[string]bson.Timestamp{"shop": {}, "archive": {}},
		startTime: time.Now(), pauseCh: make(chan struct{}), doneCh: doneCh,
	}
}

// renameChange builds the source event of a rename of shop.a.
func renameChange(t *testing.T, ts bson.Timestamp, id bson.Raw, toDB, to string) *ChangeEvent {
	t.Helper()

	raw, err := bson.Marshal(bson.D{
		{Key: "_id", Value: id},
		{Key: "operationType", Value: Rename},
		{Key: "clusterTime", Value: ts},
		{Key: "ns", Value: bson.D{{Key: "db", Value: "shop"}, {Key: "coll", Value: "a"}}},
		{Key: "operationDescription", Value: bson.D{
			{Key: "to", Value: bson.D{{Key: "db", Value: toDB}, {Key: "coll", Value: to}}},
		}},
	})
	require.NoError(t, err)

	change := &ChangeEvent{RawData: raw}
	require.NoError(t, parseEventHeader(raw, &change.EventHeader))

	return change
}

// indexChange builds the source event of a collMod of the index x_1 of shop.a.
func indexChange(t *testing.T, ts bson.Timestamp, id bson.Raw, uuid *bson.Binary, option bson.E) *ChangeEvent {
	t.Helper()

	event := bson.D{
		{Key: "_id", Value: id},
		{Key: "operationType", Value: Modify},
		{Key: "clusterTime", Value: ts},
		{Key: "ns", Value: bson.D{{Key: "db", Value: "shop"}, {Key: "coll", Value: "a"}}},
		{Key: "operationDescription", Value: bson.D{
			{Key: "index", Value: bson.D{{Key: "name", Value: "x_1"}, option}},
		}},
	}
	if uuid != nil {
		event = append(event, bson.E{Key: "collectionUUID", Value: uuid})
	}

	raw, err := bson.Marshal(event)
	require.NoError(t, err)

	change := &ChangeEvent{RawData: raw}
	require.NoError(t, parseEventHeader(raw, &change.EventHeader))

	return change
}

func testUUID(b byte) *bson.Binary {
	return &bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte{b, b, b, b, b, b, b, b, b, b, b, b, b, b, b, b}}
}
