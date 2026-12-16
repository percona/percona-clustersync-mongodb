package repl //nolint:testpackage // Exercises the DDL path of the dispatcher.

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

// A DDL event whose namespace the target can't hold under the mapping fails
// the migration before the catalog is called, so no target database is checked,
// dropped or written. Source database a maps to a 30-byte name: a 210-byte
// collection is 212 bytes on the source and 241 on the target.
func TestApplyDDL_RefusesTargetNamespaceTooLong(t *testing.T) {
	t.Parallel()

	resolver, err := sel.NewResolver(nil, nil, map[string]string{"a": strings.Repeat("t", 30)})
	require.NoError(t, err)

	sharded := strings.Repeat("c", 210)    // 241 bytes on the target
	shardedMax := strings.Repeat("c", 204) // 235 bytes on the target
	tooLong := strings.Repeat("c", 225)    // 256 bytes on the target

	ns := func(db, coll string) bson.D { return bson.D{{"db", db}, {"coll", coll}} }

	renameOf := func(from, to string) bson.D {
		return bson.D{
			{"operationType", Rename},
			{"ns", ns("a", from)},
			{"operationDescription", bson.D{{"to", ns("a", to)}}},
		}
	}
	indexBuild := func(names ...string) bson.D {
		indexes := make(bson.A, 0, len(names))
		for _, name := range names {
			indexes = append(indexes, bson.D{{"v", 2}, {"key", bson.D{{"v", 1}}}, {"name", name}})
		}

		return bson.D{
			{"operationType", CreateIndexes},
			{"ns", ns("a", tooLong)},
			{"operationDescription", bson.D{{"indexes", indexes}}},
		}
	}

	for _, tt := range []struct {
		name          string
		event         bson.D
		targetSharded bool
		// held is the catalog's collections, each with whether it is sharded.
		held    map[string]bool
		wantErr string
	}{
		{
			name:    "create",
			event:   bson.D{{"operationType", Create}, {"ns", ns("a", tooLong)}},
			wantErr: "is 256 bytes long, the limit is 255",
		},
		{
			name: "rename into a mapped database",
			event: bson.D{
				{"operationType", Rename},
				{"ns", ns("u", "c")},
				{"operationDescription", bson.D{{"to", ns("a", tooLong)}}},
			},
			held:    map[string]bool{"u.c": false},
			wantErr: "is 256 bytes long, the limit is 255",
		},
		{
			name:    "index build",
			event:   indexBuild("_id_", "v_1"),
			wantErr: "is 256 bytes long, the limit is 255",
		},
		{
			name:  "index build of _id only, which sends nothing",
			event: indexBuild("_id_"),
		},
		{
			name: "shardCollection on a sharded target",
			event: bson.D{
				{"operationType", ShardCollection},
				{"ns", ns("a", sharded)},
				{"operationDescription", bson.D{{"shardKey", bson.D{{"_id", 1}}}}},
			},
			targetSharded: true,
			wantErr:       "is 241 bytes long, the limit is 235",
		},
		{
			name: "shardCollection on a replica set target",
			event: bson.D{
				{"operationType", ShardCollection},
				{"ns", ns("a", sharded)},
				{"operationDescription", bson.D{{"shardKey", bson.D{{"_id", 1}}}}},
			},
		},
		{
			name:  "create in an unmapped database",
			event: bson.D{{"operationType", Create}, {"ns", ns("u", tooLong)}},
		},
		{
			name: "time-series create, skipped as before",
			event: bson.D{
				{"operationType", Create},
				{"ns", ns("a", tooLong)},
				{"operationDescription", bson.D{{"viewOn", "system.buckets." + tooLong}}},
			},
		},
		{
			// The name makes the mapping invalid, also where the migration
			// creates nothing (see TestApplyDDL_RefusesNamespaceTooLongBeforeFirstUse).
			name:    "drop",
			event:   bson.D{{"operationType", Drop}, {"ns", ns("a", tooLong)}},
			wantErr: "is 256 bytes long, the limit is 255",
		},
		{
			name:          "rename of a sharded collection, over the sharded limit",
			event:         renameOf("c", sharded),
			targetSharded: true,
			held:          map[string]bool{"a.c": true},
			wantErr:       "is 241 bytes long, the limit is 235",
		},
		{
			name:          "rename of a sharded collection, at the sharded limit",
			event:         renameOf("c", shardedMax),
			targetSharded: true,
			held:          map[string]bool{"a.c": true},
		},
		{
			name:          "rename of an unsharded collection on a sharded target",
			event:         renameOf("c", sharded),
			targetSharded: true,
			held:          map[string]bool{"a.c": false},
		},
		{
			name:  "rename of a sharded collection on a replica set target",
			event: renameOf("c", sharded),
			held:  map[string]bool{"a.c": true},
		},
		{
			// The source renamed old to intermediate to final before the
			// clone's inventory: the catalog holds the collection at final
			// only, so replaying the first rename addresses nothing.
			name:          "replayed rename of a collection the target doesn't hold",
			event:         renameOf("old", sharded),
			targetSharded: true,
			held:          map[string]bool{"a.final": true},
		},
		{
			// Not held, so the destination takes the unsharded limit.
			name:          "replayed rename of a collection the target doesn't hold, over the limit",
			event:         renameOf("old", tooLong),
			targetSharded: true,
			held:          map[string]bool{"a.final": true},
			wantErr:       "is 256 bytes long, the limit is 255",
		},
	} {
		for _, resolution := range []catalog.CollisionResolution{
			catalog.CollisionFailDatabases, catalog.CollisionDropDatabases, catalog.CollisionFailCollections,
		} {
			t.Run(tt.name+"/"+string(resolution), func(t *testing.T) {
				t.Parallel()

				cat := &mockCatalog{resolution: resolution}
				cat.held = tt.held
				pool := makeTestPoolLiveWithParent(t, t.Context(), []bulkWriter{&mockBulkWriter{}},
					func() bulkWriter { return &mockBulkWriter{} })
				before := bson.Timestamp{T: 10}
				eventTS := bson.Timestamp{T: 20}
				r := &Repl{
					catalog: cat, pool: pool, resolver: resolver, targetIsSharded: tt.targetSharded,
					checkpointOpTime: before, lastReplicatedOpTime: before,
					pauseCh: make(chan struct{}), doneCh: make(chan struct{}),
					recordedAt: map[string]bson.Timestamp{},
				}
				defer close(r.doneCh)

				raw, err := bson.Marshal(append(bson.D{{"clusterTime", eventTS}}, tt.event...))
				require.NoError(t, err)
				change := &ChangeEvent{RawData: raw}
				require.NoError(t, parseEventHeader(raw, &change.EventHeader))

				applied := r.applyDDL(t.Context(), change)

				status := r.Status()
				if tt.wantErr == "" {
					require.True(t, applied, "%v", status.Err)
					require.NoError(t, status.Err)
					require.Equal(t, eventTS, status.CheckpointOpTime)

					// A later event still replays.
					later := bson.Timestamp{T: 30}
					raw, err := bson.Marshal(bson.D{
						{"clusterTime", later}, {"operationType", Create}, {"ns", ns("a", "later")},
					})
					require.NoError(t, err)
					next := &ChangeEvent{RawData: raw}
					require.NoError(t, parseEventHeader(raw, &next.EventHeader))
					require.True(t, r.applyDDL(t.Context(), next), "%v", r.Status().Err)
					require.Equal(t, later, r.Status().CheckpointOpTime)

					return
				}

				require.False(t, applied)
				require.ErrorContains(t, status.Err, "invalid namespace mapping: target namespace")
				require.ErrorContains(t, status.Err, tt.wantErr)
				assert.Equal(t, before, status.CheckpointOpTime)
				assert.Zero(t, status.EventsApplied)
				assert.Empty(t, cat.mappingChecks, "the gate must not be called")
				assert.Zero(t, cat.useDatabaseCalls, "the database check must not run")
				assert.Zero(t, cat.dropCollectionCalls)
				assert.False(t, cat.createCollectionCalled)
				assert.Zero(t, cat.renameCalls)
				assert.False(t, cat.shardCollectionCalled)
			})
		}
	}
}

// Under a failing resolution a rename out of the scope writes only at its old
// name, which drops the migration's copy: an excluded destination too long
// for the target is neither checked nor gated.
func TestApplyDDL_RenameOutOfScopeIgnoresExcludedDestinationLength(t *testing.T) {
	t.Parallel()

	tooLong := strings.Repeat("c", 225) // 256 bytes on the target

	resolver, err := sel.NewResolver(nil, []string{"a." + tooLong}, map[string]string{"a": strings.Repeat("t", 30)})
	require.NoError(t, err)

	cat := &mockCatalog{resolution: catalog.CollisionFailDatabases}
	pool := makeTestPoolLiveWithParent(t, t.Context(), []bulkWriter{&mockBulkWriter{}},
		func() bulkWriter { return &mockBulkWriter{} })
	eventTS := bson.Timestamp{T: 20}
	r := &Repl{
		catalog: cat, pool: pool, resolver: resolver,
		checkpointOpTime: bson.Timestamp{T: 10}, lastReplicatedOpTime: bson.Timestamp{T: 10},
		pauseCh: make(chan struct{}), doneCh: make(chan struct{}),
		recordedAt: map[string]bson.Timestamp{},
	}

	raw, err := bson.Marshal(bson.D{
		{"clusterTime", eventTS},
		{"operationType", Rename},
		{"ns", bson.D{{"db", "a"}, {"coll", "c"}}},
		{"operationDescription", bson.D{{"to", bson.D{{"db", "a"}, {"coll", tooLong}}}}},
	})
	require.NoError(t, err)

	change := &ChangeEvent{RawData: raw}
	require.NoError(t, parseEventHeader(raw, &change.EventHeader))

	applied := r.applyDDL(t.Context(), change)
	status := r.Status()

	require.True(t, applied, "%v", status.Err)
	require.NoError(t, status.Err)
	assert.Equal(t, eventTS, status.CheckpointOpTime)
	assert.Equal(t, [][]string{{"a"}}, cat.mappingChecks)
	assert.Equal(t, 1, cat.useDatabaseCalls)
	assert.Equal(t, 1, cat.dropCollectionCalls, "the migration's copy is dropped")
	assert.Equal(t, "c", cat.dropCollectionColl)
	assert.Zero(t, cat.renameCalls)
}
