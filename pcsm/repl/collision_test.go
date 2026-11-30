package repl //nolint:testpackage // Exercises dispatcher failure and resume-frontier internals.

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

func TestCollision_TargetDatabaseErrorsKeepResumeFloor(t *testing.T) {
	t.Parallel()

	// The benign DDL error filter matches the first two by name; none of the
	// three is transient. NotWritablePrimary is: it is retried, not failed.
	names := map[int32]string{
		26: "NamespaceNotFound", 215: "DatabaseDropPending", 13: "Unauthorized", 10107: "NotWritablePrimary",
	}

	for code, name := range names {
		transient := code == 10107
		for _, path := range []string{"dml_gate", "ddl_gate", "release"} {
			t.Run(fmt.Sprintf("%s_%s", path, name), func(t *testing.T) {
				t.Parallel()
				// A transient cause waits out the first retry delay; the run
				// context ends inside it, so nothing is applied or failed.
				timeout := 3 * time.Second
				if transient {
					timeout = time.Second
				}
				ctx, cancel := context.WithTimeout(t.Context(), timeout)
				defer cancel()
				cause := mongo.CommandError{Code: code, Name: name, Message: "target command rejected"}
				dbErr := &catalog.TargetDatabaseError{Err: cause}
				cat := &mockCatalog{resolution: catalog.CollisionFail}
				pool := makeTestPoolLiveWithParent(t, ctx, []bulkWriter{&mockBulkWriter{}},
					func() bulkWriter { return &mockBulkWriter{} })
				before := bson.Timestamp{T: 10}
				eventTS := bson.Timestamp{T: 20}
				r := &Repl{
					catalog: cat, pool: pool, nsFilter: sel.AllowAllFilter,
					checkpointOpTime: before, lastReplicatedOpTime: before,
					pauseCh: make(chan struct{}), doneCh: make(chan struct{}),
				}
				op := Create
				switch path {
				case "dml_gate":
					cat.useDatabaseErr = dbErr
					require.False(t, r.useDatabase(ctx, "shop"))
				case "ddl_gate", "release":
					if path == "release" {
						op = DropDatabase
						cat.recorded = map[string]struct{}{"shop": {}}
						cat.releaseErr = dbErr
					} else {
						cat.dropCollectionErr = dbErr
					}
					raw, err := bson.Marshal(bson.D{
						{Key: "operationType", Value: op},
						{Key: "clusterTime", Value: eventTS},
						{Key: "ns", Value: bson.D{{Key: "db", Value: "shop"}, {Key: "coll", Value: "orders"}}},
					})
					require.NoError(t, err)
					change := &ChangeEvent{RawData: raw}
					require.NoError(t, parseEventHeader(raw, &change.EventHeader))
					require.False(t, r.applyDDL(ctx, change))
				}
				status := r.Status()
				if transient {
					require.NoError(t, status.Err)
				} else {
					require.ErrorIs(t, status.Err, dbErr)
					var got mongo.CommandError
					require.ErrorAs(t, status.Err, &got)
					require.Equal(t, code, got.Code)
				}
				require.Equal(t, before, status.CheckpointOpTime)
				require.False(t, status.CheckpointOpTime.After(eventTS))
				require.Zero(t, status.EventsApplied)
				require.False(t, cat.createCollectionCalled)
				if path == "ddl_gate" {
					require.Equal(t, 1, cat.dropCollectionCalls)
				}
				if path == "release" {
					require.Equal(t, 1, cat.releaseCalls)
					require.Zero(t, cat.dropDatabaseCalls)
				}
			})
		}
	}
}

func TestCollision_RedeliveredDropDatabaseKeepsNewerGeneration(t *testing.T) {
	t.Parallel()

	for _, resolution := range []catalog.CollisionResolution{catalog.CollisionFail, catalog.CollisionDropDatabases} {
		t.Run(string(resolution), func(t *testing.T) {
			t.Parallel()
			cat := &mockCatalog{resolution: resolution, recorded: map[string]struct{}{"shop": {}}}
			r := &Repl{catalog: cat, nsFilter: sel.AllowAllFilter, recordedAt: map[string]bson.Timestamp{}}
			r.syncRecorded(bson.Timestamp{})
			drop := &ChangeEvent{
				OperationType: DropDatabase, Namespace: catalog.Namespace{Database: "shop"},
				ClusterTime: bson.Timestamp{T: 20},
			}

			// Given: the drop released shop, and an insert at T 30 used it again.
			require.NoError(t, r.applyDDLChange(t.Context(), drop))
			r.syncRecorded(drop.ClusterTime)
			require.NoError(t, cat.UseDatabase(t.Context(), "shop"))
			r.syncRecorded(bson.Timestamp{T: 30})

			// When: a reconnect redelivers the drop.
			require.NoError(t, r.applyDDLChange(t.Context(), drop))

			// Then: the newer generation is neither dropped nor released.
			require.Equal(t, 1, cat.releaseCalls)
			require.Zero(t, cat.dropDatabaseCalls)
			require.Contains(t, cat.RecordedDatabases(), "shop")
		})
	}
}

func TestCollision_SecondDropDatabaseAfterReleaseSendsNothing(t *testing.T) {
	t.Parallel()

	for _, resolution := range []catalog.CollisionResolution{catalog.CollisionFail, catalog.CollisionDropDatabases} {
		t.Run(string(resolution), func(t *testing.T) {
			t.Parallel()
			cat := &mockCatalog{resolution: resolution, recorded: map[string]struct{}{"shop": {}}}
			r := &Repl{catalog: cat, nsFilter: sel.AllowAllFilter}
			first := &ChangeEvent{
				OperationType: DropDatabase, Namespace: catalog.Namespace{Database: "shop"},
				ClusterTime: bson.Timestamp{T: 20},
			}
			require.NoError(t, r.applyDDLChange(t.Context(), first))
			require.Equal(t, 1, cat.releaseCalls)
			require.NotContains(t, cat.RecordedDatabases(), "shop")
			second := *first
			second.ClusterTime.I++
			require.NoError(t, r.applyDDLChange(t.Context(), &second))
			require.Equal(t, 1, cat.releaseCalls)
			require.Zero(t, cat.dropDatabaseCalls)
			require.Zero(t, cat.releaseRecordCalls)
			require.False(t, cat.dropCollectionCalled)
		})
	}
}
