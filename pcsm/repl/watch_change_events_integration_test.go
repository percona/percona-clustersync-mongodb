//go:build integration

package repl //nolint:testpackage // Integration tests exercise unexported change replication internals.

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"

	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/util"
)

type monitoredWriteOutcome[T any] struct {
	result T
	err    error
}

//nolint:paralleltest // MongoDB testcontainers are serialized to avoid Docker resource contention.
func TestWatchChangeEvents_EmitsMonotonicTimestampsWhenWritesCommitAroundAppendOplogNote(t *testing.T) {
	runReplIntegrationTest(t, func(setupCtx context.Context) {
		// Given
		mongoURI := newReplTestReplicaSet(setupCtx, t)

		writeClient, err := mongo.Connect(
			options.Client().
				ApplyURI(mongoURI).
				SetServerSelectionTimeout(30 * time.Second).
				SetWriteConcern(writeconcern.Majority()),
		)
		require.NoError(t, err)
		t.Cleanup(func() {
			disconnectReplTestClient(setupCtx, t, writeClient)
		})
		require.NoError(t, writeClient.Ping(setupCtx, nil))

		collection := writeClient.Database("watch_change_events_test").Collection("documents")
		insertResult, err := collection.InsertOne(setupCtx, bson.D{{"_id", "seed"}})
		require.NoError(t, err)
		require.True(t, insertResult.Acknowledged)

		startAt, err := mdb.AdvanceClusterTime(setupCtx, writeClient)
		require.NoError(t, err)

		deleteDone := make(chan monitoredWriteOutcome[*mongo.DeleteResult], 1)
		insertDone := make(chan monitoredWriteOutcome[*mongo.InsertOneResult], 1)
		var deleteCalls atomic.Int64
		var insertCalls atomic.Int64
		var appendStartedCalls atomic.Int64
		var appendSucceededCalls atomic.Int64
		commandMonitor := &event.CommandMonitor{
			Started: func(ctx context.Context, started *event.CommandStartedEvent) {
				if started.CommandName != "appendOplogNote" {
					return
				}

				appendNumber := appendStartedCalls.Add(1)
				if appendNumber != 1 {
					return
				}

				deleteCalls.Add(1)
				result, deleteErr := collection.DeleteOne(ctx, bson.D{{"_id", "seed"}})
				deleteDone <- monitoredWriteOutcome[*mongo.DeleteResult]{result: result, err: deleteErr}
			},
			Succeeded: func(ctx context.Context, succeeded *event.CommandSucceededEvent) {
				if succeeded.CommandName != "appendOplogNote" {
					return
				}

				appendNumber := appendSucceededCalls.Add(1)
				if appendNumber != 2 {
					return
				}

				insertCalls.Add(1)
				result, insertErr := collection.InsertOne(ctx, bson.D{{"_id", "after-second-note"}})
				insertDone <- monitoredWriteOutcome[*mongo.InsertOneResult]{result: result, err: insertErr}
			},
		}

		sourceClient, err := mongo.Connect(
			options.Client().
				ApplyURI(mongoURI).
				SetServerSelectionTimeout(30 * time.Second).
				SetMonitor(commandMonitor),
		)
		require.NoError(t, err)
		t.Cleanup(func() {
			disconnectReplTestClient(setupCtx, t, sourceClient)
		})
		require.NoError(t, sourceClient.Ping(setupCtx, nil))

		replOptions := &Options{ChangeStreamBatchSize: 1}
		replOptions.applyDefaults()
		r := &Repl{source: sourceClient, options: replOptions}

		require.NoError(t, util.CtxWithTimeout(setupCtx, 20*time.Second, func(watchCtx context.Context) error {
			changeEvents := startTestWatch(watchCtx, t, r, startAt)

			// When
			events := awaitTicksAfterWrites(watchCtx, t, changeEvents)

			// Then
			deleteOutcome := awaitSignal(watchCtx, t, deleteDone,
				"first appendOplogNote callback did not delete the seeded document")
			require.NoError(t, deleteOutcome.err)
			require.NotNil(t, deleteOutcome.result)
			require.True(t, deleteOutcome.result.Acknowledged)
			require.EqualValues(t, 1, deleteOutcome.result.DeletedCount)

			insertOutcome := awaitSignal(watchCtx, t, insertDone,
				"second appendOplogNote callback did not insert the overtaking document")
			require.NoError(t, insertOutcome.err)
			require.NotNil(t, insertOutcome.result)
			require.True(t, insertOutcome.result.Acknowledged)

			require.EqualValues(t, 1, deleteCalls.Load())
			require.EqualValues(t, 1, insertCalls.Load())
			for i := 1; i < len(events); i++ {
				require.Falsef(
					t,
					events[i-1].ClusterTime.After(events[i].ClusterTime),
					"event %d timestamp %v was followed by older event %d timestamp %v",
					i-1,
					events[i-1].ClusterTime,
					i,
					events[i].ClusterTime,
				)
			}

			return nil
		}))
	})
}

// awaitTicksAfterWrites returns the events up to the first tick that follows a
// delete and then an insert.
func awaitTicksAfterWrites(ctx context.Context, t *testing.T, changeEvents <-chan *ChangeEvent) []*ChangeEvent {
	t.Helper()

	var events []*ChangeEvent
	var sawDelete, sawInsert, tickAfterDelete, tickAfterInsert bool
	for !tickAfterDelete || !tickAfterInsert {
		change := awaitSignal(ctx, t, changeEvents,
			"watchChangeEvents did not emit the expected event sequence")
		events = append(events, change)

		switch change.OperationType { //nolint:exhaustive // only the choreographed DML and ticks matter
		case Delete:
			sawDelete = true
		case Insert:
			require.True(t, sawDelete, "Delete must precede Insert")
			sawInsert = true
		case advanceTimePseudoEvent:
			tickAfterDelete = sawDelete
			tickAfterInsert = sawInsert
		}
	}

	return events
}
