//go:build integration

package mdb //nolint:testpackage // Shares the package's container helpers.

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/percona/percona-clustersync-mongodb/config"
	"github.com/percona/percona-clustersync-mongodb/util"
)

// TestWaitForOpenWrites_SourceRefusesNote covers what refuses the oplog note
// while reads of the source still work (PCSM-408). The clone waits once per
// collection, so failing on one of these would fail a clone that could go on.
func TestWaitForOpenWrites_SourceRefusesNote(t *testing.T) {
	t.Parallel()

	setupCtx := context.Background()

	mongod, uri, startErr := startMongod(setupCtx, "--replSet", "rs0", "--setParameter", "enableTestCommands=1")
	if mongod != nil {
		t.Cleanup(func() { _ = mongod.Terminate(context.Background()) })
	}

	require.NoError(t, startErr)

	require.NoError(t, util.CtxWithTimeout(t.Context(), time.Minute, func(ctx context.Context) error {
		client, err := mongo.Connect(options.Client().ApplyURI(uri).SetDirect(true))
		require.NoError(t, err)

		defer func() {
			_ = client.Disconnect(ctx)
		}()

		admin := client.Database("admin")
		require.NoError(t, admin.RunCommand(ctx, bson.D{{"replSetInitiate", bson.D{
			{"_id", "rs0"},
			{"members", bson.A{bson.D{{"_id", 0}, {"host", "localhost:27017"}}}},
		}}}).Err())
		require.Eventually(t, func() bool {
			hello, helloErr := SayHello(ctx, client)

			return helloErr == nil && hello.IsWritablePrimary
		}, 30*time.Second, 100*time.Millisecond)

		// As a backup does. The server fails the note at once, it doesn't wait for the lock.
		t.Run("fsyncLock", func(t *testing.T) { //nolint:paralleltest // Locks the shared server.
			require.NoError(t, admin.RunCommand(ctx, bson.D{{"fsync", 1}, {"lock", true}}).Err())

			waited := make(chan error, 1)
			go func() { waited <- WaitForOpenWrites(ctx, client) }()

			select {
			case waitErr := <-waited:
				assert.Fail(t, "the wait ended while the source was locked", "%v", waitErr)
				waited <- nil
			case <-time.After(time.Second):
			}

			require.NoError(t, admin.RunCommand(ctx, bson.D{{"fsyncUnlock", 1}}).Err())
			require.NoError(t, <-waited)
		})

		for _, tc := range []struct {
			name string
			with bson.E
		}{
			// What mongos answers then.
			{name: "shard without a primary", with: bson.E{"errorCode", 133}},
			{name: "server shuts down", with: bson.E{"errorCode", 11600}},
			{name: "server shuts down while it waits for the majority", with: bson.E{
				"writeConcernError", bson.D{{"code", 11600}, {"errmsg", "shutdown"}},
			}},
		} {
			t.Run(tc.name, func(t *testing.T) { //nolint:paralleltest // Shares the server.
				sent := failCommand(ctx, t, client, "appendOplogNote", 1, tc.with)
				require.NoError(t, WaitForOpenWrites(ctx, client))
				assert.Equal(t, 1, sent(), "times failed")
			})
		}

		return nil
	}))
}

// TestListIndexes_MissingCollection tells a missing collection, which the driver
// lists no indexes for, from one that is there. The clone would otherwise copy
// one that is back after a source rollback without its indexes (PCSM-408).
//
//nolint:paralleltest // Server-wide failpoint on the shared server.
func TestListIndexes_MissingCollection(t *testing.T) {
	require.NoError(t, util.CtxWithTimeout(t.Context(), time.Minute, func(ctx context.Context) error {
		// With a timeout, as PCSM connects, the driver retries a read until then.
		client, err := mongo.Connect(options.Client().ApplyURI(integrationURI).SetTimeout(time.Minute))
		require.NoError(t, err)

		defer func() {
			_ = client.Disconnect(ctx)
		}()

		db := client.Database("pcsm_list_indexes")
		defer func() { _ = db.Drop(ctx) }()

		_, err = ListIndexes(ctx, client, db.Name(), "a")
		require.ErrorIs(t, err, ErrNotFound)

		require.NoError(t, db.CreateCollection(ctx, "a"))
		failed := failCommand(ctx, t, client, "listIndexes", 5, bson.E{"errorCode", 6})

		indexes, err := ListIndexes(ctx, client, db.Name(), "a")
		require.NoError(t, err, "HostUnreachable is retried")
		assert.Equal(t, 5, failed(), "times failed")
		require.Len(t, indexes, 1)
		assert.Equal(t, "_id_", indexes[0].Name)

		require.NoError(t, db.CreateView(ctx, "v", "a", mongo.Pipeline{}))
		_, err = ListIndexes(ctx, client, db.Name(), "v")
		require.ErrorIs(t, err, ErrNotFound, "a view took the name")

		return nil
	}))
}

// TestListIndexes_NameTakenAfterMissing lists a missing collection whose name
// another one takes right after. The check that tells of it fails once, and its
// retry must not return the indexes of the other collection.
//
//nolint:paralleltest // Server-wide failpoint on the shared server.
func TestListIndexes_NameTakenAfterMissing(t *testing.T) {
	require.NoError(t, util.CtxWithTimeout(t.Context(), time.Minute, func(ctx context.Context) error {
		admin, err := mongo.Connect(options.Client().ApplyURI(integrationURI))
		require.NoError(t, err)
		defer func() { _ = admin.Disconnect(ctx) }()

		db := admin.Database("pcsm_list_indexes_taken")
		defer func() { _ = db.Drop(ctx) }()

		listings := 0
		failed := func() int { return 0 }
		client, err := mongo.Connect(options.Client().ApplyURI(integrationURI).SetMonitor(&event.CommandMonitor{
			Started: func(_ context.Context, cmd *event.CommandStartedEvent) {
				if cmd.CommandName != "listIndexes" {
					return
				}
				listings++
				if listings == 2 {
					assert.NoError(t, db.CreateCollection(ctx, "a"))
					failed = failCommand(ctx, t, admin, "listIndexes", 1, bson.E{"errorCode", 6})
				}
			},
		}))
		require.NoError(t, err)
		defer func() { _ = client.Disconnect(ctx) }()

		_, err = ListIndexes(ctx, client, db.Name(), "a")
		require.ErrorIs(t, err, ErrNotFound)
		assert.Equal(t, 1, failed(), "times failed")

		return nil
	}))
}

// TestWaitForMovePrimary_NoneRuns looks for a movePrimary with a client of
// [Connect], whose read concern the lookup must not take over.
func TestWaitForMovePrimary_NoneRuns(t *testing.T) {
	t.Parallel()

	require.NoError(t, util.CtxWithTimeout(t.Context(), time.Minute, func(ctx context.Context) error {
		cfg := &config.Config{Source: integrationURI}
		cfg.MongoDB.OperationTimeout = 10 * time.Second

		client, err := Connect(ctx, integrationURI, cfg)
		require.NoError(t, err)

		defer func() { _ = client.Disconnect(ctx) }()

		require.NoError(t, WaitForMovePrimary(ctx, client, "db"))

		return nil
	}))
}

// failCommand makes the server fail the next times commands with an error. The
// returned func reports how many it failed and stops it.
func failCommand(
	ctx context.Context, t *testing.T, client *mongo.Client, command string, times int, with bson.E,
) func() int {
	t.Helper()

	configure := func(mode any) int {
		var res struct {
			Count int `bson:"count"` // of the times the fail point was hit before
		}
		require.NoError(t, client.Database("admin").RunCommand(ctx, bson.D{
			{"configureFailPoint", "failCommand"},
			{"mode", mode},
			{"data", bson.D{{"failCommands", bson.A{command}}, with}},
		}).Decode(&res))

		return res.Count
	}
	before := configure(bson.D{{"times", times}})

	return func() int { return configure("off") - before }
}
