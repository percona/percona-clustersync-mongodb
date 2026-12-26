//go:build integration

package mdb //nolint:testpackage // Shares the package's container helpers.

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/percona/percona-clustersync-mongodb/util"
)

// TestWaitForOpenWrites_SourceRefusesNote covers what refuses the oplog note
// while reads of the source still work (PCSM-408). The clone waits once per
// collection, so failing on one of these would fail a clone that could go on.
func TestWaitForOpenWrites_SourceRefusesNote(t *testing.T) {
	t.Parallel()

	setupCtx := context.Background()

	mongod, uri, err := startMongod(setupCtx, "--replSet", "rs0", "--setParameter", "enableTestCommands=1")
	if mongod != nil {
		t.Cleanup(func() { _ = mongod.Terminate(context.Background()) })
	}

	require.NoError(t, err)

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
			hello, err := SayHello(ctx, client)

			return err == nil && hello.IsWritablePrimary
		}, 30*time.Second, 100*time.Millisecond)

		// As a backup does. The server fails the note at once, it doesn't wait for the lock.
		t.Run("fsyncLock", func(t *testing.T) { //nolint:paralleltest // Locks the shared server.
			require.NoError(t, admin.RunCommand(ctx, bson.D{{"fsync", 1}, {"lock", true}}).Err())

			waited := make(chan error, 1)
			go func() { waited <- WaitForOpenWrites(ctx, client) }()

			select {
			case err := <-waited:
				assert.Fail(t, "the wait ended while the source was locked", "%v", err)
				waited <- nil
			case <-time.After(time.Second):
			}

			require.NoError(t, admin.RunCommand(ctx, bson.D{{"fsyncUnlock", 1}}).Err())
			require.NoError(t, <-waited)
		})

		// mongos answers this when a shard has no primary.
		t.Run("shard without a primary", func(t *testing.T) { //nolint:paralleltest // Shares the server.
			require.NoError(t, admin.RunCommand(ctx, bson.D{
				{"configureFailPoint", "failCommand"},
				{"mode", bson.D{{"times", 1}}},
				{"data", bson.D{{"failCommands", bson.A{"appendOplogNote"}}, {"errorCode", 133}}},
			}).Err())
			require.NoError(t, WaitForOpenWrites(ctx, client))
		})

		return nil
	}))
}
