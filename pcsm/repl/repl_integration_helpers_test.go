//go:build integration

package repl //nolint:testpackage // Integration tests exercise unexported change replication internals.

import (
	"context"
	"net"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/util"
)

func runReplIntegrationTest(t *testing.T, fn func(context.Context)) {
	t.Helper()

	require.NoError(t, util.CtxWithTimeout(t.Context(), 3*time.Minute, func(ctx context.Context) error {
		fn(ctx)

		return nil
	}))
}

func disconnectReplTestClient(ctx context.Context, t *testing.T, client *mongo.Client) {
	t.Helper()

	require.NoError(t, util.CtxWithTimeout(context.WithoutCancel(ctx), 10*time.Second, client.Disconnect))
}

func newReplTestReplicaSet(ctx context.Context, t *testing.T) string {
	t.Helper()

	mongoVersion := os.Getenv("MONGO_VERSION")
	if mongoVersion == "" {
		mongoVersion = "8.0.29-13"
	}

	mongod, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		Image:        "percona/percona-server-mongodb:" + mongoVersion,
		ExposedPorts: []string{"27017/tcp"},
		Cmd: []string{
			"mongod", "--quiet", "--bind_ip_all", "--dbpath", "/data/db",
			"--wiredTigerCacheSizeGB", "0.5",
			"--replSet", "rs0", "--port", "27017",
			"--setParameter", "enableTestCommands=1",
		},
		WaitingFor: wait.ForLog("Waiting for connections").WithStartupTimeout(60 * time.Second),
		Started:    true,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, util.CtxWithTimeout(context.WithoutCancel(ctx), 10*time.Second,
			func(cleanupCtx context.Context) error {
				return mongod.Terminate(cleanupCtx)
			},
		))
	})

	exitCode, _, err := mongod.Exec(ctx, []string{
		"mongosh", "--quiet", "--eval",
		"rs.initiate({_id:'rs0', members:[{_id:0, host:'localhost:27017'}]})",
	})
	require.NoError(t, err)
	require.Zero(t, exitCode)

	host, err := mongod.Host(ctx)
	require.NoError(t, err)
	mappedPort, err := mongod.MappedPort(ctx, "27017/tcp")
	require.NoError(t, err)

	uri := "mongodb://" + net.JoinHostPort(host, mappedPort.Port()) + "/?directConnection=true"
	probe, err := mongo.Connect(
		options.Client().
			ApplyURI(uri).
			SetServerSelectionTimeout(30 * time.Second),
	)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, util.CtxWithTimeout(context.WithoutCancel(ctx), 10*time.Second, probe.Disconnect))
	}()
	require.NoError(t, probe.Ping(ctx, readpref.Primary()))
	_, err = probe.Database("pcsm_readiness").Collection("ready").
		InsertOne(ctx, bson.D{{Key: "_id", Value: "primary"}})
	require.NoError(t, err)
	_, err = mdb.AdvanceClusterTime(ctx, probe)
	require.NoError(t, err)
	require.NoError(t, probe.Database("pcsm_readiness").Drop(ctx))

	return uri
}

// startTestWatch runs watchChangeEvents from startAt until ctx ends and returns
// its events. The test ends only after the watcher did.
func startTestWatch(ctx context.Context, t *testing.T, r *Repl, startAt bson.Timestamp) <-chan *ChangeEvent {
	t.Helper()

	changeCh := make(chan *ChangeEvent)
	watchErr := make(chan error, 1)
	go func() {
		watchErr <- r.watchChangeEvents(ctx,
			options.ChangeStream().SetStartAtOperationTime(&startAt), changeCh, nil)
	}()

	t.Cleanup(func() {
		require.NoError(t, util.CtxWithTimeout(context.WithoutCancel(ctx), 10*time.Second,
			func(cleanupCtx context.Context) error {
				return drainTestWatch(cleanupCtx, changeCh, watchErr)
			}))
	})

	return changeCh
}

// drainTestWatch discards events until the watcher returns.
func drainTestWatch(ctx context.Context, changeCh <-chan *ChangeEvent, watchErr <-chan error) error {
	for {
		select {
		case <-changeCh:
		case err := <-watchErr:
			if err == nil || errors.Is(err, context.Canceled) {
				return nil
			}

			return errors.Wrap(err, "watchChangeEvents stopped")
		case <-ctx.Done():
			return errors.Wrap(ctx.Err(), "watchChangeEvents did not stop after cancellation")
		}
	}
}
