//go:build integration

package catalog //nolint:testpackage // Integration tests inspect unexported catalog state.

import (
	"context"
	"fmt"
	"net"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

const testDB = "pcsm_test_catalog"

var (
	mongoURI       string //nolint:gochecknoglobals // test fixture set by TestMain
	targetMongoURI string //nolint:gochecknoglobals // test fixture set by TestMain
)

func TestMain(m *testing.M) {
	exitCode, err := runWithContainers(m)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to set up MongoDB: %v\n", err)
		os.Exit(1)
	}

	os.Exit(exitCode)
}

// runWithContainers runs the tests with a source replica set and a standalone
// target.
func runWithContainers(m *testing.M) (int, error) {
	ctx := context.Background()

	source, err := startMongod(ctx, "--replSet", "rs0")
	if err != nil {
		return 0, errors.Wrap(err, "start source mongod")
	}
	defer source.Terminate(ctx) //nolint:errcheck // The testcontainers reaper removes what is left.

	target, err := startMongod(ctx)
	if err != nil {
		return 0, errors.Wrap(err, "start target mongod")
	}
	defer target.Terminate(ctx) //nolint:errcheck // The testcontainers reaper removes what is left.

	exitCode, _, err := source.Exec(ctx, []string{
		"mongosh", "--quiet", "--eval",
		"rs.initiate({_id:'rs0', members:[{_id:0, host:'localhost:27017'}]})",
	})
	if err != nil || exitCode != 0 {
		return 0, errors.Errorf("init replica set: err=%v exit=%d", err, exitCode)
	}

	err = waitForPrimary(ctx, source)
	if err != nil {
		return 0, errors.Wrap(err, "wait for primary")
	}

	mongoURI, err = mongodURI(ctx, source)
	if err != nil {
		return 0, errors.Wrap(err, "source URI")
	}

	targetMongoURI, err = mongodURI(ctx, target)
	if err != nil {
		return 0, errors.Wrap(err, "target URI")
	}

	return m.Run(), nil
}

func startMongod(ctx context.Context, args ...string) (*testcontainers.DockerContainer, error) {
	mongoVersion := os.Getenv("MONGO_VERSION")
	if mongoVersion == "" {
		mongoVersion = "8.0.29-13"
	}

	cmd := append([]string{
		"mongod", "--quiet", "--bind_ip_all", "--dbpath", "/data/db",
		"--wiredTigerCacheSizeGB", "0.5", "--port", "27017",
		"--setParameter", "enableTestCommands=1",
	}, args...)

	container, err := testcontainers.Run(ctx, "percona/percona-server-mongodb:"+mongoVersion,
		testcontainers.WithExposedPorts("27017/tcp"),
		testcontainers.WithCmd(cmd...),
		testcontainers.WithWaitStrategy(
			wait.ForLog("Waiting for connections").WithStartupTimeout(60*time.Second),
		))

	return container, errors.Wrap(err, "run container")
}

func waitForPrimary(ctx context.Context, container testcontainers.Container) error {
	timeout := time.After(60 * time.Second)
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-timeout:
			return errors.New("timeout waiting for primary")
		case <-ticker.C:
			exitCode, _, err := container.Exec(ctx, []string{
				"mongosh", "--quiet",
				"--eval", "exit(db.hello().isWritablePrimary ? 0 : 1)",
			})
			if err == nil && exitCode == 0 {
				return nil
			}
		}
	}
}

func mongodURI(ctx context.Context, container testcontainers.Container) (string, error) {
	host, err := container.Host(ctx)
	if err != nil {
		return "", errors.Wrap(err, "get host")
	}

	port, err := container.MappedPort(ctx, "27017/tcp")
	if err != nil {
		return "", errors.Wrap(err, "get port")
	}

	return "mongodb://" + net.JoinHostPort(host, port.Port()) + "/?directConnection=true", nil
}

func connectToTargetMongoDB(t *testing.T) *mongo.Client {
	t.Helper()

	return connectToMongoDBURI(t, targetMongoURI)
}

func TestCreateCollection_Idempotency(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := connectToMongoDB(t)
	defer func() { _ = client.Disconnect(ctx) }()

	cat := NewCatalog(client, client, mdb.ServerVersion{}, CollisionDropCollections, sel.Resolver{})

	db := testDB + "_coll"
	coll := "test_create_collection"

	defer func() { _ = client.Database(db).Drop(ctx) }()

	err := cat.CreateCollection(ctx, db, coll, &CreateCollectionOptions{})
	require.NoError(t, err, "First CreateCollection call should succeed")

	colls, err := client.Database(db).ListCollectionNames(ctx, bson.D{{"name", coll}})
	require.NoError(t, err)
	require.Len(t, colls, 1, "Collection should exist after first call")

	require.Contains(t, cat.Databases, db, "Database should be tracked in catalog after first call")
	require.Contains(t, cat.Databases[db].Collections, coll,
		"Collection should be tracked in catalog after first call")

	err = cat.CreateCollection(ctx, db, coll, &CreateCollectionOptions{})
	require.NoError(t, err, "Second CreateCollection call should be idempotent")

	assert.Contains(t, cat.Databases[db].Collections, coll,
		"Collection should still be tracked in catalog after idempotent call")
}

func TestCreateView_Idempotency(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := connectToMongoDB(t)
	defer func() { _ = client.Disconnect(ctx) }()

	cat := NewCatalog(client, client, mdb.ServerVersion{}, CollisionDropCollections, sel.Resolver{})

	db := testDB + "_view"
	sourceColl := "test_view_source"
	view := "test_view"

	defer func() { _ = client.Database(db).Drop(ctx) }()

	err := cat.CreateCollection(ctx, db, sourceColl, &CreateCollectionOptions{})
	require.NoError(t, err, "Source collection creation should succeed")

	opts := &CreateCollectionOptions{
		ViewOn:   sourceColl,
		Pipeline: bson.A{},
	}

	err = cat.CreateCollection(ctx, db, view, opts)
	require.NoError(t, err, "First CreateView call should succeed")

	colls, err := client.Database(db).ListCollectionNames(ctx, bson.D{{"name", view}})
	require.NoError(t, err)
	require.Len(t, colls, 1, "View should exist after first call")

	err = cat.CreateCollection(ctx, db, view, opts)
	assert.NoError(t, err, "Second CreateView call should be idempotent")
}

func connectToMongoDBURI(t *testing.T, uri string) *mongo.Client {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	client, err := mongo.Connect(options.Client().ApplyURI(uri).SetServerSelectionTimeout(5 * time.Second))
	require.NoError(t, err, "MongoDB connection should succeed")

	err = client.Ping(ctx, nil)
	require.NoError(t, err, "MongoDB ping should succeed")

	return client
}

func connectToMongoDB(t *testing.T) *mongo.Client {
	t.Helper()

	return connectToMongoDBURI(t, mongoURI)
}
