//go:build integration

//nolint:paralleltest // The HA integration suite shares one instances collection.
package ha //nolint:testpackage // Shares TestMain with the lease tests.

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

	"github.com/percona/percona-clustersync-mongodb/config"
)

const mongodStartupTimeout = 60 * time.Second

var mongoURI string //nolint:gochecknoglobals // test fixture set by TestMain

func TestMain(m *testing.M) {
	ctx := context.Background()

	version := os.Getenv("MONGO_VERSION")
	if version == "" {
		version = "8.0.29-13"
	}

	mongod, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		Image:        "percona/percona-server-mongodb:" + version,
		ExposedPorts: []string{"27017/tcp"},
		Cmd: []string{
			"mongod", "--quiet", "--bind_ip_all", "--dbpath", "/data/db",
			"--wiredTigerCacheSizeGB", "0.5", "--port", "27017",
		},
		WaitingFor: wait.ForLog("Waiting for connections").WithStartupTimeout(mongodStartupTimeout),
		Started:    true,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "start mongod container: %v\n", err)
		os.Exit(1)
	}

	host, err := mongod.Host(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "container host: %v\n", err)
		_ = mongod.Terminate(ctx)
		os.Exit(1)
	}

	port, err := mongod.MappedPort(ctx, "27017/tcp")
	if err != nil {
		fmt.Fprintf(os.Stderr, "container mapped port: %v\n", err)
		_ = mongod.Terminate(ctx)
		os.Exit(1)
	}

	mongoURI = "mongodb://" + net.JoinHostPort(host, port.Port()) + "/?directConnection=true"

	code := m.Run()

	_ = mongod.Terminate(ctx)
	os.Exit(code)
}

func connectToMongoDB(t *testing.T) *mongo.Client {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	client, err := mongo.Connect(options.Client().ApplyURI(mongoURI).SetServerSelectionTimeout(5 * time.Second))
	require.NoError(t, err, "MongoDB connection should succeed")

	err = client.Ping(ctx, nil)
	require.NoError(t, err, "MongoDB ping should succeed")

	return client
}

func instancesCollection(client *mongo.Client) *mongo.Collection {
	return client.Database(config.PCSMDatabase).Collection(config.InstancesCollection)
}

// cleanState drops the instances collection so each test starts from a known baseline.
func cleanState(t *testing.T, ctx context.Context, client *mongo.Client) {
	t.Helper()

	require.NoError(t, instancesCollection(client).Drop(ctx))
}

func TestJoinGroupWritesInstanceDoc(t *testing.T) {
	ctx := t.Context()
	client := connectToMongoDB(t)
	defer func() { _ = client.Disconnect(ctx) }()

	cleanState(t, ctx, client)

	m, err := JoinGroup(ctx, client, InstanceOptions{
		InstanceID:  "pcsm-test-1",
		Host:        "test-host",
		Port:        2242,
		PCSMVersion: "v-test",
	})
	require.NoError(t, err)

	defer func() { _ = m.Stop(ctx) }()

	var doc InstanceInfo
	err = instancesCollection(client).FindOne(ctx, bson.D{{"_id", "pcsm-test-1"}}).Decode(&doc)
	require.NoError(t, err, "liveness document should exist after JoinGroup")

	assert.Equal(t, "pcsm-test-1", doc.InstanceID)
	assert.Equal(t, "test-host", doc.Host)
	assert.Equal(t, 2242, doc.Port)
	assert.Equal(t, "v-test", doc.PCSMVersion)
	assert.Equal(t, RoleStandby, doc.Role, "default advertised role is STANDBY")
	assert.Equal(t, LeaseTerm(0), doc.Term)
	assert.False(t, doc.LastHeartbeat.IsZero(), "lastHeartbeat should be stamped by the server")
}

func TestInstanceRefreshesHeartbeat(t *testing.T) {
	ctx := t.Context()
	client := connectToMongoDB(t)
	defer func() { _ = client.Disconnect(ctx) }()

	cleanState(t, ctx, client)

	m, err := JoinGroup(ctx, client, InstanceOptions{InstanceID: "pcsm-refresh"})
	require.NoError(t, err)

	defer func() { _ = m.Stop(ctx) }()

	var first InstanceInfo
	require.NoError(t,
		instancesCollection(client).FindOne(ctx, bson.D{{"_id", "pcsm-refresh"}}).Decode(&first))

	// SetRole triggers an immediate beat; the doc should reflect the new role
	// and a newer lastHeartbeat shortly after.
	m.SetRole(RoleActive, 3)

	require.Eventually(t, func() bool {
		var cur InstanceInfo
		err := instancesCollection(client).
			FindOne(ctx, bson.D{{"_id", "pcsm-refresh"}}).Decode(&cur)
		if err != nil {
			return false
		}

		return cur.Role == RoleActive && cur.Term == 3 && cur.LastHeartbeat.After(first.LastHeartbeat)
	}, 5*time.Second, 100*time.Millisecond, "liveness document should reflect the ACTIVE role and a refreshed heartbeat")
}

func TestStopRemovesInstanceDoc(t *testing.T) {
	ctx := t.Context()
	client := connectToMongoDB(t)
	defer func() { _ = client.Disconnect(ctx) }()

	cleanState(t, ctx, client)

	m, err := JoinGroup(ctx, client, InstanceOptions{InstanceID: "pcsm-stop"})
	require.NoError(t, err)

	require.NoError(t, m.Stop(ctx))

	count, err := instancesCollection(client).CountDocuments(ctx, bson.D{{"_id", "pcsm-stop"}})
	require.NoError(t, err)
	assert.Equal(t, int64(0), count, "Stop should remove the liveness document")
}

func TestInstancesFiltersStale(t *testing.T) {
	ctx := t.Context()
	client := connectToMongoDB(t)
	defer func() { _ = client.Disconnect(ctx) }()

	cleanState(t, ctx, client)

	// A fresh instance (recent heartbeat) and a stale instance (old heartbeat).
	now := time.Now().UTC()
	_, err := instancesCollection(client).InsertMany(ctx, []any{
		bson.D{
			{"_id", "fresh"},
			{"role", RoleActive},
			{"term", int64(1)},
			{"lastHeartbeat", now},
		},
		bson.D{
			{"_id", "stale"},
			{"role", RoleStandby},
			{"term", int64(1)},
			{"lastHeartbeat", now.Add(-2 * config.StaleInstanceDuration)},
		},
	})
	require.NoError(t, err)

	instances, err := Instances(ctx, client)
	require.NoError(t, err)

	ids := make(map[string]bool, len(instances))
	for _, mem := range instances {
		ids[mem.InstanceID] = true
	}

	assert.True(t, ids["fresh"], "fresh instance should be returned")
	assert.False(t, ids["stale"], "stale instance should be filtered out")
}

func TestDeleteInstances(t *testing.T) {
	ctx := t.Context()
	client := connectToMongoDB(t)
	defer func() { _ = client.Disconnect(ctx) }()

	cleanState(t, ctx, client)

	_, err := instancesCollection(client).InsertMany(ctx, []any{
		bson.D{{"_id", "a"}, {"lastHeartbeat", time.Now()}},
		bson.D{{"_id", "b"}, {"lastHeartbeat", time.Now()}},
	})
	require.NoError(t, err)

	// A document an earlier version left under the old collection name.
	legacy := client.Database(config.PCSMDatabase).Collection(config.LegacyMembersCollection)
	_, err = legacy.InsertOne(ctx, bson.D{{"_id", "old"}, {"lastHeartbeat", time.Now()}})
	require.NoError(t, err)

	require.NoError(t, DeleteInstances(ctx, client))

	count, err := instancesCollection(client).CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	assert.Equal(t, int64(0), count, "DeleteInstances should remove all liveness documents")

	names, err := client.Database(config.PCSMDatabase).ListCollectionNames(ctx,
		bson.D{{"name", config.LegacyMembersCollection}})
	require.NoError(t, err)
	assert.Empty(t, names, "DeleteInstances should drop the legacy members collection")

	// Nothing left to drop is not an error.
	require.NoError(t, DeleteInstances(ctx, client))
}
