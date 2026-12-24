//go:build integration

package main

import (
	"context"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/percona/percona-clustersync-mongodb/config"
	"github.com/percona/percona-clustersync-mongodb/errors"
)

const mongodStartupTimeout = 60 * time.Second

//nolint:gochecknoglobals // shared testcontainer for the recovery integration suite
var (
	recoveryMongoURI  string
	errRecoveryMongo  error
	recoveryMongoOnce sync.Once
)

// recoveryMongo starts the suite's MongoDB container once. No TestMain is
// possible here (cli_test.go in the external test package already defines
// one), so termination is left to the testcontainers reaper.
func recoveryMongo(t *testing.T) string {
	t.Helper()

	recoveryMongoOnce.Do(func() {
		recoveryMongoURI, errRecoveryMongo = startRecoveryMongo(context.Background())
	})
	require.NoError(t, errRecoveryMongo)

	return recoveryMongoURI
}

func startRecoveryMongo(ctx context.Context) (string, error) {
	version := os.Getenv("MONGO_VERSION")
	if version == "" {
		version = "8.0.29-13"
	}

	mongod, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "percona/percona-server-mongodb:" + version,
			ExposedPorts: []string{"27017/tcp"},
			Cmd: []string{
				"mongod", "--quiet", "--bind_ip_all", "--dbpath", "/data/db",
				"--wiredTigerCacheSizeGB", "0.5", "--port", "27017",
			},
			WaitingFor: wait.ForLog("Waiting for connections").WithStartupTimeout(mongodStartupTimeout),
		},
		Started: true,
	})
	if err != nil {
		return "", errors.Wrap(err, "start mongod container")
	}

	host, err := mongod.Host(ctx)
	if err != nil {
		return "", errors.Wrap(err, "container host")
	}

	port, err := mongod.MappedPort(ctx, "27017/tcp")
	if err != nil {
		return "", errors.Wrap(err, "container mapped port")
	}

	return "mongodb://" + net.JoinHostPort(host, port.Port()) + "/?directConnection=true", nil
}

// staticRecoverable is a Recoverable that returns fixed checkpoint bytes.
type staticRecoverable struct {
	data []byte
}

func (s staticRecoverable) Checkpoint(context.Context) ([]byte, error) { return s.data, nil }
func (s staticRecoverable) Recover(context.Context, []byte) error      { return nil }

func recoveryTestClient(t *testing.T) *mongo.Client {
	t.Helper()

	// Image pulls and container startup must not consume the connection deadline.
	uri := recoveryMongo(t)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	client, err := mongo.Connect(
		options.Client().ApplyURI(uri).SetServerSelectionTimeout(5 * time.Second),
	)
	require.NoError(t, err)
	require.NoError(t, client.Ping(ctx, nil))

	return client
}

func recoveryColl(client *mongo.Client) *mongo.Collection {
	return client.Database(config.PCSMDatabase).Collection(config.RecoveryCollection)
}

func readCheckpoint(t *testing.T, ctx context.Context, client *mongo.Client) checkpoint {
	t.Helper()

	var cp checkpoint
	err := recoveryColl(client).FindOne(ctx, bson.D{{"_id", recoveryID}}).Decode(&cp)
	require.NoError(t, err)

	return cp
}

// dataFieldType returns the BSON type of the stored checkpoint's "data" field,
// asserting it is an embedded document rather than BSON Binary.
func dataFieldType(t *testing.T, ctx context.Context, client *mongo.Client) bson.Type {
	t.Helper()

	raw, err := recoveryColl(client).FindOne(ctx, bson.D{{"_id", recoveryID}}).Raw()
	require.NoError(t, err)

	return raw.Lookup("data").Type
}

func TestRestoreFencesAndCheckpointWrites(t *testing.T) {
	ctx := t.Context()
	client := recoveryTestClient(t)
	defer func() { _ = client.Disconnect(ctx) }()

	require.NoError(t, recoveryColl(client).Drop(ctx))

	rec := staticRecoverable{data: []byte{0x05, 0x00, 0x00, 0x00, 0x00}}

	// The first fence creates the document at lease term 1, fenced by that tenure,
	// with nothing to restore.
	require.ErrorIs(t, Restore(ctx, client, rec, 1, "pcsm-a"), errNoCheckpoint)
	cp := readCheckpoint(t, ctx, client)
	assert.Equal(t, int64(1), cp.Term)
	assert.Equal(t, "pcsm-a", cp.InstanceID)
	assert.Empty(t, cp.Data)

	// A write under the fenced lease term saves the checkpoint.
	require.NoError(t, DoCheckpoint(ctx, client, rec, 1, "pcsm-a"))
	assert.Equal(t, int64(1), readCheckpoint(t, ctx, client).Term)
	assert.Equal(t, bson.TypeEmbeddedDocument, dataFieldType(t, ctx, client),
		"a write must store data as an embedded document")

	// A fence at a newer lease term stamps the document, keeping its saved state,
	// and the new tenure's writes are accepted.
	require.NoError(t, Restore(ctx, client, rec, 2, "pcsm-b"))
	cp = readCheckpoint(t, ctx, client)
	assert.Equal(t, int64(2), cp.Term)
	assert.Equal(t, "pcsm-b", cp.InstanceID)
	assert.Equal(t, bson.TypeEmbeddedDocument, dataFieldType(t, ctx, client),
		"a fence must keep the stored checkpoint")
	require.NoError(t, DoCheckpoint(ctx, client, rec, 2, "pcsm-b"))
	assert.Equal(t, int64(2), readCheckpoint(t, ctx, client).Term)
}

// TestDoCheckpointNeverCreatesTheDocument pins that a write only lands on a
// document a fence created: a tenure writes what it fenced, nothing else.
func TestDoCheckpointNeverCreatesTheDocument(t *testing.T) {
	ctx := t.Context()
	client := recoveryTestClient(t)
	defer func() { _ = client.Disconnect(ctx) }()

	require.NoError(t, recoveryColl(client).Drop(ctx))

	rec := staticRecoverable{data: []byte{0x05, 0x00, 0x00, 0x00, 0x00}}

	require.ErrorIs(t, DoCheckpoint(ctx, client, rec, 1, "pcsm-a"), errCheckpointFenced)

	count, err := recoveryColl(client).CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	assert.Zero(t, count)
}

func TestDoCheckpointFencedByNewerTerm(t *testing.T) {
	ctx := t.Context()
	client := recoveryTestClient(t)
	defer func() { _ = client.Disconnect(ctx) }()

	require.NoError(t, recoveryColl(client).Drop(ctx))

	rec := staticRecoverable{data: []byte{0x05, 0x00, 0x00, 0x00, 0x00}}

	// A new tenure fences the document at lease term 2.
	require.ErrorIs(t, Restore(ctx, client, rec, 2, "pcsm-b"), errNoCheckpoint)
	require.NoError(t, DoCheckpoint(ctx, client, rec, 2, "pcsm-b"))

	// An ended tenure still at lease term 1 must be fenced, on a write and on a
	// fence alike.
	require.ErrorIs(t, DoCheckpoint(ctx, client, rec, 1, "pcsm-a"), errCheckpointFenced)
	require.ErrorIs(t, Restore(ctx, client, rec, 1, "pcsm-a"), errCheckpointFenced)

	// The stored lease term and diagnostic instance ID are unchanged by the fenced attempts.
	cp := readCheckpoint(t, ctx, client)
	assert.Equal(t, int64(2), cp.Term)
	assert.Equal(t, "pcsm-b", cp.InstanceID)
}

// TestRestoreBootstrapCollision pins that losing the bootstrap insert to
// another fencing tenure is settled by the stored lease term, not by the collision: an
// older lease term's late bootstrap does not end this fencing tenure, which still
// fences the document; a newer lease term fences.
//
//nolint:paralleltest // the cases share the suite's single checkpoint document
func TestRestoreBootstrapCollision(t *testing.T) {
	tests := []struct {
		name       string
		otherTerm  int64
		wantFenced bool
	}{
		{name: "older lease term is not a fence", otherTerm: 1},
		{name: "newer lease term fences", otherTerm: 3, wantFenced: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			other := recoveryTestClient(t)
			defer func() { _ = other.Disconnect(ctx) }()

			require.NoError(t, recoveryColl(other).Drop(ctx))

			rec := staticRecoverable{data: []byte{0x05, 0x00, 0x00, 0x00, 0x00}}

			// The other fencing tenure creates the document after this fencing tenure's
			// lease-term-gated update found none and before its bootstrap insert
			// reaches the server.
			var raced atomic.Bool
			var otherErr error
			mon := &event.CommandMonitor{
				Started: func(opCtx context.Context, e *event.CommandStartedEvent) {
					if e.CommandName != "insert" || e.DatabaseName != config.PCSMDatabase ||
						!raced.CompareAndSwap(false, true) {
						return
					}

					otherErr = Restore(opCtx, other, rec, tt.otherTerm, "pcsm-other")
				},
			}

			claimant, err := mongo.Connect(options.Client().ApplyURI(recoveryMongo(t)).
				SetServerSelectionTimeout(5 * time.Second).SetMonitor(mon))
			require.NoError(t, err)
			defer func() { _ = claimant.Disconnect(ctx) }()

			err = Restore(ctx, claimant, rec, 2, "pcsm-self")

			require.True(t, raced.Load(), "the bootstrap insert was never issued")
			require.ErrorIs(t, otherErr, errNoCheckpoint)

			cp := readCheckpoint(t, ctx, other)
			if tt.wantFenced {
				require.ErrorIs(t, err, errCheckpointFenced)
				assert.Equal(t, tt.otherTerm, cp.Term)

				return
			}

			require.ErrorIs(t, err, errNoCheckpoint,
				"an older-lease-term collision must not read as fenced by a newer lease term")
			assert.Equal(t, int64(2), cp.Term)
			assert.Equal(t, "pcsm-self", cp.InstanceID)
		})
	}
}

func TestDeleteRecoveryData(t *testing.T) {
	ctx := t.Context()
	client := recoveryTestClient(t)
	defer func() { _ = client.Disconnect(ctx) }()

	require.NoError(t, recoveryColl(client).Drop(ctx))

	rec := staticRecoverable{data: []byte{0x05, 0x00, 0x00, 0x00, 0x00}}
	require.ErrorIs(t, Restore(ctx, client, rec, 1, "pcsm-a"), errNoCheckpoint)
	require.NoError(t, DoCheckpoint(ctx, client, rec, 1, "pcsm-a"))

	require.NoError(t, DeleteCheckpoint(ctx, client))

	count, err := recoveryColl(client).CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	assert.Zero(t, count)
}

func TestCheckNoLegacyInstance(t *testing.T) {
	ctx := t.Context()
	client := recoveryTestClient(t)
	defer func() { _ = client.Disconnect(ctx) }()

	hbColl := client.Database(config.PCSMDatabase).Collection(config.LegacyHeartbeatCollection)
	require.NoError(t, hbColl.Drop(ctx))

	// Case 1: no heartbeat collection or doc present -> ok.
	require.NoError(t, checkNoLegacyInstance(ctx, client))

	// Case 2: fresh legacy heartbeat present -> error.
	_, err := hbColl.InsertOne(ctx, bson.D{
		{"_id", "pcsm"},
		{"time", time.Now().Unix()},
	})
	require.NoError(t, err)

	err = checkNoLegacyInstance(ctx, client)
	require.ErrorIs(t, err, errLegacyInstance)

	// Case 3: stale legacy heartbeat present (> StaleHeartbeatDuration old) -> ok.
	oldTime := time.Now().Add(-2 * config.StaleHeartbeatDuration).Unix()
	_, err = hbColl.UpdateOne(
		ctx,
		bson.D{{"_id", "pcsm"}},
		bson.D{{"$set", bson.D{{"time", oldTime}}}},
	)
	require.NoError(t, err)

	require.NoError(t, checkNoLegacyInstance(ctx, client))

	// Case 4: dropLegacyHeartbeat drops the collection -> ok.
	require.NoError(t, dropLegacyHeartbeat(ctx, client))
	require.NoError(t, checkNoLegacyInstance(ctx, client))
}
