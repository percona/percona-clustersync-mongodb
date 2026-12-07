package catalog //nolint:testpackage // Tests unexported catalog records and checkpoint state.

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/drivertest"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/xoptions"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/mdb"
)

func TestParseCollisionResolution(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		input string
		want  CollisionResolution
	}{
		{"", CollisionFailDatabases},
		{"failDbs", CollisionFailDatabases},
		{"failColls", CollisionFailCollections},
		{"dropDbs", CollisionDropDatabases},
		{"dropColls", CollisionDropCollections},
	} {
		t.Run(tt.input, func(t *testing.T) {
			t.Parallel()

			got, err := ParseCollisionResolution(tt.input)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}

	for _, invalid := range []string{"invalid", "fail"} {
		got, err := ParseCollisionResolution(invalid)
		assert.Empty(t, got)
		assert.EqualError(t, err, `invalid namespace collision resolution "`+invalid+
			`": valid values are "failDbs", "failColls", "dropDbs" and "dropColls"`)
	}
}

func TestNamespaceCollisionError(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		err  NamespaceCollisionError
		want string
	}{
		{NamespaceCollisionError{Databases: []string{"shop"}}, `namespace collision: target database "shop" already exists`},
		{
			NamespaceCollisionError{Databases: []string{"a", "b"}},
			`namespace collision: target databases "a", "b" already exist`,
		},
		{
			NamespaceCollisionError{Namespaces: []string{"shop.orders"}},
			`namespace collision: target collection "shop.orders" already exists`,
		},
		{
			NamespaceCollisionError{Namespaces: []string{"a.x", "b.y"}},
			`namespace collision: target collections "a.x", "b.y" already exist`,
		},
	} {
		t.Run(tt.want, func(t *testing.T) {
			t.Parallel()

			assert.EqualError(t, tt.err, tt.want)
		})
	}
}

func TestIsTargetDatabaseError(t *testing.T) {
	t.Parallel()

	cause := mongo.CommandError{Code: 13, Message: "unauthorized"}
	err := errors.Wrap(&TargetDatabaseError{Err: cause}, "outer")
	assert.True(t, IsTargetDatabaseError(err))
	var commandErr mongo.CommandError
	require.ErrorAs(t, err, &commandErr)
	assert.Equal(t, cause.Code, commandErr.Code)
	assert.Equal(t, cause.Message, commandErr.Message)
	assert.False(t, IsTargetDatabaseError(cause))
	assert.False(t, IsTargetDatabaseError(nil))
}

func collisionCheckpoint(t *testing.T, cat *Catalog) *Checkpoint {
	t.Helper()
	cat.LockWrite()
	defer cat.UnlockWrite()

	cp := cat.Checkpoint()
	if cp == nil {
		return nil
	}

	data, err := bson.Marshal(cp)
	require.NoError(t, err)
	var restored Checkpoint
	require.NoError(t, bson.Unmarshal(data, &restored))

	return &restored
}

func TestCatalogCheckpointRecordsWithoutCollections(t *testing.T) {
	t.Parallel()

	cat := NewCatalog(nil, nil, mdb.ServerVersion{}, CollisionDropCollections)
	require.Nil(t, collisionCheckpoint(t, cat))
	require.NoError(t, cat.UseDatabase(t.Context(), "shop"))
	cp := collisionCheckpoint(t, cat)
	require.NotNil(t, cp)
	assert.Empty(t, cp.Catalog)
	assert.Equal(t, map[string]string{"shop": "shop"}, cp.TargetDatabases)

	restored := NewCatalog(nil, nil, mdb.ServerVersion{}, CollisionFailDatabases)
	require.NoError(t, restored.Recover(cp))
	assert.Equal(t, map[string]struct{}{"shop": {}}, restored.RecordedDatabases())
	require.NoError(t, restored.UseDatabase(t.Context(), "shop"), "recorded path must need no client")
	assert.Equal(t, cp, collisionCheckpoint(t, restored))
}

func TestCatalogRecordSurvivesLastCollectionRemoval(t *testing.T) {
	t.Parallel()

	cat := NewCatalog(nil, nil, mdb.ServerVersion{}, CollisionDropCollections)
	require.NoError(t, cat.UseDatabase(t.Context(), "shop"))
	cat.lock.Lock()
	cat.addCollectionToCatalog(t.Context(), "shop", "last", false)
	cat.deleteCollectionFromCatalog(t.Context(), "shop", "last")
	cat.lock.Unlock()
	cp := collisionCheckpoint(t, cat)
	assert.Empty(t, cp.Catalog)
	assert.Equal(t, map[string]string{"shop": "shop"}, cp.TargetDatabases)
}

func TestPrepareDatabasesDiscardsEarlierRecords(t *testing.T) {
	t.Parallel()

	cat := NewCatalog(nil, nil, mdb.ServerVersion{}, CollisionDropCollections)
	require.NoError(t, cat.UseDatabase(t.Context(), "earlier"))
	require.NoError(t, cat.PrepareDatabases(t.Context(), []string{"current"}))
	assert.Equal(t, map[string]struct{}{"current": {}}, cat.RecordedDatabases())
}

func TestShardCollectionBookkeepingWithoutCatalogEntry(t *testing.T) {
	t.Parallel()

	// A standalone cannot shard. Supply only the command success at the wire
	// boundary so the real catalog's post-command bookkeeping executes.
	deployment := drivertest.NewMockDeployment(bson.D{{"ok", 1}})
	opts := options.Client()
	require.NoError(t, xoptions.SetInternalClientOptions(opts, "deployment", deployment))
	client, err := mongo.Connect(opts)
	require.NoError(t, err)
	defer func() { require.NoError(t, client.Disconnect(t.Context())) }()
	cat := NewCatalog(nil, client, mdb.ServerVersion{}, CollisionDropCollections)
	key := bson.D{{"tenant", int32(1)}, {"_id", int32(1)}}
	require.NoError(t, cat.ShardCollection(t.Context(), "shop", "orders", key, false))
	cp := collisionCheckpoint(t, cat)
	entry := cp.Catalog["shop"].Collections["orders"]
	assert.True(t, entry.Sharded)
	assert.Equal(t, key, entry.ShardKey)
	assert.Equal(t, map[string]string{"shop": "shop"}, cp.TargetDatabases)
}
