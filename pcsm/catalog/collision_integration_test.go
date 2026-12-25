//go:build integration

package catalog //nolint:testpackage // Integration tests inspect unexported catalog claims.

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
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
	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

type collisionCommands struct {
	lock sync.Mutex
	raw  []bson.Raw
}

func (c *collisionCommands) started(_ context.Context, e *event.CommandStartedEvent) {
	c.lock.Lock()
	defer c.lock.Unlock()
	c.raw = append(c.raw, append(bson.Raw(nil), e.Command...))
}

func (c *collisionCommands) take() []bson.Raw {
	c.lock.Lock()
	defer c.lock.Unlock()
	raw := c.raw
	c.raw = nil

	return raw
}

func collisionClient(t *testing.T, uri string) (*mongo.Client, *collisionCommands) {
	t.Helper()
	commands := &collisionCommands{}
	client, err := mongo.Connect(options.Client().ApplyURI(uri).
		SetServerSelectionTimeout(5 * time.Second).
		SetTimeout(10 * time.Second).
		SetMonitor(&event.CommandMonitor{Started: commands.started}))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })
	require.NoError(t, client.Ping(t.Context(), nil))
	commands.take()

	return client, commands
}

func collisionCommandNames(t *testing.T, commands []bson.Raw) []string {
	t.Helper()
	names := make([]string, 0, len(commands))
	for _, command := range commands {
		elements, err := command.Elements()
		require.NoError(t, err)
		names = append(names, elements[0].Key())
	}

	return names
}

// assertCollisionListing checks a complete-or-fail database listing that asks
// for exactly dbs.
func assertCollisionListing(t *testing.T, command bson.Raw, dbs ...string) {
	t.Helper()
	assert.True(t, command.Lookup("nameOnly").Boolean())
	assert.False(t, command.Lookup("authorizedDatabases").Boolean())
	values, err := command.Lookup("filter", "name", "$in").Array().Values()
	require.NoError(t, err)
	names := make([]string, 0, len(values))
	for _, v := range values {
		names = append(names, v.StringValue())
	}
	assert.ElementsMatch(t, dbs, names)
}

func collisionDatabase(t *testing.T, client *mongo.Client) string {
	t.Helper()
	db := "collision_" + bson.NewObjectID().Hex()
	t.Cleanup(func() { require.NoError(t, client.Database(db).Drop(context.Background())) })

	return db
}

func TestPrepareDatabasesOccupiedShapes(t *testing.T) {
	t.Parallel()

	for _, resolution := range []CollisionResolution{
		CollisionFailDatabases, CollisionDropDatabases, CollisionDropCollections,
	} {
		t.Run(string(resolution), func(t *testing.T) {
			t.Parallel()

			admin := connectToTargetMongoDB(t)
			t.Cleanup(func() { require.NoError(t, admin.Disconnect(context.Background())) })
			client, monitor := collisionClient(t, targetMongoURI)
			dbs := make([]string, 0, 4)
			for _, shape := range []string{"documents", "empty", "view", "system.views"} {
				dbs = append(dbs, seedOccupiedShape(t, admin, shape))
			}

			cat := NewCatalog(nil, client, mdb.ServerVersion{}, resolution, sel.Resolver{})
			err := cat.PrepareDatabases(t.Context(), dbs)
			commands := monitor.take()
			names := collisionCommandNames(t, commands)
			switch resolution {
			case CollisionFailDatabases:
				assertDatabaseCollision(t, err, dbs...)
				for _, db := range dbs {
					assert.Contains(t, err.Error(), db)
				}
				assert.Empty(t, cat.ClaimedDatabases())
				assert.Equal(t, []string{"listDatabases"}, names)
			case CollisionDropDatabases:
				require.NoError(t, err)
				assert.Equal(t, []string{"listDatabases", "dropDatabase", "dropDatabase", "dropDatabase", "dropDatabase"}, names)
				assertDatabasesDropped(t, admin, commands[1:], dbs)
				assert.Len(t, cat.ClaimedDatabases(), len(dbs))
			case CollisionFailCollections:
				// Not among the cases.
			case CollisionDropCollections:
				require.NoError(t, err)
				assert.Empty(t, names)
				assert.Len(t, cat.ClaimedDatabases(), len(dbs))
			}
			if resolution != CollisionDropCollections {
				require.NotEmpty(t, commands)
				assertCollisionListing(t, commands[0], dbs...)
			}
			if resolution != CollisionDropDatabases {
				count, countErr := admin.Database(dbs[0]).Collection("foreign").CountDocuments(t.Context(), bson.D{})
				require.NoError(t, countErr)
				assert.EqualValues(t, 1, count)
			}
		})
	}
}

// assertDatabaseCollision checks that err names the occupied target databases dbs.
func assertDatabaseCollision(t *testing.T, err error, dbs ...string) {
	t.Helper()

	assert.True(t, IsTargetDatabaseError(err))
	var collision NamespaceCollisionError
	require.ErrorAs(t, err, &collision)
	assert.ElementsMatch(t, dbs, collision.Databases)
}

// assertDatabasesDropped checks that commands are the dropDatabase of each of
// dbs, and that they are gone.
func assertDatabasesDropped(t *testing.T, admin *mongo.Client, commands []bson.Raw, dbs []string) {
	t.Helper()

	dropped := make([]string, 0, len(dbs))
	for _, command := range commands {
		dropped = append(dropped, command.Lookup("$db").StringValue())
		assert.Equal(t, "majority", command.Lookup("writeConcern", "w").StringValue())
	}
	assert.ElementsMatch(t, dbs, dropped)

	for _, db := range dbs {
		colls, err := admin.Database(db).ListCollectionNames(t.Context(), bson.D{})
		require.NoError(t, err)
		assert.Empty(t, colls)
	}
}

// seedOccupiedShape creates a target database that holds collection foreign in
// the given shape and returns its name.
func seedOccupiedShape(t *testing.T, admin *mongo.Client, shape string) string {
	t.Helper()

	name := collisionDatabase(t, admin)
	db := admin.Database(name)
	want := []string{"foreign"}

	switch shape {
	case "documents":
		_, err := db.Collection("foreign").InsertOne(t.Context(), bson.D{{"_id", 1}})
		require.NoError(t, err)
	case "empty":
		require.NoError(t, db.CreateCollection(t.Context(), "foreign"))
	case "view":
		require.NoError(t, db.CreateView(t.Context(), "foreign", "absent", mongo.Pipeline{}))
		want = []string{"foreign", "system.views"}
	case "system.views":
		require.NoError(t, db.CreateView(t.Context(), "foreign", "absent", mongo.Pipeline{}))
		require.NoError(t, db.Collection("foreign").Drop(t.Context()))
		want = []string{"system.views"}
	}

	colls, err := db.ListCollectionNames(t.Context(), bson.D{})
	require.NoError(t, err)
	assert.ElementsMatch(t, want, colls)

	return name
}

func TestUseDatabaseRuntimeListing(t *testing.T) {
	t.Parallel()

	for _, resolution := range []CollisionResolution{
		CollisionFailDatabases, CollisionDropDatabases, CollisionDropCollections,
	} {
		t.Run(string(resolution), func(t *testing.T) {
			t.Parallel()

			client, monitor := collisionClient(t, targetMongoURI)
			db := collisionDatabase(t, client)
			cat := NewCatalog(nil, client, mdb.ServerVersion{}, resolution, sel.Resolver{})
			require.NoError(t, cat.UseDatabases(t.Context(), db))
			commands := monitor.take()
			if resolution == CollisionDropCollections {
				assert.Empty(t, commands)
			} else {
				require.Equal(t, []string{"listDatabases"}, collisionCommandNames(t, commands))
				assertCollisionListing(t, commands[0], db)
			}
			assert.Contains(t, cat.ClaimedDatabases(), db)
			require.NoError(t, cat.UseDatabases(t.Context(), db))
			assert.Empty(t, monitor.take(), "claimed gate sends nothing")
		})
	}
}

func TestPrepareDatabasesProtectsPCSMDatabase(t *testing.T) {
	t.Parallel()

	client, monitor := collisionClient(t, targetMongoURI)
	require.NoError(t, client.Database(config.PCSMDatabase).CreateCollection(t.Context(), "collision_sentinel"))
	t.Cleanup(func() {
		require.NoError(t, client.Database(config.PCSMDatabase).Collection("collision_sentinel").Drop(context.Background()))
	})
	monitor.take()
	cat := NewCatalog(nil, client, mdb.ServerVersion{}, CollisionDropDatabases, sel.Resolver{})
	err := cat.PrepareDatabases(t.Context(), []string{config.PCSMDatabase})
	assert.True(t, IsTargetDatabaseError(err))
	var collision NamespaceCollisionError
	require.ErrorAs(t, err, &collision)
	assert.Equal(t, []string{config.PCSMDatabase}, collision.Databases)
	assert.Equal(t, []string{"listDatabases"}, collisionCommandNames(t, monitor.take()))
	assert.Empty(t, cat.ClaimedDatabases())
}

func collisionFailCommand(t *testing.T, client *mongo.Client, command string, code int32) {
	t.Helper()
	require.NoError(t, client.Database("admin").RunCommand(t.Context(), bson.D{
		{"configureFailPoint", "failCommand"},
		{"mode", bson.D{{"times", 1}}},
		{"data", bson.D{{"failCommands", bson.A{command}}, {"errorCode", code}}},
	}).Err(), "failpoint setup must succeed")
	t.Cleanup(func() {
		require.NoError(t, client.Database("admin").RunCommand(context.Background(), bson.D{
			{"configureFailPoint", "failCommand"}, {"mode", "off"},
		}).Err())
	})
}

//nolint:paralleltest // failCommand is shared by every client of the target process.
func TestDatabaseListingFailureRecordsNothing(t *testing.T) {
	for _, prepare := range []bool{false, true} {
		t.Run(fmt.Sprint("prepare=", prepare), func(t *testing.T) {
			client, _ := collisionClient(t, targetMongoURI)
			cat := NewCatalog(nil, client, mdb.ServerVersion{}, CollisionFailDatabases, sel.Resolver{})
			collisionFailCommand(t, client, "listDatabases", 13)
			var err error
			if prepare {
				require.NoError(t, cat.Recover(&Checkpoint{TargetDatabases: map[string]string{"earlier": "earlier"}}))
				err = cat.PrepareDatabases(t.Context(), []string{"new"})
			} else {
				err = cat.UseDatabases(t.Context(), "new")
			}
			assertTargetCommandError(t, err, 13)
			assert.Empty(t, cat.ClaimedDatabases())
			assert.Nil(t, collisionCheckpoint(t, cat))
		})
	}
}

func assertTargetCommandError(t *testing.T, err error, code int32) {
	t.Helper()
	require.Error(t, err)
	assert.True(t, IsTargetDatabaseError(err))
	var commandErr mongo.CommandError
	require.ErrorAs(t, err, &commandErr)
	assert.Equal(t, code, commandErr.Code)
}

//nolint:paralleltest // failCommand is shared by every client of the target process.
func TestDropDatabaseFailurePreservesCatalog(t *testing.T) {
	for _, code := range []int32{26, 13} {
		for _, release := range []bool{false, true} {
			t.Run(fmt.Sprintf("code=%d/disown=%t", code, release), func(t *testing.T) {
				client, monitor := collisionClient(t, targetMongoURI)
				db := collisionDatabase(t, client)
				cat := NewCatalog(nil, client, mdb.ServerVersion{}, CollisionDropDatabases, sel.Resolver{})
				if release {
					require.NoError(t, cat.UseDatabases(t.Context(), db))
					require.NoError(t, cat.CreateCollection(t.Context(), db, "foreign", &CreateCollectionOptions{}))
				}
				_, err := client.Database(db).Collection("foreign").InsertOne(t.Context(), bson.D{{"_id", 1}})
				require.NoError(t, err)
				before := collisionCheckpoint(t, cat)
				collisionFailCommand(t, client, "dropDatabase", code)
				monitor.take()
				if release {
					err = cat.disownDatabase(t.Context(), cat.pair(db))
				} else {
					err = cat.UseDatabases(t.Context(), db)
				}
				assertTargetCommandError(t, err, code)
				assert.Equal(t, before, collisionCheckpoint(t, cat))
				if release {
					assert.Contains(t, cat.ClaimedDatabases(), db)
					assert.Contains(t, before.Catalog[db].Collections, "foreign")
				} else {
					assert.Empty(t, cat.ClaimedDatabases())
				}
				commands := monitor.take()
				drops := 0
				for _, name := range collisionCommandNames(t, commands) {
					if name == "dropDatabase" {
						drops++
					}
				}
				assert.Equal(t, 1, drops)
				count, err := client.Database(db).Collection("foreign").CountDocuments(t.Context(), bson.D{})
				require.NoError(t, err)
				assert.EqualValues(t, 1, count)
			})
		}
	}
}

func TestCatalogRecordSurvivesCollectionAndViewDrops(t *testing.T) {
	t.Parallel()

	for _, view := range []bool{false, true} {
		t.Run(fmt.Sprint("view=", view), func(t *testing.T) {
			t.Parallel()

			client, _ := collisionClient(t, targetMongoURI)
			db := collisionDatabase(t, client)
			cat := NewCatalog(nil, client, mdb.ServerVersion{}, CollisionDropCollections, sel.Resolver{})
			opts := &CreateCollectionOptions{}
			if view {
				opts.ViewOn = "absent"
				opts.Pipeline = bson.A{}
			}
			require.NoError(t, cat.CreateCollection(t.Context(), db, "last", opts))
			if view {
				assert.Empty(t, collisionCheckpoint(t, cat).Catalog)
			}
			require.NoError(t, cat.DropCollection(t.Context(), db, "last"))
			cp := collisionCheckpoint(t, cat)
			assert.Empty(t, cp.Catalog)
			assert.Equal(t, map[string]string{db: db}, cp.TargetDatabases)
		})
	}
}

func TestApplySourceDropDatabaseStaleKeepsNewerData(t *testing.T) {
	t.Parallel()

	for _, resolution := range []CollisionResolution{
		CollisionFailDatabases, CollisionDropDatabases, CollisionDropCollections,
	} {
		t.Run(string(resolution), func(t *testing.T) {
			t.Parallel()

			client, _ := collisionClient(t, targetMongoURI)
			db := collisionDatabase(t, client)
			_, err := client.Database(db).Collection("orders").InsertOne(t.Context(), bson.D{{"_id", "newer"}})
			require.NoError(t, err)
			cat := NewCatalog(nil, client, mdb.ServerVersion{}, resolution, sel.Resolver{})
			require.NoError(t, cat.claimPairs(cat.pair(db)))

			require.NoError(t, cat.ApplySourceDropDatabase(t.Context(), db, true, true, true))

			assert.True(t, cat.IsDatabaseClaimed(db))
			var doc bson.M
			require.NoError(t, client.Database(db).Collection("orders").
				FindOne(t.Context(), bson.D{{"_id", "newer"}}).Decode(&doc))
			assert.Equal(t, "newer", doc["_id"])
		})
	}
}

// Under fail and dropDbs the claim on a database the migration had not used is
// saved before the operation's first target command, and only once.
func TestUseDatabaseSavesRecordBeforeFirstWrite(t *testing.T) {
	t.Parallel()

	for _, resolution := range []CollisionResolution{
		CollisionFailDatabases, CollisionDropDatabases, CollisionDropCollections,
	} {
		t.Run(string(resolution), func(t *testing.T) {
			t.Parallel()

			client, _ := collisionClient(t, targetMongoURI)
			db := collisionDatabase(t, client)
			cat := NewCatalog(nil, client, mdb.ServerVersion{}, resolution, sel.Resolver{})
			saves := 0
			cat.SetClaimSaver(func(ctx context.Context) error {
				saves++
				assert.Equal(t, db, collisionCheckpoint(t, cat).TargetDatabases[db])
				exists, err := mdb.DatabaseExists(ctx, client, db)
				require.NoError(t, err)
				assert.False(t, exists, "the save must precede the first write")

				return nil
			})

			require.NoError(t, cat.CreateCollection(t.Context(), db, "orders", &CreateCollectionOptions{}))
			require.NoError(t, cat.CreateCollection(t.Context(), db, "payments", &CreateCollectionOptions{}))

			if resolution == CollisionDropCollections {
				assert.Zero(t, saves)
			} else {
				assert.Equal(t, 1, saves)
			}
			assert.Contains(t, cat.ClaimedDatabases(), db)
		})
	}
}

// A failed save sends no write and forgets the claim, so a retry checks and
// saves again.
func TestUseDatabaseFailedSaveForgetsRecord(t *testing.T) {
	t.Parallel()

	client, commands := collisionClient(t, targetMongoURI)
	db := collisionDatabase(t, client)
	cat := NewCatalog(nil, client, mdb.ServerVersion{}, CollisionFailDatabases, sel.Resolver{})
	errWriterGone := errors.New("checkpoint writer gone")
	saveErr := errWriterGone
	saves := 0
	cat.SetClaimSaver(func(context.Context) error {
		saves++

		return saveErr
	})

	err := cat.CreateCollection(t.Context(), db, "orders", &CreateCollectionOptions{})
	require.ErrorIs(t, err, errWriterGone)
	assert.True(t, IsTargetDatabaseError(err))
	assert.NotContains(t, cat.ClaimedDatabases(), db)
	assert.NotContains(t, collisionCommandNames(t, commands.take()), "create")

	saveErr = nil
	require.NoError(t, cat.CreateCollection(t.Context(), db, "orders", &CreateCollectionOptions{}))
	assert.Equal(t, 2, saves)
	assert.Contains(t, cat.ClaimedDatabases(), db)
}

func TestRenameGatesEveryDatabase(t *testing.T) {
	t.Parallel()

	for _, destination := range []bool{false, true} {
		t.Run(fmt.Sprint("destination=", destination), func(t *testing.T) {
			t.Parallel()

			client, monitor := collisionClient(t, targetMongoURI)
			from := collisionDatabase(t, client)
			to := collisionDatabase(t, client)
			require.NoError(t, client.Database(from).CreateCollection(t.Context(), "orders"))
			require.NoError(t, client.Database(to).CreateCollection(t.Context(), "foreign"))
			cat := NewCatalog(nil, client, mdb.ServerVersion{}, CollisionFailDatabases, sel.Resolver{})
			occupied := from
			if destination {
				require.NoError(t, cat.Recover(&Checkpoint{TargetDatabases: map[string]string{from: from}}))
				occupied = to
			}
			monitor.take()
			err := cat.Rename(t.Context(), from, "orders", to, "renamed")
			assert.True(t, IsTargetDatabaseError(err))
			var collision NamespaceCollisionError
			require.ErrorAs(t, err, &collision)
			assert.Equal(t, []string{occupied}, collision.Databases)
			commands := monitor.take()
			require.Equal(t, []string{"listDatabases"}, collisionCommandNames(t, commands))
			assertCollisionListing(t, commands[0], occupied)
			assert.NotContains(t, cat.ClaimedDatabases(), occupied)
		})
	}
}

// A gate rejection reaches the caller of CreateIndexes: no index is sent and
// none is recorded as failed for finalize to retry.
func TestCreateIndexesReturnsGateRejection(t *testing.T) {
	t.Parallel()

	client, monitor := collisionClient(t, targetMongoURI)
	db := collisionDatabase(t, client)
	require.NoError(t, client.Database(db).CreateCollection(t.Context(), "foreign"))
	cat := NewCatalog(nil, client, mdb.ServerVersion{}, CollisionFailDatabases, sel.Resolver{})
	keys, err := bson.Marshal(bson.D{{"value", 1}})
	require.NoError(t, err)
	monitor.take()

	err = cat.CreateIndexes(t.Context(), db, "orders",
		[]*mdb.IndexSpecification{{Name: "value_1", KeysDocument: keys, Version: 2}})
	assert.True(t, IsTargetDatabaseError(err))
	var collision NamespaceCollisionError
	require.ErrorAs(t, err, &collision)
	assert.Equal(t, []string{db}, collision.Databases)
	assert.Equal(t, []string{"listDatabases"}, collisionCommandNames(t, monitor.take()))
	assert.Empty(t, cat.Databases[db].Collections["orders"].Indexes)
}

func TestDatabaseDropRequiresExplicitPrivilege(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	version := os.Getenv("MONGO_VERSION")
	if version == "" {
		version = "8.0.29-13"
	}
	request := testcontainers.ContainerRequest{
		Image:        "percona/percona-server-mongodb:" + version,
		ExposedPorts: []string{"27017/tcp"},
		Cmd: []string{
			"mongod", "--quiet", "--bind_ip_all", "--auth",
			"--dbpath", "/data/db", "--wiredTigerCacheSizeGB", "0.5",
		},
		WaitingFor: wait.ForLog("Waiting for connections").WithStartupTimeout(time.Minute),
	}
	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: request,
		Started:          true,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, container.Terminate(context.Background())) })
	exitCode, output, err := container.Exec(ctx, []string{
		"mongosh", "--quiet", "--eval",
		`db.getSiblingDB("admin").createUser({user:"admin",pwd:"secret",roles:["root"]})`,
	})
	require.NoError(t, err)
	text, err := io.ReadAll(output)
	require.NoError(t, err)
	require.Equal(t, 0, exitCode, "%s", text)
	host, err := container.Host(ctx)
	require.NoError(t, err)
	port, err := container.MappedPort(ctx, "27017/tcp")
	require.NoError(t, err)
	uri := "mongodb://%s:secret@" + net.JoinHostPort(host, port.Port()) + "/?authSource=admin&directConnection=true"
	admin, _ := collisionClient(t, fmt.Sprintf(uri, "admin"))
	roles := bson.A{"restore", "clusterMonitor", "clusterManager", "readWriteAnyDatabase"}
	require.NoError(t, admin.Database("admin").RunCommand(ctx, bson.D{
		{"createUser", "pcsm"}, {"pwd", "secret"}, {"roles", roles},
	}).Err())
	client, _ := collisionClient(t, fmt.Sprintf(uri, "pcsm"))

	acquireDB := collisionDatabase(t, admin)
	releaseDB := collisionDatabase(t, admin)
	for _, db := range []string{acquireDB, releaseDB} {
		_, err = admin.Database(db).Collection("foreign").InsertOne(ctx, bson.D{{"_id", 1}})
		require.NoError(t, err)
	}
	acquire := NewCatalog(nil, client, mdb.ServerVersion{}, CollisionDropDatabases, sel.Resolver{})
	release := NewCatalog(nil, client, mdb.ServerVersion{}, CollisionFailDatabases, sel.Resolver{})
	require.NoError(t, release.Recover(&Checkpoint{
		TargetDatabases: map[string]string{releaseDB: releaseDB},
		Catalog: map[string]databaseCatalog{releaseDB: {
			Collections: map[string]collectionCatalog{"foreign": {}},
		}},
	}))
	before := collisionCheckpoint(t, release)
	assertTargetCommandError(t, acquire.UseDatabases(ctx, acquireDB), 13)
	assert.Empty(t, acquire.ClaimedDatabases())
	assertTargetCommandError(t, release.disownDatabase(ctx, release.pair(releaseDB)), 13)
	assert.Equal(t, before, collisionCheckpoint(t, release))
	for _, db := range []string{acquireDB, releaseDB} {
		count, countErr := admin.Database(db).Collection("foreign").CountDocuments(ctx, bson.D{})
		require.NoError(t, countErr)
		assert.EqualValues(t, 1, count)
	}

	require.NoError(t, admin.Database("admin").RunCommand(ctx, bson.D{
		{"createRole", "dropDatabases"},
		{"privileges", bson.A{bson.D{
			{"resource", bson.D{{"db", ""}, {"collection", ""}}},
			{"actions", bson.A{"dropDatabase"}},
		}}},
		{"roles", bson.A{}},
	}).Err())
	require.NoError(t, admin.Database("admin").RunCommand(ctx, bson.D{
		{"grantRolesToUser", "pcsm"}, {"roles", bson.A{"dropDatabases"}},
	}).Err())
	require.NoError(t, acquire.UseDatabases(ctx, acquireDB))
	assert.Equal(t, map[string]struct{}{acquireDB: {}}, acquire.ClaimedDatabases())
	require.NoError(t, release.disownDatabase(ctx, release.pair(releaseDB)))
	assert.Nil(t, collisionCheckpoint(t, release))
	for _, db := range []string{acquireDB, releaseDB} {
		colls, listErr := admin.Database(db).ListCollectionNames(ctx, bson.D{})
		require.NoError(t, listErr)
		assert.Empty(t, colls)
	}
}
