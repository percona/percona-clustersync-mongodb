//go:build integration

package clone_test

import (
	"context"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/pcsm/clone"
	"github.com/percona/percona-clustersync-mongodb/sel"
	"github.com/percona/percona-clustersync-mongodb/util"
)

// sentCommand is one command a client started, the database it was sent to
// and the databases its payload names: a command sent to admin names the
// database it acts on there.
type sentCommand struct {
	db, name string
	names    []string
}

// payloadDatabases returns the databases the payload of command names: the
// namespaces of a renameCollection or a shardCollection, and the databases a
// listDatabases filter asks for.
func payloadDatabases(name string, command bson.Raw) []string {
	var dbs []string

	addNS := func(key string) {
		if ns, ok := command.Lookup(key).StringValueOK(); ok {
			db, _, _ := strings.Cut(ns, ".")
			dbs = append(dbs, db)
		}
	}

	switch name {
	case "renameCollection":
		addNS("renameCollection")
		addNS("to")
	case "shardCollection":
		addNS("shardCollection")
	case "listDatabases":
		filter := command.Lookup("filter", "name")
		if db, ok := filter.StringValueOK(); ok {
			dbs = append(dbs, db)
		}

		doc, isDoc := filter.DocumentOK()
		in, isArray := doc.Lookup("$in").ArrayOK()

		if isDoc && isArray {
			values, _ := in.Values()
			for _, value := range values {
				if db, ok := value.StringValueOK(); ok {
					dbs = append(dbs, db)
				}
			}
		}
	}

	return dbs
}

// commandLog records the commands a client starts. Only the client under test
// is monitored: a test seeds and inspects the target through another client.
type commandLog struct {
	mu       sync.Mutex
	commands []sentCommand
}

func (l *commandLog) monitor() *event.CommandMonitor {
	return &event.CommandMonitor{
		Started: func(_ context.Context, cmd *event.CommandStartedEvent) {
			l.mu.Lock()
			l.commands = append(l.commands, sentCommand{
				db: cmd.DatabaseName, name: cmd.CommandName,
				names: payloadDatabases(cmd.CommandName, cmd.Command),
			})
			l.mu.Unlock()
		},
	}
}

func (l *commandLog) reset() {
	l.mu.Lock()
	l.commands = nil
	l.mu.Unlock()
}

// sent returns the names of the commands started so far.
func (l *commandLog) sent() []string {
	l.mu.Lock()
	defer l.mu.Unlock()

	names := make([]string, len(l.commands))
	for i, cmd := range l.commands {
		names[i] = cmd.name
	}

	return names
}

// sentTo returns the names of the commands started so far that addressed
// database db, sent to it or naming it in their payload, nil when there is
// none.
func (l *commandLog) sentTo(db string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()

	var names []string
	for _, cmd := range l.commands {
		if cmd.db == db || slices.Contains(cmd.names, db) {
			names = append(names, cmd.name)
		}
	}

	return names
}

func uniqueDB(prefix string) string {
	return prefix + "_" + bson.NewObjectID().Hex()
}

func dropAfter(t *testing.T, clients []*mongo.Client, dbs ...string) {
	t.Helper()

	t.Cleanup(func() {
		ctx := context.WithoutCancel(t.Context())
		for _, client := range clients {
			for _, db := range dbs {
				require.NoError(t, util.CtxWithTimeout(ctx, 10*time.Second, client.Database(db).Drop))
			}
		}
	})
}

// With failDbs, an occupied target database the clone inventory copies into stops the
// clone in Start: the target is only listed, the same-named collection keeps
// its documents, and the clone is not started.
func TestCloneStart_OccupiedTargetDatabaseFailsBeforeAnyWrite(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	source := connect(ctx, t, sourceURI)
	var commands commandLog
	target := connectWithMonitor(ctx, t, targetURI, commands.monitor())
	db := uniqueDB("pcsm232_occupied")
	dropAfter(t, []*mongo.Client{source, target}, db)

	_, err := source.Database(db).Collection("orders").InsertOne(ctx, bson.D{{"_id", 1}, {"v", "source"}})
	require.NoError(t, err)
	targetOrders := target.Database(db).Collection("orders")
	_, err = targetOrders.InsertMany(ctx, []any{
		bson.D{{"_id", 1}, {"v", "target"}},
		bson.D{{"_id", 2}, {"v", "target-only"}},
	})
	require.NoError(t, err)

	sourceVer, err := mdb.Version(ctx, source)
	require.NoError(t, err)
	cat := catalog.NewCatalog(source, target, sourceVer, catalog.CollisionFailDatabases, sel.Resolver{})
	c := clone.NewClone(source, target, cat, includeResolver(t, db+".*"), &clone.Options{}, false)

	commands.reset()
	err = c.Start(ctx)

	require.True(t, catalog.IsTargetDatabaseError(err), "got %v", err)
	var collision catalog.NamespaceCollisionError
	require.ErrorAs(t, err, &collision)
	assert.Equal(t, []string{db}, collision.Databases)

	sent := commands.sent()
	assert.Contains(t, sent, "listDatabases")
	for _, write := range []string{"drop", "dropDatabase", "create", "createIndexes", "insert", "delete", "update"} {
		assert.NotContains(t, sent, write, "the start check must not write to the target")
	}

	status := c.Status()
	assert.False(t, status.IsStarted())
	assert.True(t, status.FinishTime.IsZero())
	assert.Nil(t, c.Checkpoint(), "an unstarted clone has no checkpoint")
	assert.Empty(t, cat.ClaimedDatabases())

	var docs []bson.M
	cur, err := targetOrders.Find(ctx, bson.D{}, nil)
	require.NoError(t, err)
	require.NoError(t, cur.All(ctx, &docs))
	assert.ElementsMatch(t, []bson.M{
		{"_id": int32(1), "v": "target"},
		{"_id": int32(2), "v": "target-only"},
	}, docs)
}

var errStartNotSaved = errors.New("start not saved")

// Under failDbs, Start saves the started clone before its first target write.
// A failed save leaves the clone unstarted and the target unwritten.
func TestCloneStart_SavesStartedCloneBeforeFirstWrite(t *testing.T) {
	t.Parallel()

	targetWrites := []string{"drop", "dropDatabase", "create", "createIndexes", "insert", "delete", "update"}

	for _, tt := range []struct {
		name    string
		saveErr error
	}{
		{"saved", nil},
		{"not saved", errStartNotSaved},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			source := connect(ctx, t, sourceURI)
			var commands commandLog
			target := connectWithMonitor(ctx, t, targetURI, commands.monitor())
			db := uniqueDB("pcsm232_started")
			dropAfter(t, []*mongo.Client{source, target}, db)

			_, err := source.Database(db).Collection("orders").InsertOne(ctx, bson.D{{"_id", 1}})
			require.NoError(t, err)

			sourceVer, err := mdb.Version(ctx, source)
			require.NoError(t, err)
			cat := catalog.NewCatalog(source, target, sourceVer, catalog.CollisionFailDatabases, sel.Resolver{})
			c := clone.NewClone(source, target, cat, includeResolver(t, db+".*"), &clone.Options{}, false)

			var saved *clone.Checkpoint
			var sentBeforeSave []string
			c.SetStartSaver(func(context.Context) error {
				saved = c.Checkpoint()
				sentBeforeSave = commands.sent()

				return tt.saveErr
			})

			commands.reset()
			err = c.Start(ctx)

			require.NotNil(t, saved, "the save captures a started clone")
			assert.False(t, saved.StartTime.IsZero())
			assert.True(t, saved.FinishTime.IsZero())
			for _, write := range targetWrites {
				assert.NotContains(t, sentBeforeSave, write, "the save precedes every target write")
			}

			if tt.saveErr != nil {
				require.ErrorIs(t, err, tt.saveErr)
				status := c.Status()
				assert.False(t, status.IsStarted())
				assert.Nil(t, c.Checkpoint(), "an unstarted clone has no checkpoint")
				for _, write := range targetWrites {
					assert.NotContains(t, commands.sent(), write, "a clone whose start was not saved copies nothing")
				}

				return
			}

			require.NoError(t, err)
			awaitClone(ctx, t, c.Done(), "clone did not finish")
			require.NoError(t, c.Status().Err)
			count, err := target.Database(db).Collection("orders").CountDocuments(ctx, bson.D{})
			require.NoError(t, err)
			assert.Equal(t, int64(1), count)
		})
	}
}

// A source database the filter selects nothing of is not in the clone inventory and
// is not checked, even when the target holds a database of that name.
func TestCloneStart_ChecksOnlyInventoryDatabases(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	source := connect(ctx, t, sourceURI)
	target := connect(ctx, t, targetURI)
	selected := uniqueDB("pcsm232_selected")
	excluded := uniqueDB("pcsm232_excluded")
	dropAfter(t, []*mongo.Client{source, target}, selected, excluded)

	_, err := source.Database(selected).Collection("c").InsertOne(ctx, bson.D{{"_id", 1}})
	require.NoError(t, err)
	_, err = source.Database(excluded).Collection("c").InsertOne(ctx, bson.D{{"_id", 1}})
	require.NoError(t, err)
	_, err = target.Database(excluded).Collection("foreign").InsertOne(ctx, bson.D{{"_id", "keep"}})
	require.NoError(t, err)

	sourceVer, err := mdb.Version(ctx, source)
	require.NoError(t, err)
	cat := catalog.NewCatalog(source, target, sourceVer, catalog.CollisionFailDatabases, sel.Resolver{})
	c := clone.NewClone(source, target, cat, includeResolver(t, selected+".*"), &clone.Options{}, false)

	require.NoError(t, c.Start(ctx))
	assert.Equal(t, map[string]struct{}{selected: {}}, cat.ClaimedDatabases())
	awaitClone(ctx, t, c.Done(), "clone did not finish")
	require.NoError(t, c.Status().Err)

	count, err := target.Database(excluded).Collection("foreign").CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	assert.Equal(t, int64(1), count)
}

// A clone starting with recovered database claims prepares again from its
// clone inventory: a claim whose source database is absent is not kept.
func TestCloneStart_RestoredRecordsFollowTheNewInventory(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	source := connect(ctx, t, sourceURI)
	target := connect(ctx, t, targetURI)
	kept := uniqueDB("pcsm232_kept")
	gone := uniqueDB("pcsm232_gone")
	dropAfter(t, []*mongo.Client{source, target}, kept)

	_, err := source.Database(kept).Collection("c").InsertOne(ctx, bson.D{{"_id", 1}})
	require.NoError(t, err)

	sourceVer, err := mdb.Version(ctx, source)
	require.NoError(t, err)
	cat := catalog.NewCatalog(source, target, sourceVer, catalog.CollisionFailDatabases, sel.Resolver{})
	require.NoError(t, cat.Recover(&catalog.Checkpoint{
		TargetDatabases: map[string]string{kept: kept, gone: gone},
	}))
	c := clone.NewClone(source, target, cat,
		includeResolver(t, kept+".*", gone+".*"), &clone.Options{}, false)

	require.NoError(t, c.Start(ctx))
	awaitClone(ctx, t, c.Done(), "clone did not finish")
	require.NoError(t, c.Status().Err)
	assert.Equal(t, map[string]struct{}{kept: {}}, cat.ClaimedDatabases())
}

// With failColls, the start check lists every clone inventory name once and stops
// the clone on those the target already holds, naming each, before any write.
// Other collections of the database never collide, and the database itself
// is no collision: the migration copies next to them.
func TestCloneStart_FailCollsChecksOnlyInventoryNames(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	source := connect(ctx, t, sourceURI)
	var commands commandLog
	target := connectWithMonitor(ctx, t, targetURI, commands.monitor())
	db := uniqueDB("pcsm232_colls")
	dropAfter(t, []*mongo.Client{source, target}, db)

	for _, coll := range []string{"orders", "items", "fresh"} {
		_, err := source.Database(db).Collection(coll).InsertOne(ctx, bson.D{{"_id", 1}})
		require.NoError(t, err)
	}
	for _, coll := range []string{"orders", "items", "foreign"} {
		_, err := target.Database(db).Collection(coll).InsertOne(ctx, bson.D{{"_id", "foreign"}})
		require.NoError(t, err)
	}

	sourceVer, err := mdb.Version(ctx, source)
	require.NoError(t, err)
	cat := catalog.NewCatalog(source, target, sourceVer, catalog.CollisionFailCollections, sel.Resolver{})
	c := clone.NewClone(source, target, cat,
		sel.Unmapped(sel.NewScope([]string{db + ".*"}, nil)), &clone.Options{}, false)

	commands.reset()
	err = c.Start(ctx)

	require.True(t, catalog.IsTargetDatabaseError(err), "got %v", err)
	var collision catalog.NamespaceCollisionError
	require.ErrorAs(t, err, &collision)
	assert.Equal(t, []string{db + ".items", db + ".orders"}, collision.Namespaces)
	sent := commands.sent()
	for _, write := range []string{"drop", "dropDatabase", "create", "createIndexes", "insert"} {
		assert.NotContains(t, sent, write, "the start check must not write to the target")
	}
	status := c.Status()
	assert.False(t, status.IsStarted())

	// Only the foreign collection is left: the migration copies next to it.
	require.NoError(t, target.Database(db).Collection("orders").Drop(ctx))
	require.NoError(t, target.Database(db).Collection("items").Drop(ctx))
	cat = catalog.NewCatalog(source, target, sourceVer, catalog.CollisionFailCollections, sel.Resolver{})
	c = clone.NewClone(source, target, cat,
		sel.Unmapped(sel.NewScope([]string{db + ".*"}, nil)), &clone.Options{}, false)
	require.NoError(t, c.Start(ctx))
	awaitClone(ctx, t, c.Done(), "clone did not finish")
	require.NoError(t, c.Status().Err)

	names, err := target.Database(db).ListCollectionNames(ctx, bson.D{})
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"orders", "items", "fresh", "foreign"}, names)
	n, err := target.Database(db).Collection("foreign").CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	assert.EqualValues(t, 1, n, "another writer's collection is never touched")
	for _, coll := range []string{"orders", "items", "fresh"} {
		assert.True(t, cat.CollectionClaimed(db, coll), "the clone claims what it created")
	}
}
