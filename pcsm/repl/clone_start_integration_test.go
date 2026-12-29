//go:build integration

package repl //nolint:testpackage // Drives the real clone, dispatcher and catalog together.

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/pcsm/clone"
	"github.com/percona/percona-clustersync-mongodb/sel"
	"github.com/percona/percona-clustersync-mongodb/util"
)

const (
	// noteReplyFailpoint holds the reply of a command that has already run.
	noteReplyFailpoint = "waitAfterCommandFinishesExecution"
	// openCreateFailpoint holds a create that took its cluster time and has
	// not committed.
	openCreateFailpoint = "hangBeforeLoggingCreateCollection"
	// openDDLFailpoint holds a DDL on an existing collection the same way.
	// MongoDB 6.0 doesn't have it.
	openDDLFailpoint = "hangAfterPreCommittingCatalogUpdates"
)

// TestCloneThenRepl_CreateOpenAtCloneStart holds a create open while the clone
// starts (PCSM-408): the create takes a cluster time before the clone's start
// timestamp and commits after it. The change stream never delivers it, so the
// clone inventory must wait for it. Without the wait the collection is lost,
// and the first write after the clone fails the migration under the failing
// resolutions.
//
// The source defaults to w: 1, where a write is acknowledged with an earlier
// one still open.
//
//nolint:paralleltest // Server-wide failpoints on one source shared by serial subtests.
func TestCloneThenRepl_CreateOpenAtCloneStart(t *testing.T) {
	require.NoError(t, util.CtxWithTimeout(t.Context(), 4*time.Minute, func(ctx context.Context) error {
		sourceURI := newReplTestReplicaSet(ctx, t)
		source := connectReplTestClient(ctx, t, sourceURI, nil)
		targetURI := newReplTestReplicaSet(ctx, t)
		ver, err := mdb.Version(ctx, source)
		require.NoError(t, err)
		require.NoError(t, source.Database("admin").RunCommand(ctx, bson.D{
			{Key: "setDefaultRWConcern", Value: 1},
			{Key: "defaultWriteConcern", Value: bson.D{{Key: "w", Value: 1}}},
		}).Err())

		for i, tc := range []struct {
			resolution catalog.CollisionResolution
			occupied   bool // the target holds the collection with other options
		}{
			{resolution: catalog.CollisionFailDatabases},
			{resolution: catalog.CollisionFailCollections},
			{resolution: catalog.CollisionDropDatabases},
			{resolution: catalog.CollisionDropDatabases, occupied: true},
			{resolution: catalog.CollisionDropCollections},
			{resolution: catalog.CollisionDropCollections, occupied: true},
		} {
			t.Run(fmt.Sprintf("%s/occupied=%t", tc.resolution, tc.occupied), func(t *testing.T) {
				f := newCloneStartFixture(ctx, t, source, targetURI, ver, tc.resolution, i)
				if tc.occupied {
					require.NoError(t, createCloneStartCollection(ctx, f.target, f.db, "en", "old", "stale"))
				}

				// The clone waits for the create, or lists its inventory without it.
				pastStart := make(chan struct{})
				reached := sync.OnceFunc(func() { close(pastStart) })
				cloneSource := connectReplTestClient(ctx, t, sourceURI, &event.CommandMonitor{
					Started: func(_ context.Context, e *event.CommandStartedEvent) {
						if waitsForOpenWrites(e) {
							reached()
						}
					},
					Succeeded: func(_ context.Context, e *event.CommandSucceededEvent) {
						if e.CommandName == "listDatabases" {
							reached()
						}
					},
				})
				c := newCloneStartClone(cloneSource, f, f.db+".*")

				// The note behind the start timestamp is written, its reply held.
				awaitNote, releaseNote := holdAtFailpoint(ctx, t, source, noteReplyFailpoint,
					bson.D{{Key: "commands", Value: bson.A{"appendOplogNote"}}})
				started := make(chan error, 1)
				go func() { started <- c.Start(ctx) }()
				awaitNote()

				awaitCreate, releaseCreate := holdAtFailpoint(ctx, t, source, openCreateFailpoint, bson.D{})
				created := make(chan error, 1)
				go func() { created <- createCloneStartCollection(ctx, source, f.db, "fr", "x", "d_0", "d_1") }()
				awaitCreate()

				// Another write moves the clock the reply carries past the create.
				f.insert(ctx, source, f.control, "marker", "clock")
				releaseNote()

				awaitSignal(ctx, t, pastStart, "the clone neither waited nor listed its inventory")
				releaseCreate()
				require.NoError(t, awaitSignal(ctx, t, created, "the held create did not finish"))
				require.NoError(t, awaitSignal(ctx, t, started, "the clone did not start"))
				awaitSignal(ctx, t, c.Done(), "clone did not finish")
				status := c.Status()
				require.NoError(t, status.Err)
				createTS := cloneWindowOplogTS(ctx, t, source,
					bson.D{{Key: "ns", Value: f.db + ".$cmd"}, {Key: "o.create", Value: "a"}})
				require.True(t, createTS.Before(status.StartTS),
					"the create at %v must precede the start timestamp %v", createTS, status.StartTS)

				f.insert(ctx, source, f.db, "a", "late")
				f.start(ctx, status.StartTS, status.FinishTS, f.db+".*")
				f.marker(ctx, "caught_up")
				f.pause(ctx)

				assert.Equal(t, readCloneStartDatabase(ctx, t, source, f.db),
					readCloneStartDatabase(ctx, t, f.target, f.db))
			})
		}

		return nil
	}))
}

// TestCloneThenRepl_RenameIntoScopeBeforeCloneStart renames an excluded
// collection to a selected name right before the clone starts. The clone copies
// it under that name. Replaying the rename would fail the migration, so the
// start timestamp must lie after everything that finished before the start.
//
//nolint:paralleltest // One source/target container pair shared by serial subtests.
func TestCloneThenRepl_RenameIntoScopeBeforeCloneStart(t *testing.T) {
	require.NoError(t, util.CtxWithTimeout(t.Context(), 2*time.Minute, func(ctx context.Context) error {
		source := connectReplTestClient(ctx, t, newReplTestReplicaSet(ctx, t), nil)
		targetURI := newReplTestReplicaSet(ctx, t)
		ver, err := mdb.Version(ctx, source)
		require.NoError(t, err)

		for i, resolution := range []catalog.CollisionResolution{
			catalog.CollisionFailDatabases, catalog.CollisionFailCollections,
		} {
			t.Run(string(resolution), func(t *testing.T) {
				f := newCloneStartFixture(ctx, t, source, targetURI, ver, resolution, i)
				require.NoError(t, createCloneStartCollection(ctx, source, f.db, "fr", "x", "d_0"))
				f.rename(ctx, f.db, "a", f.db, "b")

				c := newCloneStartClone(source, f, f.db+".b")
				require.NoError(t, c.Start(ctx))
				awaitSignal(ctx, t, c.Done(), "clone did not finish")
				status := c.Status()
				require.NoError(t, status.Err)

				f.start(ctx, status.StartTS, status.FinishTS, f.db+".b")
				f.marker(ctx, "caught_up")
				f.pause(ctx)
				f.has(ctx, f.target, f.db, "b", "d_0", true)
			})
		}

		return nil
	}))
}

// TestCloneThenRepl_DDLOpenAtCollectionCopy holds a DDL open while the clone
// starts to copy its collection (PCSM-408): the DDL takes a cluster time before
// the one the clone captures for the copy and commits after it. Catch-up takes
// a DDL up to the captured time for part of the copy and skips it, so the copy
// must wait for it. Without the wait the target never gets the DDL.
//
//nolint:paralleltest // Server-wide failpoint on one source shared by serial subtests.
func TestCloneThenRepl_DDLOpenAtCollectionCopy(t *testing.T) {
	require.NoError(t, util.CtxWithTimeout(t.Context(), 3*time.Minute, func(ctx context.Context) error {
		sourceURI := newReplTestReplicaSet(ctx, t)
		source := connectReplTestClient(ctx, t, sourceURI, nil)
		ver, err := mdb.Version(ctx, source)
		require.NoError(t, err)
		if ver.Major() < 7 {
			t.Skipf("MongoDB %s has no failpoint %s", ver, openDDLFailpoint)
		}
		targetURI := newReplTestReplicaSet(ctx, t)

		for i, tc := range []struct {
			name string // of the oplog entry
			run  func(ctx context.Context, db *mongo.Database) error
		}{
			{name: "collMod", run: func(ctx context.Context, db *mongo.Database) error {
				return db.RunCommand(ctx, bson.D{
					{Key: "collMod", Value: "a"},
					{Key: "validator", Value: bson.D{{Key: "x", Value: bson.D{{Key: "$ne", Value: 7}}}}},
				}).Err()
			}},
			{name: "createIndexes", run: func(ctx context.Context, db *mongo.Database) error {
				_, createErr := db.Collection("a").Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{Key: "y", Value: 1}}})

				return createErr //nolint:wrapcheck // Only asserted.
			}},
			{name: "dropIndexes", run: func(ctx context.Context, db *mongo.Database) error {
				return db.Collection("a").Indexes().DropOne(ctx, "x_1")
			}},
			{name: "renameCollection", run: func(ctx context.Context, db *mongo.Database) error {
				return cloneWindowRenameColl(ctx, db.Client(), db.Name(), "a", "b")
			}},
			{name: "drop", run: func(ctx context.Context, db *mongo.Database) error {
				return db.Collection("a").Drop(ctx)
			}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				f := newCloneStartFixture(ctx, t, source, targetURI, ver, catalog.CollisionFailDatabases, i)
				// Empty, so that createIndexes builds the index in one step.
				require.NoError(t, createCloneStartCollection(ctx, source, f.db, "fr", "x"))

				// All copies wait here until the DDL is held.
				gate := newCopyGate()
				cloneSource := connectReplTestClient(ctx, t, sourceURI, gate.monitor())
				c := newCloneStartClone(cloneSource, f, f.db+".*")
				awaitDDL, releaseDDL := holdAtFailpoint(ctx, t, source, openDDLFailpoint,
					bson.D{{Key: "collectionNS", Value: f.db + ".a"}})

				gate.armed.Store(true)
				require.NoError(t, c.Start(ctx))
				awaitSignal(ctx, t, gate.capturing, "the clone did not capture a cluster time")
				done := make(chan error, 1)
				go func() { done <- tc.run(ctx, source.Database(f.db)) }()
				awaitDDL()
				close(gate.opened)

				// The copy waits for the DDL, or the clone finishes without it.
				select {
				case <-gate.waiting:
				case <-c.Done():
				case <-ctx.Done():
					require.FailNow(t, "the clone neither waited nor finished", ctx.Err().Error())
				}
				releaseDDL()
				require.NoError(t, awaitSignal(ctx, t, done, "the held DDL did not finish"))
				awaitSignal(ctx, t, c.Done(), "clone did not finish")
				status := c.Status()
				require.NoError(t, status.Err)

				f.start(ctx, status.StartTS, status.FinishTS, f.db+".*")
				f.marker(ctx, "caught_up")
				f.pause(ctx)

				assert.Equal(t, readCloneStartDatabase(ctx, t, source, f.db),
					readCloneStartDatabase(ctx, t, f.target, f.db))
			})
		}

		return nil
	}))
}

// TestCloneThenRepl_CollectionTakesViewName drops a view of the inventory
// before it is copied and renames a collection to its name. The view's task
// must leave the collection alone. Catch-up replays the drop by name, because a
// view has no UUID, and must not drop the copy that the collection's own task
// made under that name.
//
//nolint:paralleltest // One source/target container pair shared by serial subtests.
func TestCloneThenRepl_CollectionTakesViewName(t *testing.T) {
	require.NoError(t, util.CtxWithTimeout(t.Context(), 2*time.Minute, func(ctx context.Context) error {
		sourceURI := newReplTestReplicaSet(ctx, t)
		source := connectReplTestClient(ctx, t, sourceURI, nil)
		targetURI := newReplTestReplicaSet(ctx, t)
		ver, err := mdb.Version(ctx, source)
		require.NoError(t, err)

		for i, tc := range []struct {
			name    string
			listed  bool // the collection is in the clone inventory, not created later
			waiting bool // the clone found the view gone and waits for open writes
			serial  bool // the view's task runs once the collection's is done
		}{
			{name: "before the view is looked up"},
			{name: "while the clone waits for the drop", waiting: true},
			{name: "before the collection is copied", listed: true},
			{name: "before the collection is copied, one after the other", listed: true, serial: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				f := newCloneStartFixture(ctx, t, source, targetURI, ver, catalog.CollisionFailDatabases, i)
				require.NoError(t, source.Database(f.db).CreateView(ctx, "v", "base", mongo.Pipeline{}))
				if tc.listed {
					require.NoError(t, createCloneStartCollection(ctx, source, f.db, "fr", "x", "d_0", "d_1"))
				}
				monitor, renamed := takeViewName(ctx, t, f, tc.listed, tc.waiting)
				cloneSource := connectReplTestClient(ctx, t, sourceURI, monitor)
				opts := &clone.Options{}
				if tc.serial {
					opts.Parallelism = 1 // The largest goes first, and a view has no size.
				}
				c := newCloneStartCloneWithOptions(cloneSource, f, f.db+".*", opts)
				require.NoError(t, c.Start(ctx))
				awaitSignal(ctx, t, c.Done(), "clone did not finish")
				status := c.Status()
				require.NoError(t, status.Err)
				require.True(t, renamed(), "the clone finished before the rename")

				f.start(ctx, status.StartTS, status.FinishTS, f.db+".*")
				f.marker(ctx, "caught_up")
				f.pause(ctx)

				want := readCloneStartDatabase(ctx, t, source, f.db)["v"]
				require.Equal(t, []string{"d_0", "d_1"}, want.IDs)
				assert.Equal(t, want, readCloneStartDatabase(ctx, t, f.target, f.db)["v"])
			})
		}

		return nil
	}))
}

// takeViewName returns a monitor for the clone's source client that drops view v
// and renames collection a to v. It acts right before the clone looks a up when
// the clone lists it, otherwise right before it looks v up, and creates a then.
// With waiting the rename comes with the clone's next wait for open writes. The
// returned func reports whether the rename was sent.
func takeViewName(
	ctx context.Context, t *testing.T, f *collisionFixture, listed, waiting bool,
) (*event.CommandMonitor, func() bool) {
	t.Helper()

	var (
		lock             sync.Mutex // Collections are copied in parallel.
		dropped, renamed bool
	)
	lookedUp := "v"
	if listed {
		lookedUp = "a"
	}

	monitor := &event.CommandMonitor{Started: func(_ context.Context, e *event.CommandStartedEvent) {
		lock.Lock()
		defer lock.Unlock()

		var err error
		name, _ := e.Command.Lookup("filter", "name").StringValueOK()
		if !dropped && e.CommandName == "listCollections" && name == lookedUp {
			dropped = true
			if !listed {
				err = createCloneStartCollection(ctx, f.source, f.db, "fr", "x", "d_0", "d_1")
			}
			err = errors.Join(err, f.source.Database(f.db).Collection("v").Drop(ctx))
		}
		if dropped && !renamed && (!waiting || e.CommandName == "appendOplogNote") {
			renamed = true
			err = errors.Join(err, cloneWindowRenameColl(ctx, f.source, f.db, "a", "v"))
		}
		assert.NoError(t, err)
	}}

	return monitor, func() bool {
		lock.Lock()
		defer lock.Unlock()

		return renamed
	}
}

func newCloneStartFixture(
	ctx context.Context, t *testing.T, source *mongo.Client, targetURI string, ver mdb.ServerVersion,
	resolution catalog.CollisionResolution, n int,
) *collisionFixture {
	t.Helper()

	db := fmt.Sprintf("clone_start_%d", n)
	commands := &collisionCommands{}
	target := connectReplTestClient(ctx, t, targetURI, commands.monitor())
	require.NoError(t, source.Database(db+"_control").CreateCollection(ctx, "marker"))

	return &collisionFixture{
		t: t, source: source, target: target,
		cat: catalog.NewCatalog(source, target, ver, resolution, sel.Resolver{}), ver: ver,
		db: db, control: db + "_control", commands: commands,
	}
}

func newCloneStartClone(source *mongo.Client, f *collisionFixture, include string) *clone.Clone {
	return newCloneStartCloneWithOptions(source, f, include, &clone.Options{})
}

func newCloneStartCloneWithOptions(
	source *mongo.Client, f *collisionFixture, include string, opts *clone.Options,
) *clone.Clone {
	return clone.NewClone(source, f.target, f.cat,
		sel.Unmapped(sel.NewScope([]string{include, f.control + ".marker"}, nil)), opts, false)
}

// copyGate holds the copies of a clone where each captures its cluster time, with
// a ping, until opened is closed.
type copyGate struct {
	armed     atomic.Bool // the gate lets every ping through before
	opened    chan struct{}
	capturing chan struct{} // closed once a copy is held
	waiting   chan struct{} // closed once a copy that was let through waits for open writes
}

func newCopyGate() *copyGate {
	return &copyGate{
		opened:    make(chan struct{}),
		capturing: make(chan struct{}),
		waiting:   make(chan struct{}),
	}
}

// monitor returns the monitor for the clone's source client.
func (g *copyGate) monitor() *event.CommandMonitor {
	capturing := sync.OnceFunc(func() { close(g.capturing) })
	waiting := sync.OnceFunc(func() { close(g.waiting) })
	var captured atomic.Bool // false for the wait before the clone inventory

	return &event.CommandMonitor{Started: func(ctx context.Context, e *event.CommandStartedEvent) {
		if captured.Load() && waitsForOpenWrites(e) {
			waiting()
		}
		if !g.armed.Load() || e.CommandName != "ping" {
			return
		}
		capturing()
		select {
		case <-g.opened:
			captured.Store(true)
		case <-ctx.Done():
		}
	}}
}

// waitsForOpenWrites tells the note of [mdb.WaitForOpenWrites] from the one that
// advances the cluster time, which waits for nothing on a source with w: 1.
func waitsForOpenWrites(cmd *event.CommandStartedEvent) bool {
	w, _ := cmd.Command.Lookup("writeConcern", "w").StringValueOK()

	return cmd.CommandName == "appendOplogNote" && w == "majority"
}

// holdAtFailpoint arms failpoint name. await returns once a command is held at
// it, release lets the command go.
func holdAtFailpoint(
	ctx context.Context, t *testing.T, client *mongo.Client, name string, data bson.D,
) (func(), func()) {
	t.Helper()

	admin := client.Database("admin")
	armed, err := admin.RunCommand(ctx, bson.D{
		{Key: "configureFailPoint", Value: name}, {Key: "mode", Value: "alwaysOn"}, {Key: "data", Value: data},
	}).Raw()
	require.NoError(t, err)

	disarm := func(ctx context.Context) error {
		return admin.RunCommand(ctx, bson.D{
			{Key: "configureFailPoint", Value: name}, {Key: "mode", Value: "off"},
		}).Err()
	}
	t.Cleanup(func() { assert.NoError(t, disarm(context.WithoutCancel(ctx))) })

	await := func() {
		require.NoError(t, util.CtxWithTimeout(ctx, 20*time.Second, func(ctx context.Context) error {
			// The server counts the commands held since it started.
			return admin.RunCommand(ctx, bson.D{
				{Key: "waitForFailPoint", Value: name},
				{Key: "timesEntered", Value: armed.Lookup("count").AsInt64() + 1},
			}).Err()
		}), "no command reached %s", name)
	}

	return await, func() { require.NoError(t, disarm(ctx)) }
}

// createCloneStartCollection creates collection a of db with a collation, an
// index and documents.
func createCloneStartCollection(
	ctx context.Context, client *mongo.Client, db, locale, index string, ids ...string,
) error {
	err := client.Database(db).CreateCollection(ctx, "a",
		options.CreateCollection().SetCollation(&options.Collation{Locale: locale}))
	if err != nil {
		return errors.Wrap(err, "create a")
	}

	coll := client.Database(db).Collection("a")
	_, err = coll.Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{Key: index, Value: 1}}})
	if err != nil {
		return errors.Wrap(err, "index a")
	}

	if len(ids) == 0 {
		return nil
	}

	_, err = coll.InsertMany(ctx, cloneWindowDocs(ids))

	return errors.Wrap(err, "insert into a")
}

// cloneStartCollection is what a clone and its catch-up must keep of a collection.
type cloneStartCollection struct {
	Options string
	Indexes []string
	IDs     []string
}

// readCloneStartDatabase returns the collections of db by name.
func readCloneStartDatabase(
	ctx context.Context, t *testing.T, client *mongo.Client, db string,
) map[string]cloneStartCollection {
	t.Helper()

	specs, err := client.Database(db).ListCollectionSpecifications(ctx, bson.D{})
	require.NoError(t, err)
	ids := cloneWindowState(ctx, t, client, db)
	got := make(map[string]cloneStartCollection, len(specs))
	for _, spec := range specs {
		indexes, listErr := client.Database(db).Collection(spec.Name).Indexes().ListSpecifications(ctx)
		require.NoError(t, listErr)

		coll := cloneStartCollection{Options: spec.Options.String(), IDs: ids[spec.Name]}
		for _, index := range indexes {
			coll.Indexes = append(coll.Indexes, index.Name)
		}
		slices.Sort(coll.Indexes)
		got[spec.Name] = coll
	}

	return got
}
