//go:build integration

package repl //nolint:testpackage // Exercises the real dispatcher and catalog together.

import (
	"context"
	"fmt"
	"slices"
	"sync"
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
	"github.com/percona/percona-clustersync-mongodb/sel"
	"github.com/percona/percona-clustersync-mongodb/util"
)

type collisionCommand struct {
	db, name string
}

type collisionCommands struct {
	mu   sync.Mutex
	sent []collisionCommand
}

func (c *collisionCommands) monitor() *event.CommandMonitor {
	return &event.CommandMonitor{Started: func(_ context.Context, e *event.CommandStartedEvent) {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.sent = append(c.sent, collisionCommand{e.DatabaseName, e.CommandName})
	}}
}

func (c *collisionCommands) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sent = nil
}

func (c *collisionCommands) count(db, name string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, cmd := range c.sent {
		if cmd.name == name && (cmd.db == db || db == "") {
			n++
		}
	}

	return n
}

func (c *collisionCommands) names(db string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var names []string
	for _, cmd := range c.sent {
		if cmd.db == db {
			names = append(names, cmd.name)
		}
	}

	return names
}

type collisionFixture struct {
	t              *testing.T
	source, target *mongo.Client
	cat            *catalog.Catalog
	r              *Repl
	ver            mdb.ServerVersion
	db, control    string
	commands       *collisionCommands
	// snapshots, when set, receives every checkpoint the migration saves.
	snapshots *snapshotLog
}

// savedRun is one checkpoint as the tenure's checkpoint writer would persist
// it while change replication is running: PauseTime stays zero, so Recover
// takes the interrupted-execution path.
type savedRun struct {
	cat  *catalog.Checkpoint
	repl *Checkpoint
}

// snapshotLog records the checkpoints a migration saves, in save order.
type snapshotLog struct {
	mu    sync.Mutex
	saves []savedRun
}

func (l *snapshotLog) saver(t *testing.T, cat *catalog.Catalog, r *Repl) func(context.Context) error {
	t.Helper()

	return func(context.Context) error {
		cat.LockWrite()
		data, err := bson.Marshal(cat.Checkpoint())
		cat.UnlockWrite()
		if err != nil {
			return errors.Wrap(err, "marshal catalog checkpoint")
		}
		var catCP catalog.Checkpoint
		err = bson.Unmarshal(data, &catCP)
		if err != nil {
			return errors.Wrap(err, "unmarshal catalog checkpoint")
		}
		replCP := r.Checkpoint()
		replCP.PauseTime = time.Time{}
		data, err = bson.Marshal(replCP)
		if err != nil {
			return errors.Wrap(err, "marshal change replication checkpoint")
		}
		var saved Checkpoint
		err = bson.Unmarshal(data, &saved)
		if err != nil {
			return errors.Wrap(err, "unmarshal change replication checkpoint")
		}

		l.mu.Lock()
		defer l.mu.Unlock()
		l.saves = append(l.saves, savedRun{cat: &catCP, repl: &saved})

		return nil
	}
}

// last returns the newest save that satisfies keep.
func (l *snapshotLog) last(keep func(savedRun) bool) (savedRun, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, v := range slices.Backward(l.saves) {
		if keep(v) {
			return v, true
		}
	}

	return savedRun{}, false
}

func (f *collisionFixture) anchor(ctx context.Context) bson.Timestamp {
	f.t.Helper()
	ts, err := mdb.AdvanceClusterTime(ctx, f.source)
	require.NoError(f.t, err)

	return ts
}

func (f *collisionFixture) insert(ctx context.Context, client *mongo.Client, db, coll, id string) {
	f.t.Helper()
	_, err := client.Database(db).Collection(coll).InsertOne(ctx, bson.D{{Key: "_id", Value: id}})
	require.NoError(f.t, err)
}

func (f *collisionFixture) has(ctx context.Context, client *mongo.Client, db, coll, id string, want bool) {
	f.t.Helper()
	n, err := client.Database(db).Collection(coll).CountDocuments(ctx, bson.D{{Key: "_id", Value: id}})
	require.NoError(f.t, err)
	if want {
		require.Equal(f.t, int64(1), n)
	} else {
		require.Zero(f.t, n)
	}
}

// record prepares f.control and f.db the way the clone's start does, before
// it copied anything: the marker's copy goes, its catalog entry stays and its
// replicated writes recreate it.
func (f *collisionFixture) record(ctx context.Context) {
	f.t.Helper()
	require.NoError(f.t, f.target.Database(f.control).Drop(ctx))
	require.NoError(f.t, f.cat.PrepareDatabases(ctx, []string{f.control, f.db}))
}

// copyMarker creates the marker collection on the source and copies it the
// way the clone does: on the target, with its source UUID in the catalog.
func (f *collisionFixture) copyMarker(ctx context.Context) {
	f.t.Helper()
	require.NoError(f.t, f.source.Database(f.control).CreateCollection(ctx, "marker"))
	require.NoError(f.t, f.cat.CreateCollection(ctx, f.control, "marker", &catalog.CreateCollectionOptions{}))
	spec, err := mdb.GetCollectionSpec(ctx, f.source, f.control, "marker")
	require.NoError(f.t, err)
	f.cat.SetCollectionUUID(ctx, f.control, "marker", spec.UUID)
}

func (f *collisionFixture) copyOrders(ctx context.Context) {
	f.t.Helper()
	require.NoError(f.t, f.cat.CreateCollection(ctx, f.db, "orders", &catalog.CreateCollectionOptions{}))
	spec, err := mdb.GetCollectionSpec(ctx, f.source, f.db, "orders")
	require.NoError(f.t, err)
	f.cat.SetCollectionUUID(ctx, f.db, "orders", spec.UUID)
}

func (f *collisionFixture) start(ctx context.Context, start, finish bson.Timestamp, include ...string) {
	f.t.Helper()
	if len(include) != 0 {
		include = append(include, f.control+".marker")
	}
	f.r = NewRepl(f.source, f.target, f.cat, sel.Unmapped(runScope(f.cat.CollisionResolution(), include)), &Options{},
		f.ver, false, false)
	runCtx, cancel := context.WithCancel(ctx)
	r := f.r
	f.t.Cleanup(func() {
		cancel()
		awaitSignal(ctx, f.t, r.Done(), "change replication cleanup did not finish")
	})
	f.commands.reset()
	f.installSaver()
	require.NoError(f.t, f.r.Start(runCtx, start, finish))
}

// A target stream observes an applied marker, not an elapsed interval. The
// marker's database is selected and its source event follows the event at issue.
func (f *collisionFixture) marker(parent context.Context, id string) {
	f.t.Helper()
	require.NoError(f.t, util.CtxWithTimeout(parent, 15*time.Second, func(ctx context.Context) error {
		stream, err := f.target.Database(f.control).Collection("marker").Watch(ctx,
			mongo.Pipeline{{{Key: "$match", Value: bson.D{{Key: "fullDocument._id", Value: id}}}}})
		require.NoError(f.t, err)
		defer func() { require.NoError(f.t, stream.Close(parent)) }()
		f.insert(ctx, f.source, f.control, "marker", id)
		require.True(f.t, stream.Next(ctx), "marker not replicated: stream=%v repl=%v", stream.Err(), f.r.Status().Err)
		f.has(ctx, f.target, f.control, "marker", id, true)

		return nil
	}))
}

func (f *collisionFixture) pause(ctx context.Context) {
	f.t.Helper()
	require.NoError(f.t, f.r.Pause(ctx))
	awaitSignal(ctx, f.t, f.r.Done(), "change replication did not pause")
	require.NoError(f.t, f.r.Status().Err)
}

func (f *collisionFixture) resume(ctx context.Context) {
	f.t.Helper()
	runCtx, cancel := context.WithCancel(ctx)
	r := f.r
	f.t.Cleanup(func() {
		cancel()
		awaitSignal(ctx, f.t, r.Done(), "resumed change replication did not stop")
	})
	require.NoError(f.t, r.Resume(runCtx, bson.Timestamp{}))
}

func (f *collisionFixture) failed(parent context.Context) {
	f.t.Helper()
	f.stopped(parent, "namespace collision")
}

// stopped waits for the migration to fail with an error naming f.db and
// reason, before it claimed f.db.
func (f *collisionFixture) stopped(parent context.Context, reason string) {
	f.t.Helper()
	require.NoError(f.t, util.CtxWithTimeout(parent, 15*time.Second, func(ctx context.Context) error {
		awaitSignal(ctx, f.t, f.r.Done(), "change replication did not fail")

		return nil
	}))
	require.ErrorContains(f.t, f.r.Status().Err, reason)
	require.ErrorContains(f.t, f.r.Status().Err, f.db)
	require.NotContains(f.t, f.cat.ClaimedDatabases(), f.db)
}

func (f *collisionFixture) checkpoint() *catalog.Checkpoint {
	f.t.Helper()
	f.cat.LockWrite()
	defer f.cat.UnlockWrite()
	data, err := bson.Marshal(f.cat.Checkpoint())
	require.NoError(f.t, err)
	var cp catalog.Checkpoint
	require.NoError(f.t, bson.Unmarshal(data, &cp))

	return &cp
}

func (f *collisionFixture) recorded(want bool) {
	f.t.Helper()
	cp := f.checkpoint()
	if want {
		require.Equal(f.t, f.db, cp.TargetDatabases[f.db])
		require.Contains(f.t, f.cat.ClaimedDatabases(), f.db)
	} else {
		require.NotContains(f.t, cp.TargetDatabases, f.db)
		require.NotContains(f.t, f.cat.ClaimedDatabases(), f.db)
	}
}

func (f *collisionFixture) rename(ctx context.Context, fromDB, from, toDB, to string) {
	f.t.Helper()
	require.NoError(f.t, f.source.Database("admin").RunCommand(ctx, bson.D{
		{Key: "renameCollection", Value: fromDB + "." + from},
		{Key: "to", Value: toDB + "." + to},
	}).Err())
}

func (f *collisionFixture) drop(ctx context.Context) {
	f.t.Helper()
	require.NoError(f.t, f.source.Database(f.db).Drop(ctx))
}

func (f *collisionFixture) dropTimes(parent context.Context, start bson.Timestamp) (bson.Timestamp, bson.Timestamp) {
	f.t.Helper()
	var lastDrop, dropDB bson.Timestamp
	require.NoError(f.t, util.CtxWithTimeout(parent, 15*time.Second, func(ctx context.Context) error {
		stream, err := f.source.Watch(ctx, mongo.Pipeline{{{Key: "$match", Value: bson.D{
			{Key: "ns.db", Value: f.db},
		}}}}, options.ChangeStream().SetStartAtOperationTime(&start).SetShowExpandedEvents(true))
		require.NoError(f.t, err)
		defer func() { require.NoError(f.t, stream.Close(parent)) }()
		for stream.Next(ctx) {
			var change ChangeEvent
			require.NoError(f.t, parseChangeEvent(stream.Current, &change))
			if change.OperationType == Drop {
				lastDrop = change.ClusterTime
			}
			if change.OperationType == DropDatabase {
				dropDB = change.ClusterTime

				return nil
			}
		}
		require.FailNow(f.t, "source database drop event missing", "%v", stream.Err())

		return nil
	}))

	return lastDrop, dropDB
}

func (f *collisionFixture) restore(
	ctx context.Context, catCP *catalog.Checkpoint, replCP *Checkpoint, include ...string,
) {
	f.t.Helper()
	cat := catalog.NewCatalog(f.source, f.target, f.ver, f.cat.CollisionResolution(), sel.Resolver{})
	require.NoError(f.t, cat.Recover(catCP))
	include = append(include, f.control+".marker")
	r := NewRepl(f.source, f.target, cat, sel.Unmapped(runScope(cat.CollisionResolution(), include)), &Options{},
		f.ver, false, false)
	require.NoError(f.t, r.Recover(ctx, replCP))
	f.cat, f.r = cat, r
	runCtx, cancel := context.WithCancel(ctx)
	f.t.Cleanup(func() {
		cancel()
		awaitSignal(ctx, f.t, r.Done(), "restored change replication did not stop")
	})
	f.commands.reset()
	f.installSaver()
	require.NoError(f.t, r.Resume(runCtx, bson.Timestamp{}))
}

func (f *collisionFixture) equalOrders(ctx context.Context) {
	f.t.Helper()
	var source, target []bson.M
	opts := options.Find().SetSort(bson.D{{Key: "_id", Value: 1}})
	sc, err := f.source.Database(f.db).Collection("orders").Find(ctx, bson.D{}, opts)
	require.NoError(f.t, err)
	require.NoError(f.t, sc.All(ctx, &source))
	tc, err := f.target.Database(f.db).Collection("orders").Find(ctx, bson.D{}, opts)
	require.NoError(f.t, err)
	require.NoError(f.t, tc.All(ctx, &target))
	require.Equal(f.t, source, target)
}

func (f *collisionFixture) installSaver() {
	f.t.Helper()
	if f.snapshots != nil {
		f.r.SetCheckpointSaver(f.snapshots.saver(f.t, f.cat, f.r))
	}
}

//nolint:paralleltest // One source/target container pair shared by serial subtests.
func TestRepl_CollisionIntegration(t *testing.T) {
	runReplIntegrationTest(t, func(ctx context.Context) {
		source := connectReplTestClient(ctx, t, newReplTestReplicaSet(ctx, t), nil)
		targetURI := newReplTestReplicaSet(ctx, t)
		ver, err := mdb.Version(ctx, source)
		require.NoError(t, err)
		sequence := 0
		newCase := func(t *testing.T, resolution catalog.CollisionResolution) *collisionFixture {
			t.Helper()
			sequence++
			db := fmt.Sprintf("collision_%d", sequence)
			commands := &collisionCommands{}
			target := connectReplTestClient(ctx, t, targetURI, commands.monitor())
			cat := catalog.NewCatalog(source, target, ver, resolution, sel.Resolver{})
			f := &collisionFixture{
				t: t, source: source, target: target, cat: cat, ver: ver,
				db: db, control: db + "_control", commands: commands,
			}
			require.NoError(t, cat.PrepareDatabases(ctx, []string{f.control}))
			f.copyMarker(ctx)

			return f
		}

		testCollisionCreates(ctx, t, newCase)
		testCollisionDML(ctx, t, newCase)
		testCollisionHiddenDrops(ctx, t, newCase)
		testCollisionCloneWindow(ctx, t, newCase)
		testCollisionRecovery(ctx, t, newCase)
		testCollisionRecordSaves(ctx, t, newCase)
		testCollisionScopeRenames(ctx, t, newCase)
		testCollisionFailColls(ctx, t, newCase)
	})
}

type collisionFactory func(*testing.T, catalog.CollisionResolution) *collisionFixture

func testCollisionCreates(ctx context.Context, t *testing.T, newCase collisionFactory) {
	t.Helper()
	for _, resolution := range []catalog.CollisionResolution{
		catalog.CollisionFailDatabases, catalog.CollisionDropDatabases,
	} {
		for _, sibling := range []bool{false, true} {
			t.Run(fmt.Sprintf("create_%s_sibling_%t", resolution, sibling), func(t *testing.T) {
				f := newCase(t, resolution)
				f.insert(ctx, f.target, f.db, "orders", "foreign")
				if sibling {
					f.insert(ctx, f.target, f.db, "sibling", "foreign")
				}
				start := f.anchor(ctx)
				require.NoError(t, f.source.Database(f.db).CreateCollection(ctx, "orders"))
				f.insert(ctx, f.source, f.db, "orders", "source")
				f.start(ctx, start, bson.Timestamp{}, f.db+".*")
				if resolution == catalog.CollisionFailDatabases {
					f.failed(ctx)
					f.has(ctx, f.target, f.db, "orders", "foreign", true)
					if sibling {
						f.has(ctx, f.target, f.db, "sibling", "foreign", true)
					}
					require.Zero(t, f.commands.count(f.db, "drop"))
					require.Zero(t, f.commands.count(f.db, "dropDatabase"))
					require.Zero(t, f.commands.count(f.db, "create"))
				} else {
					f.marker(ctx, "created")
					f.pause(ctx)
					f.has(ctx, f.target, f.db, "orders", "source", true)
					f.has(ctx, f.target, f.db, "orders", "foreign", false)
					f.has(ctx, f.target, f.db, "sibling", "foreign", false)
					require.Equal(t, 1, f.commands.count(f.db, "dropDatabase"))
				}
			})
		}
	}
}

func testCollisionDML(ctx context.Context, t *testing.T, newCase collisionFactory) {
	t.Helper()

	for _, shape := range []string{"rename_into_filter", "written_then_dropped"} {
		t.Run(shape, func(t *testing.T) {
			f := newCase(t, catalog.CollisionFailDatabases)
			coll := "orders"
			if shape == "rename_into_filter" {
				coll = "audit"
			}
			require.NoError(t, f.source.Database(f.db).CreateCollection(ctx, coll))
			f.insert(ctx, f.target, f.db, "orders", "same_id")
			start := f.anchor(ctx)
			if shape == "rename_into_filter" {
				f.rename(ctx, f.db, "audit", f.db, "orders")
			}
			_, err := f.source.Database(f.db).Collection("orders").InsertOne(ctx,
				bson.D{{Key: "_id", Value: "same_id"}, {Key: "source", Value: true}})
			require.NoError(t, err)
			if shape == "written_then_dropped" {
				require.NoError(t, f.source.Database(f.db).Collection("orders").Drop(ctx))
			}
			f.start(ctx, start, bson.Timestamp{}, f.db+".orders")
			if shape == "rename_into_filter" {
				// The rename into scope stops the migration before the write.
				f.stopped(ctx, "into its scope")
			} else {
				f.failed(ctx)
			}
			var doc bson.M
			require.NoError(t, f.target.Database(f.db).Collection("orders").FindOne(ctx, bson.D{}).Decode(&doc))
			require.Equal(t, bson.M{"_id": "same_id"}, doc)
			require.Zero(t, f.commands.count(f.db, "drop"))
			require.Zero(t, f.commands.count(f.db, "dropDatabase"))
		})
	}

	t.Run("hidden_only_index_does_not_acquire", func(t *testing.T) {
		f := newCase(t, catalog.CollisionFailDatabases)
		f.insert(ctx, f.source, f.db, "orders", "source")
		_, err := f.source.Database(f.db).Collection("orders").Indexes().CreateOne(ctx,
			mongo.IndexModel{Keys: bson.D{{Key: "x", Value: 1}}, Options: options.Index().SetName("x_1")})
		require.NoError(t, err)
		f.insert(ctx, f.target, f.db, "orders", "foreign")
		start := f.anchor(ctx)
		require.NoError(t, f.source.Database(f.db).RunCommand(ctx, bson.D{
			{Key: "collMod", Value: "orders"},
			{Key: "index", Value: bson.D{{Key: "name", Value: "x_1"}, {Key: "hidden", Value: true}}},
		}).Err())
		f.start(ctx, start, bson.Timestamp{}, f.db+".orders")
		f.marker(ctx, "index")
		f.pause(ctx)
		f.recorded(false)
		require.Empty(t, f.commands.names(f.db))
		require.Zero(t, f.commands.count("", "listDatabases"))
		require.Zero(t, f.commands.count(f.db, "drop"))
		require.Zero(t, f.commands.count(f.db, "dropDatabase"))
		require.Zero(t, f.commands.count(f.db, "collMod"))
	})
}

func testCollisionHiddenDrops(ctx context.Context, t *testing.T, newCase collisionFactory) {
	t.Helper()

	for _, resolution := range []catalog.CollisionResolution{
		catalog.CollisionFailDatabases, catalog.CollisionDropDatabases, catalog.CollisionDropCollections,
	} {
		for _, renamed := range []bool{false, true} {
			t.Run(fmt.Sprintf("hidden_drop_after_clone_%s_renamed_%t", resolution, renamed), func(t *testing.T) {
				f := newCase(t, resolution)
				f.record(ctx)
				f.insert(ctx, f.source, f.db, "orders", "old")
				f.copyOrders(ctx)
				f.insert(ctx, f.target, f.db, "orders", "old")
				f.insert(ctx, f.target, f.db, "sentinel", "foreign")
				// A hidden index gives finalization an observable write after
				// a rename out of scope retains a catalog collection.
				if renamed && resolution == catalog.CollisionDropCollections {
					_, err := f.source.Database(f.db).Collection("orders").Indexes().CreateOne(ctx,
						mongo.IndexModel{
							Keys:    bson.D{{Key: "x", Value: 1}},
							Options: options.Index().SetName("x_1").SetHidden(true),
						})
					require.NoError(t, err)
					indexes, err := mdb.ListIndexes(ctx, f.source, f.db, "orders")
					require.NoError(t, err)
					require.NoError(t, f.cat.CreateIndexes(ctx, f.db, "orders", indexes))
				}
				start := f.anchor(ctx)
				if renamed {
					f.rename(ctx, f.db, "orders", f.db, "archive")
				}
				f.drop(ctx)
				f.start(ctx, start, bson.Timestamp{}, f.db+".orders")
				f.marker(ctx, "dropped")
				f.pause(ctx)
				kept := resolution == catalog.CollisionDropCollections && renamed
				f.recorded(kept)
				if resolution == catalog.CollisionDropCollections {
					require.Zero(t, f.commands.count(f.db, "dropDatabase"))
					require.Zero(t, f.commands.count("", "listDatabases"))
					if renamed {
						// The rename's saved target state is its only listing.
						require.Equal(t, []string{"listCollections"}, f.commands.names(f.db))
					} else {
						require.Equal(t, []string{"drop"}, f.commands.names(f.db))
					}
					f.has(ctx, f.target, f.db, "sentinel", "foreign", true)
					if renamed {
						f.has(ctx, f.target, f.db, "archive", "old", true)
						f.commands.reset()
						report, err := f.cat.Finalize(ctx)
						require.NoError(t, err)
						require.Empty(t, report)
						require.Equal(t, 1, f.commands.count(f.db, "collMod"))
						indexes, err := f.target.Database(f.db).Collection("archive").Indexes().List(ctx)
						require.NoError(t, err)
						var specs []bson.M
						require.NoError(t, indexes.All(ctx, &specs))
						require.Len(t, specs, 2)
						require.Equal(t, true, specs[1]["hidden"])
					}
				} else {
					require.Equal(t, 1, f.commands.count(f.db, "dropDatabase"))
					names, err := f.target.Database(f.db).ListCollectionNames(ctx, bson.D{})
					require.NoError(t, err)
					require.Empty(t, names)
					f.resume(ctx)
					f.insert(ctx, f.source, f.db, "orders", "new")
					f.marker(ctx, "reused")
					f.pause(ctx)
					f.recorded(true)
					f.has(ctx, f.target, f.db, "orders", "new", true)
					f.has(ctx, f.target, f.db, "orders", "old", false)
				}
			})
		}
	}
}

func testCollisionCloneWindow(ctx context.Context, t *testing.T, newCase collisionFactory) {
	t.Helper()

	for _, resolution := range []catalog.CollisionResolution{
		catalog.CollisionFailDatabases, catalog.CollisionDropCollections,
	} {
		for _, boundary := range []string{"below", "equal"} {
			t.Run(fmt.Sprintf("hidden_clone_window_%s_%s", resolution, boundary), func(t *testing.T) {
				testHiddenCloneWindow(ctx, t, newCase, resolution, boundary)
			})
		}
	}

	for _, resolution := range []catalog.CollisionResolution{
		catalog.CollisionFailDatabases, catalog.CollisionDropCollections,
	} {
		for _, window := range []bool{true, false} {
			t.Run(fmt.Sprintf("selected_drop_%s_in_window_%t", resolution, window), func(t *testing.T) {
				testSelectedDropCloneWindow(ctx, t, newCase, resolution, window)
			})
		}
	}

	for _, resolution := range []catalog.CollisionResolution{
		catalog.CollisionFailDatabases, catalog.CollisionDropCollections,
	} {
		t.Run("selected_unclaimed_drop_"+string(resolution), func(t *testing.T) {
			f := newCase(t, resolution)
			// A bare database include selects the database event but hides
			// its collection events in the existing filter.
			scope := sel.NewScope([]string{f.db, f.control + ".marker"}, nil)
			require.True(t, scope.DatabaseSelected(f.db))
			require.False(t, scope.Selected(f.db, "excluded"))
			f.insert(ctx, f.source, f.db, "excluded", "source")
			f.insert(ctx, f.target, f.db, "sentinel", "foreign")
			start := f.anchor(ctx)
			f.drop(ctx)
			f.start(ctx, start, bson.Timestamp{}, f.db)
			f.marker(ctx, "unrecorded")
			f.pause(ctx)
			f.recorded(false)
			require.Zero(t, f.commands.count(f.db, "dropDatabase"))
			if resolution == catalog.CollisionFailDatabases {
				f.has(ctx, f.target, f.db, "sentinel", "foreign", true)
				require.Zero(t, f.commands.count(f.db, "drop"))
			} else {
				f.has(ctx, f.target, f.db, "sentinel", "foreign", false)
				require.Equal(t, 1, f.commands.count(f.db, "drop"))
			}
		})
	}

	t.Run("dropColls_clone_window_empty_recreation_keeps_claim", func(t *testing.T) {
		f := newCase(t, catalog.CollisionDropCollections)
		f.record(ctx)
		f.insert(ctx, f.source, f.db, "excluded", "old")
		start := f.anchor(ctx)
		f.drop(ctx)
		require.NoError(t, f.source.Database(f.db).CreateCollection(ctx, "orders"))
		f.copyOrders(ctx)
		finish := f.anchor(ctx)
		f.start(ctx, start, finish, f.db+".orders")
		f.marker(ctx, "empty")
		f.pause(ctx)
		f.recorded(true)
		names, err := f.target.Database(f.db).ListCollectionNames(ctx, bson.D{})
		require.NoError(t, err)
		require.Equal(t, []string{"orders"}, names)
		require.Zero(t, f.commands.count(f.db, "dropDatabase"))
	})
}

func testHiddenCloneWindow(
	ctx context.Context, t *testing.T, newCase collisionFactory, resolution catalog.CollisionResolution, boundary string,
) {
	t.Helper()

	f := newCase(t, resolution)
	f.record(ctx)
	// The dropped generation has only an excluded collection.
	f.insert(ctx, f.source, f.db, "excluded", "old")
	start := f.anchor(ctx)
	f.drop(ctx)
	_, dropTS := f.dropTimes(ctx, start)
	f.insert(ctx, f.source, f.db, "staging", "copied_only")
	f.rename(ctx, f.db, "staging", f.db, "orders")
	f.copyOrders(ctx)
	f.insert(ctx, f.target, f.db, "orders", "copied_only")
	finish := dropTS
	if boundary == "below" {
		finish = f.anchor(ctx)
	}
	f.start(ctx, start, finish, f.db+".orders")
	if resolution.Fails() {
		// A rename into scope stops the migration, inside the clone
		// window too: nothing proves the clone copied the
		// renamed collection, here it happens to have.
		require.NoError(t, util.CtxWithTimeout(ctx, 15*time.Second, func(ctx context.Context) error {
			awaitSignal(ctx, t, f.r.Done(), "change replication did not fail")

			return nil
		}))
		var intoScope RenameIntoScopeError
		require.ErrorAs(t, f.r.Status().Err, &intoScope)
		assert.Equal(t, catalog.Namespace{Database: f.db, Collection: "staging"}, intoScope.From)
		assert.Equal(t, catalog.Namespace{Database: f.db, Collection: "orders"}, intoScope.To)
	} else {
		f.marker(ctx, "window")
		f.pause(ctx)
	}
	require.Empty(t, f.commands.names(f.db))
	require.Zero(t, f.commands.count("", "listDatabases"))
	f.has(ctx, f.target, f.db, "orders", "copied_only", true)
	f.recorded(true)
	require.Zero(t, f.commands.count(f.db, "dropDatabase"))
	require.Zero(t, f.commands.count(f.db, "drop"))
	require.Zero(t, f.commands.count(f.db, "create"))
}

func testSelectedDropCloneWindow(
	ctx context.Context, t *testing.T, newCase collisionFactory, resolution catalog.CollisionResolution, window bool,
) {
	t.Helper()

	f := newCase(t, resolution)
	f.record(ctx)
	f.insert(ctx, f.source, f.db, "orders", "old")
	f.copyOrders(ctx)
	f.insert(ctx, f.target, f.db, "orders", "old")
	f.insert(ctx, f.target, f.db, "sentinel", "foreign")
	start := f.anchor(ctx)
	f.drop(ctx)
	finish := bson.Timestamp{}
	if window {
		finish = f.anchor(ctx)
	}
	f.start(ctx, start, finish, f.db+".*")
	f.marker(ctx, "selected")
	f.pause(ctx)
	f.recorded(window)
	f.has(ctx, f.target, f.db, "orders", "old", false)
	f.has(ctx, f.target, f.db, "sentinel", "foreign", false)
	if window || resolution == catalog.CollisionDropCollections {
		require.Equal(t, 2, f.commands.count(f.db, "drop"))
		require.Zero(t, f.commands.count(f.db, "dropDatabase"))
	} else {
		require.Equal(t, 1, f.commands.count(f.db, "dropDatabase"))
	}
}

func testCollisionRecovery(ctx context.Context, t *testing.T, newCase collisionFactory) {
	t.Helper()

	t.Run("restore_claim_before_drop_after_name_reuse", func(t *testing.T) {
		f := newCase(t, catalog.CollisionFailDatabases)
		f.record(ctx)
		f.insert(ctx, f.source, f.db, "orders", "old")
		f.copyOrders(ctx)
		f.insert(ctx, f.target, f.db, "orders", "old")
		f.start(ctx, f.anchor(ctx), bson.Timestamp{}, f.db+".*")
		f.marker(ctx, "baseline")
		f.pause(ctx)
		catCP, replCP := f.checkpoint(), f.r.Checkpoint()
		f.resume(ctx)
		f.drop(ctx)
		f.insert(ctx, f.source, f.db, "orders", "new")
		f.marker(ctx, "reused")
		f.pause(ctx)
		f.restore(ctx, catCP, replCP, f.db+".*")
		f.marker(ctx, "restored")
		f.pause(ctx)
		f.equalOrders(ctx)
		f.has(ctx, f.target, f.db, "orders", "new", true)
		f.has(ctx, f.target, f.db, "orders", "old", false)
		require.Equal(t, 1, f.commands.count(f.db, "dropDatabase"))
	})

	for _, foreign := range []bool{false, true} {
		t.Run(fmt.Sprintf("restore_no_record_at_last_collection_drop_foreign_%t", foreign), func(t *testing.T) {
			f := newCase(t, catalog.CollisionFailDatabases)
			f.insert(ctx, f.source, f.db, "orders", "old")
			start := f.anchor(ctx)
			f.drop(ctx)
			lastDrop, dropDB := f.dropTimes(ctx, start)
			require.False(t, lastDrop.IsZero())
			require.True(t, lastDrop.Before(dropDB))
			f.insert(ctx, f.source, f.db, "orders", "new")
			if foreign {
				f.insert(ctx, f.target, f.db, "orders", "foreign")
			}
			f.restore(ctx, f.checkpoint(), collisionResumeCheckpoint(lastDrop), f.db+".*")
			if foreign {
				f.failed(ctx)
				f.has(ctx, f.target, f.db, "orders", "foreign", true)
				require.Zero(t, f.commands.count(f.db, "drop"))
				require.Zero(t, f.commands.count(f.db, "dropDatabase"))
				require.False(t, f.r.Status().ResumePoint.After(lastDrop))
			} else {
				f.marker(ctx, "recreated")
				f.pause(ctx)
				f.equalOrders(ctx)
				f.has(ctx, f.target, f.db, "orders", "new", true)
				f.recorded(true)
			}
		})
	}

	t.Run("selected_drop_recreate_replaces_generation", func(t *testing.T) {
		f := newCase(t, catalog.CollisionFailDatabases)
		f.record(ctx)
		f.insert(ctx, f.source, f.db, "orders", "old")
		f.copyOrders(ctx)
		f.insert(ctx, f.target, f.db, "orders", "old")
		f.insert(ctx, f.target, f.db, "sentinel", "foreign")
		start := f.anchor(ctx)
		f.drop(ctx)
		f.insert(ctx, f.source, f.db, "orders", "new")
		f.start(ctx, start, bson.Timestamp{}, f.db+".*")
		f.marker(ctx, "generation")
		f.pause(ctx)
		f.equalOrders(ctx)
		f.has(ctx, f.target, f.db, "sentinel", "foreign", false)
		f.recorded(true)
		require.Equal(t, 1, f.commands.count(f.db, "dropDatabase"))
	})

	for _, resolution := range []catalog.CollisionResolution{
		catalog.CollisionFailDatabases, catalog.CollisionDropDatabases,
	} {
		t.Run("restore_missing_claim_"+string(resolution), func(t *testing.T) {
			f := newCase(t, resolution)
			require.NoError(t, f.source.Database(f.db).CreateCollection(ctx, "orders"))
			f.insert(ctx, f.target, f.db, "orders", "foreign")
			f.insert(ctx, f.target, f.db, "sibling", "foreign")
			start := f.anchor(ctx)
			f.insert(ctx, f.source, f.db, "orders", "source")
			f.restore(ctx, f.checkpoint(), collisionResumeCheckpoint(start), f.db+".*")
			if resolution == catalog.CollisionFailDatabases {
				f.failed(ctx)
				f.has(ctx, f.target, f.db, "orders", "foreign", true)
				require.Zero(t, f.commands.count(f.db, "dropDatabase"))
			} else {
				f.marker(ctx, "rebuilt")
				f.pause(ctx)
				f.equalOrders(ctx)
				f.has(ctx, f.target, f.db, "sibling", "foreign", false)
				require.Equal(t, 1, f.commands.count(f.db, "dropDatabase"))
			}
		})
	}

	t.Run("cross_database_rename_fails_at_temporary_create", func(t *testing.T) {
		f := newCase(t, catalog.CollisionFailDatabases)
		fromDB := f.db + "_from"
		f.insert(ctx, f.source, fromDB, "orders", "source")
		f.insert(ctx, f.target, f.db, "orders", "foreign")
		start := f.anchor(ctx)
		f.rename(ctx, fromDB, "orders", f.db, "orders")
		f.start(ctx, start, bson.Timestamp{})
		// This scenario uses no namespace filter.
		f.failed(ctx)
		// The temporary collection's create checks its database before it
		// sends anything.
		require.ErrorContains(t, f.r.Status().Err, "create: namespace collision")
		require.Zero(t, f.commands.count(f.db, "create"))
		f.has(ctx, f.target, f.db, "orders", "foreign", true)
		require.Zero(t, f.commands.count(f.db, "drop"))
		require.Zero(t, f.commands.count(f.db, "dropDatabase"))
	})
}

// testCollisionRecordSaves covers the checkpoint saved before the first write
// into a new target database, through restores from that checkpoint.
func testCollisionRecordSaves(ctx context.Context, t *testing.T, newCase collisionFactory) {
	t.Helper()

	// A crash, restart or PCSM failover after the first write into a new database
	// restores the checkpoint saved before that write: the migration knows
	// the database as its own (compare restore_missing_claim).
	for _, resolution := range []catalog.CollisionResolution{
		catalog.CollisionFailDatabases, catalog.CollisionDropDatabases,
	} {
		t.Run("restore_from_claim_save_"+string(resolution), func(t *testing.T) {
			f := newCase(t, resolution)
			cat := f.cat
			var (
				mu        sync.Mutex
				saved     []byte
				resumeAt  bson.Timestamp
				saves     int
				existedAt bool
			)
			// The saver runs on the dispatcher goroutine: no require here.
			cat.SetClaimSaver(func(ctx context.Context) error {
				exists, err := mdb.DatabaseExists(ctx, f.target, f.db)
				if err != nil {
					return errors.Wrap(err, "check target database")
				}
				cat.LockWrite()
				data, err := bson.Marshal(cat.Checkpoint())
				cat.UnlockWrite()
				if err != nil {
					return errors.Wrap(err, "marshal catalog checkpoint")
				}
				mu.Lock()
				defer mu.Unlock()
				saves++
				saved, resumeAt, existedAt = data, f.r.Checkpoint().ResumePoint, exists

				return nil
			})

			start := f.anchor(ctx)
			require.NoError(t, f.source.Database(f.db).CreateCollection(ctx, "orders"))
			f.insert(ctx, f.source, f.db, "orders", "first")
			f.start(ctx, start, bson.Timestamp{}, f.db+".*")
			f.marker(ctx, "used")
			f.pause(ctx)

			mu.Lock()
			require.Equal(t, 1, saves)
			require.False(t, existedAt, "the save must precede the first write")
			var catCP catalog.Checkpoint
			require.NoError(t, bson.Unmarshal(saved, &catCP))
			resume := resumeAt
			mu.Unlock()
			require.Equal(t, f.db, catCP.TargetDatabases[f.db])

			f.insert(ctx, f.source, f.db, "orders", "second")
			f.restore(ctx, &catCP, collisionResumeCheckpoint(resume), f.db+".*")
			f.marker(ctx, "restored")
			f.pause(ctx)
			f.equalOrders(ctx)
			f.recorded(true)
			require.Zero(t, f.commands.count(f.db, "dropDatabase"))
		})
	}

	// A claimed database dropped and recreated: a restore from the checkpoint
	// saved before the first write into the recreated database may resume at or
	// before the drop. A replayed drop disowns the recreated database and the
	// events after it rebuild it, so the migration neither fails nor diverges.
	for _, resolution := range []catalog.CollisionResolution{
		catalog.CollisionFailDatabases, catalog.CollisionDropDatabases,
	} {
		t.Run("restore_after_drop_recreate_"+string(resolution), func(t *testing.T) {
			f := newCase(t, resolution)
			require.NoError(t, f.source.Database(f.db).CreateCollection(ctx, "orders"))
			f.insert(ctx, f.source, f.db, "orders", "old")
			f.record(ctx)
			f.copyOrders(ctx)
			f.insert(ctx, f.target, f.db, "orders", "old")

			cat := f.cat
			var (
				mu       sync.Mutex
				saved    []byte
				resumeAt bson.Timestamp
				saves    int
			)
			// The saver runs on the dispatcher goroutine: no require here.
			cat.SetClaimSaver(func(context.Context) error {
				cat.LockWrite()
				data, err := bson.Marshal(cat.Checkpoint())
				cat.UnlockWrite()
				if err != nil {
					return errors.Wrap(err, "marshal catalog checkpoint")
				}
				mu.Lock()
				defer mu.Unlock()
				saves++
				saved, resumeAt = data, f.r.Checkpoint().ResumePoint

				return nil
			})

			start := f.anchor(ctx)
			f.drop(ctx)
			require.NoError(t, f.source.Database(f.db).CreateCollection(ctx, "orders"))
			f.insert(ctx, f.source, f.db, "orders", "new")
			f.start(ctx, start, bson.Timestamp{}, f.db+".*")
			f.marker(ctx, "recreated")
			f.pause(ctx)
			f.equalOrders(ctx)

			mu.Lock()
			require.Equal(t, 1, saves)
			var catCP catalog.Checkpoint
			require.NoError(t, bson.Unmarshal(saved, &catCP))
			resume := resumeAt
			mu.Unlock()
			require.Equal(t, f.db, catCP.TargetDatabases[f.db])

			f.insert(ctx, f.source, f.db, "orders", "newer")
			f.restore(ctx, &catCP, collisionResumeCheckpoint(resume), f.db+".*")
			f.marker(ctx, "restored")
			f.pause(ctx)
			f.equalOrders(ctx)
			f.recorded(true)
		})
	}
}

// testCollisionScopeRenames covers renames that cross the migration's scope
// and the server temporary collections the failing resolutions keep in scope.
func testCollisionScopeRenames(ctx context.Context, t *testing.T, newCase collisionFactory) {
	t.Helper()

	resolutions := []catalog.CollisionResolution{
		catalog.CollisionFailDatabases, catalog.CollisionFailCollections,
		catalog.CollisionDropDatabases, catalog.CollisionDropCollections,
	}

	for _, resolution := range resolutions {
		t.Run("rename_out_of_scope_"+string(resolution), func(t *testing.T) {
			f := newCase(t, resolution)
			f.record(ctx)
			f.insert(ctx, f.source, f.db, "orders", "old")
			f.copyOrders(ctx)
			f.insert(ctx, f.target, f.db, "orders", "old")
			start := f.anchor(ctx)
			f.rename(ctx, f.db, "orders", f.db, "archive")
			f.start(ctx, start, bson.Timestamp{}, f.db+".orders")
			f.marker(ctx, "renamed")
			f.pause(ctx)

			names, err := f.target.Database(f.db).ListCollectionNames(ctx, bson.D{})
			require.NoError(t, err)
			if resolution.Fails() {
				// The migration drops its own copy and writes nothing outside
				// its scope.
				assert.Empty(t, names)
				assert.Zero(t, f.commands.count("admin", "renameCollection"))
				assert.False(t, f.cat.CollectionExists(f.db, "orders"))
			} else {
				assert.Equal(t, []string{"archive"}, names, "the dropping resolutions apply it as before")
			}
		})

		t.Run("server_temporary_collection_under_exact_include_"+string(resolution), func(t *testing.T) {
			f := newCase(t, resolution)
			f.record(ctx)
			f.insert(ctx, f.source, f.db, "src", "doc")
			start := f.anchor(ctx)
			cur, err := f.source.Database(f.db).Collection("src").Aggregate(ctx,
				mongo.Pipeline{{{Key: "$out", Value: "report"}}})
			require.NoError(t, err)
			require.NoError(t, cur.Close(ctx))
			f.start(ctx, start, bson.Timestamp{}, f.db+".report")
			f.marker(ctx, "out")
			f.pause(ctx)

			if resolution.Fails() {
				// The temporary collection is in scope, its rename onto
				// report is inside it: the result reaches the target.
				f.has(ctx, f.target, f.db, "report", "doc", true)
			} else {
				// By name the temporary collection is excluded and its
				// rename into scope is skipped, as before.
				f.has(ctx, f.target, f.db, "report", "doc", false)
			}
			names, err := f.target.Database(f.db).ListCollectionNames(ctx, bson.D{})
			require.NoError(t, err)
			for _, name := range names {
				assert.False(t, sel.IsServerTemporary(name), "no temporary collection is left: %s", name)
			}
		})
	}

	for _, resolution := range resolutions {
		t.Run("rename_into_scope_"+string(resolution), func(t *testing.T) {
			f := newCase(t, resolution)
			f.record(ctx)
			f.insert(ctx, f.source, f.db, "staging", "old")
			start := f.anchor(ctx)
			f.rename(ctx, f.db, "staging", f.db, "orders")
			f.insert(ctx, f.source, f.db, "orders", "new")
			f.start(ctx, start, bson.Timestamp{}, f.db+".orders")
			if resolution.Fails() {
				require.NoError(t, util.CtxWithTimeout(ctx, 15*time.Second, func(ctx context.Context) error {
					awaitSignal(ctx, t, f.r.Done(), "change replication did not fail")

					return nil
				}))
				var intoScope RenameIntoScopeError
				require.ErrorAs(t, f.r.Status().Err, &intoScope)
				f.has(ctx, f.target, f.db, "orders", "new", false)

				return
			}

			f.marker(ctx, "into")
			f.pause(ctx)
			// Skipped by name as before: only later writes arrive.
			f.has(ctx, f.target, f.db, "orders", "old", false)
			f.has(ctx, f.target, f.db, "orders", "new", true)
		})
	}
}

// testCollisionFailColls covers change replication under failColls: the
// migration reuses a target database next to other writers' collections and
// never writes into, overwrites or drops one of them.
func testCollisionFailColls(ctx context.Context, t *testing.T, newCase collisionFactory) {
	t.Helper()

	t.Run("failColls_reuses_database_next_to_foreign_collections", func(t *testing.T) {
		f := newCase(t, catalog.CollisionFailCollections)
		f.insert(ctx, f.target, f.db, "foreign", "kept")
		start := f.anchor(ctx)
		f.insert(ctx, f.source, f.db, "orders", "source")
		f.rename(ctx, f.db, "orders", f.db, "archive")
		f.insert(ctx, f.source, f.db, "archive", "after")
		f.start(ctx, start, bson.Timestamp{}, f.db+".*")
		f.marker(ctx, "reused")
		f.pause(ctx)
		f.has(ctx, f.target, f.db, "foreign", "kept", true)
		f.has(ctx, f.target, f.db, "archive", "source", true)
		f.has(ctx, f.target, f.db, "archive", "after", true)
		assert.True(t, f.cat.CollectionClaimed(f.db, "archive"), "the record moves with the rename")
		assert.False(t, f.cat.CollectionClaimed(f.db, "orders"))
		assert.False(t, f.cat.CollectionClaimed(f.db, "foreign"))
		assert.Zero(t, f.commands.count(f.db, "dropDatabase"))
	})

	t.Run("failColls_create_onto_foreign_collection_fails", func(t *testing.T) {
		f := newCase(t, catalog.CollisionFailCollections)
		f.insert(ctx, f.target, f.db, "orders", "foreign")
		start := f.anchor(ctx)
		f.insert(ctx, f.source, f.db, "orders", "source")
		f.start(ctx, start, bson.Timestamp{}, f.db+".*")
		require.NoError(t, util.CtxWithTimeout(ctx, 15*time.Second, func(ctx context.Context) error {
			awaitSignal(ctx, t, f.r.Done(), "change replication did not fail")

			return nil
		}))
		require.ErrorContains(t, f.r.Status().Err, `target collection "`+f.db+`.orders" already exists`)
		var doc bson.M
		require.NoError(t, f.target.Database(f.db).Collection("orders").FindOne(ctx, bson.D{}).Decode(&doc))
		require.Equal(t, bson.M{"_id": "foreign"}, doc)
		require.Zero(t, f.commands.count(f.db, "drop"), "nothing the migration did not create is dropped")
	})

	t.Run("failColls_rename_onto_foreign_collection_fails", func(t *testing.T) {
		f := newCase(t, catalog.CollisionFailCollections)
		f.insert(ctx, f.target, f.db, "archive", "foreign")
		start := f.anchor(ctx)
		f.insert(ctx, f.source, f.db, "orders", "source")
		f.rename(ctx, f.db, "orders", f.db, "archive")
		f.start(ctx, start, bson.Timestamp{}, f.db+".*")
		require.NoError(t, util.CtxWithTimeout(ctx, 15*time.Second, func(ctx context.Context) error {
			awaitSignal(ctx, t, f.r.Done(), "change replication did not fail")

			return nil
		}))
		require.ErrorContains(t, f.r.Status().Err, `target collection "`+f.db+`.archive" already exists`)
		f.has(ctx, f.target, f.db, "archive", "foreign", true)
		f.has(ctx, f.target, f.db, "orders", "source", true)
	})

	t.Run("failColls_source_drop_database_drops_only_own", func(t *testing.T) {
		f := newCase(t, catalog.CollisionFailCollections)
		f.insert(ctx, f.target, f.db, "foreign", "kept")
		start := f.anchor(ctx)
		f.insert(ctx, f.source, f.db, "orders", "source")
		f.drop(ctx)
		f.start(ctx, start, bson.Timestamp{}, f.db+".*")
		f.marker(ctx, "dropped")
		f.pause(ctx)
		f.has(ctx, f.target, f.db, "foreign", "kept", true)
		names, err := f.target.Database(f.db).ListCollectionNames(ctx, bson.D{})
		require.NoError(t, err)
		assert.Equal(t, []string{"foreign"}, names)
		assert.Zero(t, f.commands.count(f.db, "dropDatabase"), "failColls never drops a database")
		assert.False(t, f.cat.IsDatabaseClaimed(f.db), "the drop after the clone window disowns")
	})

	t.Run("failColls_restore_after_rename_keeps_claims", func(t *testing.T) {
		f := newCase(t, catalog.CollisionFailCollections)
		f.snapshots = &snapshotLog{}
		f.insert(ctx, f.target, f.db, "foreign", "kept")
		start := f.anchor(ctx)
		f.insert(ctx, f.source, f.db, "orders", "source")
		f.start(ctx, start, bson.Timestamp{}, f.db+".*")
		f.marker(ctx, "created")
		f.rename(ctx, f.db, "orders", f.db, "archive")
		f.marker(ctx, "renamed")
		f.pause(ctx)

		pending, ok := f.snapshots.last(func(s savedRun) bool {
			return s.repl.PendingDDL != nil && s.repl.PendingDDL.Op == Rename
		})
		require.True(t, ok)
		require.Contains(t, pending.cat.TargetCollections, f.db+".orders", "the pending save holds the claim")
		f.restore(ctx, pending.cat, pending.repl, f.db+".*")
		f.marker(ctx, "restored")
		f.pause(ctx)
		require.NoError(t, f.r.Status().Err)
		f.has(ctx, f.target, f.db, "archive", "source", true)
		f.has(ctx, f.target, f.db, "foreign", "kept", true)
		assert.True(t, f.cat.CollectionClaimed(f.db, "archive"))
		assert.Zero(t, f.commands.count("admin", "renameCollection"), "the replayed rename is reflected")
	})
}

// runScope builds the scope a migration with resolution and include gets.
func runScope(resolution catalog.CollisionResolution, include []string) *sel.Scope {
	if resolution.Fails() {
		return sel.NewScope(include, nil, sel.WithServerTemporaryCollections())
	}

	return sel.NewScope(include, nil)
}

func collisionResumeCheckpoint(ts bson.Timestamp) *Checkpoint {
	return &Checkpoint{
		StartTime: time.Now(), PauseTime: time.Now(),
		LastReplicatedTime: ts, ResumePoint: ts,
	}
}
