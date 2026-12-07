//go:build integration

package repl //nolint:testpackage // Exercises the real dispatcher and catalog together.

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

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

// mappedFixture is one case of a run under mapping a=b: source database a is
// replicated into target database b. The names are unique per case.
//
// The run's target client is monitored: sent holds every command it sends.
// Fixture setup and inspection use admin, another target client, so sent
// holds only what the run and its catalog sent. The run has one worker, and
// a marker the run has passed follows every command of the events before it
// (see mark).
type mappedFixture struct {
	t *testing.T
	// source is the source client of the run and of the fixture.
	source *mongo.Client
	// target is the run's target client.
	target *mongo.Client
	sent   *wireCommands
	// admin is the target client of the fixture.
	admin *mongo.Client

	sourceVer, targetVer mdb.ServerVersion
	resolution           catalog.CollisionResolution
	resolver             sel.Resolver
	cat                  *catalog.Catalog
	r                    *Repl

	// prefix starts every database name of the case.
	prefix string
	// a is the mapped source database and b the target database it resolves
	// to. A source database b is unmapped, so it resolves to target database
	// b too. control holds the markers.
	a, b, control string
	// marked is the source cluster time of the last marker.
	marked bson.Timestamp
}

// filter sets the namespace filter of the run and builds its catalog. A
// non-empty include list also selects the markers. Under a failing resolution
// the scope holds server temporary collections, as the pipeline builds it.
func (f *mappedFixture) filter(include, exclude []string) {
	f.t.Helper()

	if len(include) != 0 {
		include = append(slices.Clone(include), f.control+".marker")
	}

	var scope []sel.ScopeOption
	if f.resolution.Fails() {
		scope = append(scope, sel.WithServerTemporaryCollections())
	}

	resolver, err := sel.NewResolver(include, exclude, map[string]string{f.a: f.b}, scope...)
	require.NoError(f.t, err)

	f.resolver = resolver
	f.cat = catalog.NewCatalog(f.source, f.target, f.sourceVer, f.resolution, resolver)
}

func (f *mappedFixture) anchor(ctx context.Context) bson.Timestamp {
	f.t.Helper()

	ts, err := mdb.AdvanceClusterTime(ctx, f.source)
	require.NoError(f.t, err)

	return ts
}

func (f *mappedFixture) insert(ctx context.Context, client *mongo.Client, db, coll string, ids ...string) {
	f.t.Helper()

	for _, id := range ids {
		_, err := client.Database(db).Collection(coll).InsertOne(ctx, bson.D{{Key: "_id", Value: id}})
		require.NoError(f.t, err)
	}
}

// data returns every document of a target database, sorted by _id and keyed
// by collection. A database the target does not hold has no collection.
func (f *mappedFixture) data(ctx context.Context, db string) map[string][]bson.M {
	f.t.Helper()

	colls, err := f.admin.Database(db).ListCollectionNames(ctx, bson.D{})
	require.NoError(f.t, err)

	data := map[string][]bson.M{}

	for _, coll := range colls {
		cur, err := f.admin.Database(db).Collection(coll).Find(ctx, bson.D{},
			options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}))
		require.NoError(f.t, err)

		docs := []bson.M{}
		require.NoError(f.t, cur.All(ctx, &docs))

		data[coll] = docs
	}

	return data
}

// ids returns the _id values of a target collection, sorted.
func (f *mappedFixture) ids(ctx context.Context, db, coll string) []any {
	f.t.Helper()

	docs := f.data(ctx, db)[coll]
	ids := make([]any, len(docs))

	for i, doc := range docs {
		ids[i] = doc["_id"]
	}

	return ids
}

// decoy fills the target database named like the mapped source database: a
// site that addresses the target by the source name writes or drops here.
func (f *mappedFixture) decoy(ctx context.Context, colls ...string) map[string][]bson.M {
	f.t.Helper()

	for _, coll := range colls {
		_, err := f.admin.Database(f.a).Collection(coll).InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "decoy"}},
			bson.D{{Key: "_id", Value: "same_id"}, {Key: "decoy", Value: true}},
		})
		require.NoError(f.t, err)
	}

	return f.data(ctx, f.a)
}

// prepare records the databases an initial clone of source database a would:
// target database b for a, and the marker database. Under a failing
// resolution it then copies the marker collection (see copyMarker).
func (f *mappedFixture) prepare(ctx context.Context) {
	f.t.Helper()

	require.NoError(f.t, f.cat.PrepareDatabases(ctx, []string{f.control, f.a}))
	f.owner(f.a)
	f.copyMarker(ctx)
}

// copyMarker puts the marker collection, which exists on the source before
// every run, where an initial clone would: the target and the catalog, under
// its source UUID.
//
// Only a failing resolution needs the copy. After the clone window it stops a
// run on an event of a collection whose source UUID the catalog does not hold
// ([UnknownGenerationError]): without the copy, on the first marker. The
// other resolutions replay a marker by name, into a collection its first
// write creates: for them nothing is copied, and their cases run as they did
// before source generations were matched.
//
// The copy sends commands on the run's client: the create and, when prepare
// has not recorded the marker database, the check of its first use. It
// happens once, in prepare or else before the first run starts (see start).
// A case that counts the commands of a window opened before start must
// prepare first.
func (f *mappedFixture) copyMarker(ctx context.Context) {
	f.t.Helper()

	if !f.resolution.Fails() || f.cat.CollectionExists(f.control, "marker") {
		return
	}

	require.NoError(f.t, f.cat.CreateCollection(ctx, f.control, "marker", &catalog.CreateCollectionOptions{}))
	spec, err := mdb.GetCollectionSpec(ctx, f.source, f.control, "marker")
	require.NoError(f.t, err)
	f.cat.SetCollectionUUID(ctx, f.control, "marker", spec.UUID)
}

// copyCollection puts a collection of source database a and its documents
// where an initial clone would: the catalog, and target database b.
func (f *mappedFixture) copyCollection(ctx context.Context, coll string, docs ...any) {
	f.t.Helper()

	_, err := f.source.Database(f.a).Collection(coll).InsertMany(ctx, docs)
	require.NoError(f.t, err)

	require.NoError(f.t, f.cat.CreateCollection(ctx, f.a, coll, &catalog.CreateCollectionOptions{}))
	spec, err := mdb.GetCollectionSpec(ctx, f.source, f.a, coll)
	require.NoError(f.t, err)
	f.cat.SetCollectionUUID(ctx, f.a, coll, spec.UUID)

	_, err = f.admin.Database(f.b).Collection(coll).InsertMany(ctx, docs)
	require.NoError(f.t, err)
}

func (f *mappedFixture) checkpoint() *catalog.Checkpoint {
	f.t.Helper()

	f.cat.LockWrite()
	defer f.cat.UnlockWrite()

	data, err := bson.Marshal(f.cat.Checkpoint())
	require.NoError(f.t, err)

	var cp catalog.Checkpoint
	require.NoError(f.t, bson.Unmarshal(data, &cp))

	return &cp
}

// owner fails unless the checkpoint records target database b for source
// database want, or for none when want is empty.
func (f *mappedFixture) owner(want string) {
	f.t.Helper()

	cp := f.checkpoint()
	if want == "" {
		require.NotContains(f.t, cp.TargetDatabases, f.b)

		return
	}

	require.Equal(f.t, want, cp.TargetDatabases[f.b])
}

func (f *mappedFixture) newRepl() *Repl {
	return NewRepl(f.source, f.target, f.cat, f.resolver,
		&Options{NumWorkers: 1, WorkerFlushInterval: 20 * time.Millisecond}, f.sourceVer, false, false)
}

// run begins a run and stops it when the case ends.
func (f *mappedFixture) run(ctx context.Context, r *Repl, begin func(context.Context) error) {
	f.t.Helper()

	runCtx, cancel := context.WithCancel(ctx)
	f.t.Cleanup(func() {
		cancel()
		awaitSignal(ctx, f.t, r.Done(), "replication did not stop")
	})

	require.NoError(f.t, begin(runCtx))
}

// start begins a run at the source cluster time start, with the clone window
// ending at finish. Under a failing resolution a case that did not prepare
// gets the marker collection copied first (see copyMarker).
func (f *mappedFixture) start(ctx context.Context, start, finish bson.Timestamp) {
	f.t.Helper()

	f.copyMarker(ctx)

	f.r = f.newRepl()
	f.run(ctx, f.r, func(runCtx context.Context) error { return f.r.Start(runCtx, start, finish) })
}

// restore replaces the catalog and the run by ones restored from a catalog
// checkpoint and the inclusive resume position at.
func (f *mappedFixture) restore(ctx context.Context, catCP *catalog.Checkpoint, at bson.Timestamp) {
	f.t.Helper()

	f.cat = catalog.NewCatalog(f.source, f.target, f.sourceVer, f.resolution, f.resolver)
	require.NoError(f.t, f.cat.Recover(catCP))

	cp := collisionResumeCheckpoint(at)
	// Resume keeps the writer the checkpoint names.
	cp.UseClientBulkWrite = mdb.Support(f.targetVer).ClientBulkWrite()

	f.r = f.newRepl()
	require.NoError(f.t, f.r.Recover(ctx, cp))
	f.run(ctx, f.r, func(runCtx context.Context) error { return f.r.Resume(runCtx, bson.Timestamp{}) })
}

// resumeFromFailure does what the pipeline does on a resume from failure.
func (f *mappedFixture) resumeFromFailure(ctx context.Context) {
	f.t.Helper()

	f.r.ResetError()
	f.run(ctx, f.r, func(runCtx context.Context) error { return f.r.Resume(runCtx, bson.Timestamp{}) })
}

// commands returns the number of commands the run has sent.
func (f *mappedFixture) commands() int {
	return len(f.sent.all())
}

// window returns the commands the run sent from position from on, up to
// position to.
func (f *mappedFixture) window(from, to int) []wireCommand {
	return f.sent.all()[from:to]
}

// mark inserts a marker on the source and returns the number of commands the
// run had sent once it had applied the marker and every event before it.
//
// Seeing the marker on the target does not prove the events before it are
// applied. On a target without client bulk write the collection writer sends
// the namespaces of one bulk concurrently (collectionBulkWrite.Do), so the
// marker can land while an earlier write of another namespace of its bulk is
// not sent yet. The barrier is the run's resume floor. With the one worker
// of the run, the floor reaches the cluster time of a routed event in three
// ways, and each means every bulk up to that event has returned: the writer
// stores the time of a bulk's last event after the bulk's Do returned, for
// all its namespaces; a DDL and a first-use check advance the floor behind a
// worker barrier; the dispatcher passes a skipped event only while the pool
// is idle. A client bulk write is one ordered command, and Do joins the
// commands of a collection bulk, so this holds for both writers.
//
// The floor is inclusive: before the worker's first commit it is the time
// of the first routed event, applied or not. So mark waits for both: the
// marker on a target stream of the fixture's client, which is the marker
// applied, then the floor at the marker's source cluster time, which is
// every event before it applied.
func (f *mappedFixture) mark(parent context.Context, id string) int {
	f.t.Helper()

	require.NoError(f.t, util.CtxWithTimeout(parent, 15*time.Second, func(ctx context.Context) error {
		match := mongo.Pipeline{{{Key: "$match", Value: bson.D{{Key: "fullDocument._id", Value: id}}}}}

		applied, err := f.admin.Database(f.control).Collection("marker").Watch(ctx, match)
		require.NoError(f.t, err)

		defer func() { require.NoError(f.t, applied.Close(parent)) }()

		// The source stream is open before the insert, so it holds the
		// marker's event and its cluster time.
		made, err := f.source.Database(f.control).Collection("marker").Watch(ctx, match)
		require.NoError(f.t, err)

		defer func() { require.NoError(f.t, made.Close(parent)) }()

		f.insert(ctx, f.source, f.control, "marker", id)
		require.True(f.t, made.Next(ctx), "marker %q not on the source stream: %v", id, made.Err())

		t, i, ok := made.Current.Lookup("clusterTime").TimestampOK()
		require.True(f.t, ok, "marker %q has no cluster time: %v", id, made.Current)

		f.marked = bson.Timestamp{T: t, I: i}

		require.True(f.t, applied.Next(ctx), "marker %q not replicated: stream=%v repl=%v",
			id, applied.Err(), f.r.Status().Err)

		// The run's progress tracker moves the floor on its own ticker.
		poll := time.NewTicker(10 * time.Millisecond)
		defer poll.Stop()

		for f.r.Status().CheckpointOpTime.Before(f.marked) {
			select {
			case <-poll.C:
			case <-f.r.Done():
				// A stopped run has moved the floor for the last time.
				status := f.r.Status()
				require.False(f.t, status.CheckpointOpTime.Before(f.marked),
					"the run stopped before it passed marker %q at %v: floor=%v repl=%v",
					id, f.marked, status.CheckpointOpTime, status.Err)
			case <-ctx.Done():
				status := f.r.Status()
				require.FailNow(f.t, "marker not passed", "marker %q at %v: floor=%v repl=%v",
					id, f.marked, status.CheckpointOpTime, status.Err)
			}
		}

		return nil
	}))

	return f.commands()
}

// running fails unless the run is neither failed nor stopped.
func (f *mappedFixture) running() {
	f.t.Helper()

	status := f.r.Status()
	require.NoError(f.t, status.Err)
	require.True(f.t, status.IsRunning())
}

func (f *mappedFixture) pause(ctx context.Context) {
	f.t.Helper()

	require.NoError(f.t, f.r.Pause(ctx))
	awaitSignal(ctx, f.t, f.r.Done(), "replication did not pause")
	require.NoError(f.t, f.r.Status().Err)
}

// failed waits for the run to stop and returns the error it failed with.
func (f *mappedFixture) failed(parent context.Context) error {
	f.t.Helper()

	require.NoError(f.t, util.CtxWithTimeout(parent, 15*time.Second, func(ctx context.Context) error {
		awaitSignal(ctx, f.t, f.r.Done(), "replication did not fail")

		return nil
	}))

	err := f.r.Status().Err
	require.Error(f.t, err)

	return err
}

// eventTime returns the cluster time of the first source event of the given
// type on a database, or on one collection of it, from start on.
func (f *mappedFixture) eventTime(
	parent context.Context, start bson.Timestamp, op OperationType, db, coll string,
) bson.Timestamp {
	f.t.Helper()

	events := f.events(parent, start, []string{db}, func(change *ChangeEvent) bool {
		return change.OperationType == op && (coll == "" || change.Namespace.Collection == coll)
	})

	return events[len(events)-1].ClusterTime
}

// events returns the source events on the given databases from start on, up
// to and including the first one last accepts.
func (f *mappedFixture) events(
	parent context.Context, start bson.Timestamp, dbs []string, last func(*ChangeEvent) bool,
) []ChangeEvent {
	f.t.Helper()

	var events []ChangeEvent

	require.NoError(f.t, util.CtxWithTimeout(parent, 15*time.Second, func(ctx context.Context) error {
		stream, err := f.source.Watch(ctx, mongo.Pipeline{{{Key: "$match", Value: bson.D{
			{Key: "ns.db", Value: bson.D{{Key: "$in", Value: dbs}}},
		}}}}, options.ChangeStream().SetStartAtOperationTime(&start).SetShowExpandedEvents(true))
		require.NoError(f.t, err)

		defer func() { require.NoError(f.t, stream.Close(parent)) }()

		for stream.Next(ctx) {
			var change ChangeEvent
			require.NoError(f.t, parseChangeEvent(stream.Current, &change))

			events = append(events, change)
			if last(&change) {
				return nil
			}
		}

		require.FailNow(f.t, "source event missing", "%v after %d events", stream.Err(), len(events))

		return nil
	}))

	return events
}

func (f *mappedFixture) rename(ctx context.Context, fromDB, from, toDB, to string) {
	f.t.Helper()

	require.NoError(f.t, f.source.Database("admin").RunCommand(ctx, bson.D{
		{Key: "renameCollection", Value: fromDB + "." + from},
		{Key: "to", Value: toDB + "." + to},
	}).Err())
}

// mappedIndex is the name of the one secondary index the cases create.
const mappedIndex = "x_1"

// indexHidden reports whether index [mappedIndex] of a target collection is
// hidden. The index must exist.
func (f *mappedFixture) indexHidden(ctx context.Context, db, coll string) bool {
	f.t.Helper()

	cur, err := f.admin.Database(db).Collection(coll).Indexes().List(ctx)
	require.NoError(f.t, err)

	var specs []bson.M
	require.NoError(f.t, cur.All(ctx, &specs))

	for _, spec := range specs {
		if spec["name"] == mappedIndex {
			return spec["hidden"] == true
		}
	}

	require.FailNow(f.t, "index missing", "%s.%s has no index %q: %v", db, coll, mappedIndex, specs)

	return false
}

// requireMappingCollision fails unless err is the mapping collision of source
// database claimant with source database owner on target database b, the
// way replication fails on it for good.
func (f *mappedFixture) requireMappingCollision(err error, owner, claimant string) {
	f.t.Helper()

	require.ErrorContains(f.t, err, "mapping collision")
	require.ErrorContains(f.t, err, `"`+f.a+`"`)
	require.ErrorContains(f.t, err, `"`+f.b+`"`)
	require.True(f.t, catalog.IsTargetDatabaseError(err), "%v", err)
	require.True(f.t, catalog.IsCollisionError(err), "%v", err)
	require.True(f.t, isNonTransient(err), "%v", err)

	var collision catalog.MappingCollisionError
	require.ErrorAs(f.t, err, &collision)
	require.Equal(f.t, catalog.MappingCollisionError{Owner: owner, Claimant: claimant, Target: f.b}, collision)
}

// requireRenameIntoScope fails unless err is what a failing resolution stops
// the run with on a source rename of fromDB.from onto toDB.to, of which only
// the new name is in the run's scope. The rename is judged by its source
// names alone: it is no collision, and no target database was checked for it.
func (f *mappedFixture) requireRenameIntoScope(err error, fromDB, from, toDB, to string) {
	f.t.Helper()

	var intoScope RenameIntoScopeError
	require.ErrorAs(f.t, err, &intoScope)
	require.Equal(f.t, fromDB+"."+from, intoScope.From.String())
	require.Equal(f.t, toDB+"."+to, intoScope.To.String())
	require.False(f.t, catalog.IsTargetDatabaseError(err), "%v", err)
}

// requireWrite fails unless sent holds a document write into target
// namespace ns, in the form the target's writer sends it.
func (f *mappedFixture) requireWrite(sent []wireCommand, ns string) {
	f.t.Helper()

	clientBulk := mdb.Support(f.targetVer).ClientBulkWrite()
	found := false

	for _, cmd := range sent {
		switch cmd.Name {
		case "bulkWrite":
			// A client-level bulk write goes to admin: only its nsInfo
			// payload names the collections written.
			require.True(f.t, clientBulk, "bulkWrite on a target without client bulk write")
			require.Equal(f.t, "admin", cmd.Database)

			found = found || slices.Contains(cmd.Namespaces, ns)
		case "insert", "update", "delete":
			found = found || (!clientBulk && slices.Contains(cmd.Namespaces, ns))
		}
	}

	require.True(f.t, found, "no write into %s (client bulk write: %t) among %v", ns, clientBulk, sent)
}

// addressing returns the commands that address database db: sent to it,
// naming one of its collections in their payload, as a client-level bulkWrite
// and a renameCollection do, or asking the target about it, as the
// listDatabases of an occupancy check does (see probing).
func addressing(sent []wireCommand, db string) []wireCommand {
	var found []wireCommand

	for _, cmd := range sent {
		named := slices.ContainsFunc(cmd.Namespaces, func(ns string) bool {
			return strings.HasPrefix(ns, db+".")
		})
		if cmd.Database == db || named || probes(cmd, db) {
			found = append(found, cmd)
		}
	}

	return found
}

// probes reports whether cmd is a listDatabases that asks the target about
// database db. It is sent to admin and names the database in its filter only:
// the check of a target database the run has no record of sends one that
// names it alone. One whose filter names no database asks about every
// database.
func probes(cmd wireCommand, db string) bool {
	return cmd.Name == "listDatabases" &&
		(slices.Contains(cmd.Probes, db) || slices.Contains(cmd.Probes, everyDatabase))
}

// probing returns the listDatabases commands that ask the target about
// database db, in the order sent.
func probing(sent []wireCommand, db string) []wireCommand {
	var found []wireCommand

	for _, cmd := range sent {
		if probes(cmd, db) {
			found = append(found, cmd)
		}
	}

	return found
}

// probeOf is the listDatabases that asks the target about database db alone.
func probeOf(db string) wireCommand {
	return wireCommand{Name: "listDatabases", Database: "admin", Probes: []string{db}}
}

// schemaCommands returns the commands that create, change, rename or drop a
// collection, an index or a database, in the order sent.
func schemaCommands(sent []wireCommand) []wireCommand {
	var found []wireCommand

	for _, cmd := range sent {
		switch cmd.Name {
		case "create", "createIndexes", "collMod", "dropIndexes", "renameCollection", "drop", "dropDatabase":
			found = append(found, cmd)
		}
	}

	return found
}

func dropOf(db, coll string) wireCommand {
	return wireCommand{Name: "drop", Database: db, Namespaces: []string{db + "." + coll}}
}

func createOf(db, coll string) wireCommand {
	return wireCommand{Name: "create", Database: db, Namespaces: []string{db + "." + coll}}
}

func renameOf(fromDB, from, toDB, to string) wireCommand {
	return wireCommand{
		Name: "renameCollection", Database: "admin",
		Namespaces: []string{fromDB + "." + from, toDB + "." + to},
	}
}

// statesOf is the listCollections that reads what target database db lists
// under both names of a rename inside it. The run sends it before the rename,
// under every resolution: the state is saved with the pending event, and a
// replay of the rename is judged against it (see [Repl.newPendingDDL]).
func statesOf(db string) wireCommand {
	return wireCommand{Name: "listCollections", Database: db}
}

type mappedFactory func(*testing.T, catalog.CollisionResolution) *mappedFixture

var mappedResolutions = []catalog.CollisionResolution{ //nolint:gochecknoglobals // Read-only test table.
	catalog.CollisionFailDatabases, catalog.CollisionDropDatabases, catalog.CollisionFailCollections,
	catalog.CollisionDropCollections,
}

// withMappedClusters runs cases on one source and one target replica set.
// Its cases run one after another: some run without an include filter, so
// they replicate every source event made while they run.
func withMappedClusters(t *testing.T, cases func(context.Context, mappedFactory)) {
	t.Helper()

	runReplIntegrationTest(t, func(ctx context.Context) {
		source := connectReplTestClient(ctx, t, newReplTestReplicaSet(ctx, t), nil)
		targetURI := newReplTestReplicaSet(ctx, t)
		admin := connectReplTestClient(ctx, t, targetURI, nil)

		sourceVer, err := mdb.Version(ctx, source)
		require.NoError(t, err)
		targetVer, err := mdb.Version(ctx, admin)
		require.NoError(t, err)

		sequence := 0

		cases(ctx, func(t *testing.T, resolution catalog.CollisionResolution) *mappedFixture {
			t.Helper()

			sequence++
			prefix := fmt.Sprintf("mapped_%d", sequence)
			sent := &wireCommands{}

			// The marker collection exists before any run starts, so no run
			// replays its create.
			require.NoError(t, source.Database(prefix+"_control").CreateCollection(ctx, "marker"))

			return &mappedFixture{
				t:      t,
				source: source,
				target: connectReplTestClient(ctx, t, targetURI, &event.CommandMonitor{Started: sent.started}),
				sent:   sent,
				admin:  admin,

				sourceVer: sourceVer, targetVer: targetVer, resolution: resolution,

				prefix: prefix, a: prefix + "_a", b: prefix + "_b", control: prefix + "_control",
			}
		})
	})
}

// Case 1: every DDL of a mapped source database is replayed into the target
// database it resolves to, and never into the target database named like the
// source database.
func testMappedDDLReplay(ctx context.Context, t *testing.T, newCase mappedFactory) {
	t.Helper()

	for _, resolution := range mappedResolutions {
		t.Run("ddl_replay_"+string(resolution), func(t *testing.T) {
			f := newCase(t, resolution)
			f.filter([]string{f.a + ".*"}, nil)

			decoy := f.decoy(ctx, "c", "d", "keep")
			source := f.source.Database(f.a)

			f.start(ctx, f.anchor(ctx), bson.Timestamp{})
			at := f.mark(ctx, "started")

			// step makes source events and returns the commands the run sent
			// for them. None may address the decoy.
			step := func(id string, events func()) []wireCommand {
				t.Helper()

				from := at

				events()

				at = f.mark(ctx, id)
				sent := f.window(from, at)

				require.Empty(t, addressing(sent, f.a), "commands addressed target database %s", f.a)
				require.Equal(t, decoy, f.data(ctx, f.a))
				f.running()

				return sent
			}

			sent := step("created", func() {
				require.NoError(t, source.CreateCollection(ctx, "c"))
				f.insert(ctx, f.source, f.a, "c", "one")
				require.NoError(t, source.CreateCollection(ctx, "keep"))
			})
			// failColls creates a name only when it is absent and never drops
			// one first: "The run owns only the collections and views it
			// creates" (pcsm/README.md, `failColls`).
			if resolution == catalog.CollisionFailCollections {
				require.Equal(t, []wireCommand{createOf(f.b, "c"), createOf(f.b, "keep")}, schemaCommands(sent))
			} else {
				require.Equal(t, []wireCommand{
					dropOf(f.b, "c"), createOf(f.b, "c"), dropOf(f.b, "keep"), createOf(f.b, "keep"),
				}, schemaCommands(sent))
			}
			f.requireWrite(sent, f.b+".c")
			require.Equal(t, map[string][]bson.M{"c": {{"_id": "one"}}, "keep": {}}, f.data(ctx, f.b))
			f.owner(f.a)

			// This probe is expected. The create of a.c is the run's first
			// use of source database a, and the run has no record of target
			// database b: under failDbs and dropDbs the check asks the target
			// once whether it holds b, before the first command into it.
			// Under dropColls the check asks nothing, and under failColls,
			// which owns no database, it lists the collection names instead.
			if !resolution.ChecksFirstUse() || resolution == catalog.CollisionFailCollections {
				require.Empty(t, probing(sent, f.b))
			} else {
				require.Equal(t, []wireCommand{probeOf(f.b)}, probing(sent, f.b))
				require.Equal(t, probeOf(f.b), addressing(sent, f.b)[0])
			}

			// The run never copied this collection: only a drop of the whole
			// target database removes it.
			f.insert(ctx, f.admin, f.b, "sentinel", "foreign")

			sent = step("indexed", func() {
				_, err := source.Collection("c").Indexes().CreateOne(ctx,
					mongo.IndexModel{Keys: bson.D{{Key: "x", Value: 1}}, Options: options.Index().SetName(mappedIndex)})
				require.NoError(t, err)
			})
			require.Equal(t, []wireCommand{
				{Name: "createIndexes", Database: f.b, Namespaces: []string{f.b + ".c"}},
			}, schemaCommands(sent))
			// Target database b is recorded by now: it is not asked about again.
			require.Empty(t, probing(sent, f.b))
			require.False(t, f.indexHidden(ctx, f.b, "c"))

			sent = step("modified", func() {
				require.NoError(t, source.RunCommand(ctx, bson.D{
					{Key: "collMod", Value: "c"},
					{Key: "validator", Value: bson.D{{Key: "x", Value: bson.D{{Key: "$exists", Value: true}}}}},
					{Key: "validationAction", Value: "warn"},
				}).Err())
			})
			require.Equal(t, []wireCommand{
				{Name: "collMod", Database: f.b, Namespaces: []string{f.b + ".c"}},
			}, schemaCommands(sent))

			specs, err := f.admin.Database(f.b).ListCollectionSpecifications(ctx, bson.D{{Key: "name", Value: "c"}})
			require.NoError(t, err)
			require.Len(t, specs, 1)
			require.Equal(t, "warn", specs[0].Options.Lookup("validationAction").StringValue())
			require.Equal(t, bson.RawValue{Type: bson.TypeBoolean, Value: []byte{1}},
				specs[0].Options.Lookup("validator", "x", "$exists"))

			sent = step("renamed", func() { f.rename(ctx, f.a, "c", f.a, "d") })
			require.Equal(t, []wireCommand{renameOf(f.b, "c", f.b, "d")}, schemaCommands(sent))
			require.Equal(t, map[string][]bson.M{
				"d": {{"_id": "one"}}, "keep": {}, "sentinel": {{"_id": "foreign"}},
			}, f.data(ctx, f.b))
			require.False(t, f.indexHidden(ctx, f.b, "d"))

			sent = step("dropped", func() { require.NoError(t, source.Collection("d").Drop(ctx)) })
			require.Equal(t, []wireCommand{dropOf(f.b, "d")}, schemaCommands(sent))
			require.Equal(t, map[string][]bson.M{"keep": {}, "sentinel": {{"_id": "foreign"}}}, f.data(ctx, f.b))
			f.owner(f.a)

			// After the clone window: the source emits the drop of keep, then
			// the dropDatabase.
			sent = step("database_dropped", func() { require.NoError(t, source.Drop(ctx)) })
			switch resolution { //nolint:exhaustive // failDbs and dropDbs share the default.
			case catalog.CollisionDropCollections:
				require.ElementsMatch(t, []wireCommand{dropOf(f.b, "keep"), dropOf(f.b, "sentinel")},
					schemaCommands(sent))
				require.Empty(t, f.data(ctx, f.b))
			case catalog.CollisionFailCollections:
				// "Guarded drops of the run's own collections and views in it;
				// releases them" (pcsm/README.md, "Source `dropDatabase` and
				// release"): the foreign sentinel stays.
				require.Equal(t, []wireCommand{dropOf(f.b, "keep")}, schemaCommands(sent))
				require.Equal(t, map[string][]bson.M{"sentinel": {{"_id": "foreign"}}}, f.data(ctx, f.b))
			default:
				require.Equal(t, []wireCommand{dropOf(f.b, "keep"), {Name: "dropDatabase", Database: f.b}},
					schemaCommands(sent))
				require.Empty(t, f.data(ctx, f.b))
			}

			f.owner("")
		})
	}
}

// Case 2: a dropDatabase of source database b, which resolves to the target
// database recorded for source database a, does nothing.
func testMappedAliasDrops(ctx context.Context, t *testing.T, newCase mappedFactory) {
	t.Helper()

	for _, resolution := range mappedResolutions {
		for _, selection := range []string{"hidden", "database_selected"} {
			for _, window := range []string{"in_clone_window", "after_clone_window"} {
				t.Run(fmt.Sprintf("alias_drop_%s_%s_%s", resolution, selection, window), func(t *testing.T) {
					f := newCase(t, resolution)
					if selection == "hidden" {
						f.filter([]string{f.a + ".*"}, nil)
						require.False(t, f.resolver.Selected(f.b, ""))
					} else {
						// The filter selects the database's own events and
						// none of its collections: source b holds only x.
						f.filter(nil, []string{f.b + ".x"})
						require.True(t, f.resolver.Selected(f.b, ""))
					}

					require.False(t, f.resolver.Selected(f.b, "x"))

					decoy := f.decoy(ctx, "c", "x")
					f.prepare(ctx)
					f.copyCollection(ctx, "c", bson.D{{Key: "_id", Value: "owned"}})
					f.insert(ctx, f.source, f.b, "x", "alias")

					owned := f.data(ctx, f.b)
					require.Equal(t, map[string][]bson.M{"c": {{"_id": "owned"}}}, owned)

					var from, to int

					if window == "in_clone_window" {
						// The run replays the drop first: the commands of the
						// event are the ones up to the marker after it.
						start := f.anchor(ctx)
						require.NoError(t, f.source.Database(f.b).Drop(ctx))
						dropped := f.eventTime(ctx, start, DropDatabase, f.b, "")
						finish := f.anchor(ctx)
						require.True(t, dropped.Before(finish))

						from = f.commands()
						f.start(ctx, start, finish)
					} else {
						f.start(ctx, f.anchor(ctx), bson.Timestamp{})
						from = f.mark(ctx, "started")
						require.NoError(t, f.source.Database(f.b).Drop(ctx))
					}

					to = f.mark(ctx, "dropped")
					sent := f.window(from, to)

					require.Empty(t, addressing(sent, f.b), "the drop of source %s addressed target %s", f.b, f.b)
					require.Empty(t, schemaCommands(sent))
					require.Equal(t, owned, f.data(ctx, f.b))
					f.owner(f.a)
					f.running()

					// The run goes on: a later write of the owner arrives.
					f.insert(ctx, f.source, f.a, "c", "later")
					sent = f.window(to, f.mark(ctx, "later"))

					f.requireWrite(sent, f.b+".c")
					require.Empty(t, addressing(sent, f.a))
					require.Equal(t, map[string][]bson.M{"c": {{"_id": "later"}, {"_id": "owned"}}}, f.data(ctx, f.b))
					require.Equal(t, decoy, f.data(ctx, f.a))
					f.running()
				})
			}
		}
	}
}

// Case 3: a collection created in source database b while target database b
// is recorded for source database a fails the run for good.
func testMappedCompetingCreate(ctx context.Context, t *testing.T, newCase mappedFactory) {
	t.Helper()

	for _, resolution := range mappedResolutions {
		t.Run("competing_create_"+string(resolution), func(t *testing.T) {
			f := newCase(t, resolution)
			f.filter([]string{f.a + ".*", f.b + ".*"}, nil)

			decoy := f.decoy(ctx, "c")
			f.prepare(ctx)
			f.copyCollection(ctx, "c", bson.D{{Key: "_id", Value: "owned"}})

			start := f.anchor(ctx)
			f.start(ctx, start, bson.Timestamp{})
			f.insert(ctx, f.source, f.a, "c", "running")

			from := f.mark(ctx, "running")
			f.requireWrite(f.window(0, from), f.b+".c")

			owned := f.data(ctx, f.b)
			require.Equal(t, map[string][]bson.M{"c": {{"_id": "owned"}, {"_id": "running"}}}, owned)

			// The source has only a.c until now.
			require.NoError(t, f.source.Database(f.b).CreateCollection(ctx, "c"))
			created := f.eventTime(ctx, start, Create, f.b, "c")

			// check is what holds after the first failure and after the
			// failure of a resume from it. from is the first command of the
			// failed attempt's window.
			check := func(err error, from int) {
				t.Helper()

				f.requireMappingCollision(err, f.a, f.b)

				sent := f.window(from, f.commands())
				require.Empty(t, addressing(sent, f.b), "the create of source %s.c addressed target %s", f.b, f.b)
				require.Empty(t, schemaCommands(sent))
				require.Equal(t, owned, f.data(ctx, f.b))
				require.Equal(t, decoy, f.data(ctx, f.a))
				require.False(t, f.r.Status().CheckpointOpTime.After(created))
				f.owner(f.a)
			}

			first := f.failed(ctx)
			check(first, from)

			from = f.commands()
			f.resumeFromFailure(ctx)

			again := f.failed(ctx)
			require.EqualError(t, again, first.Error())
			check(again, from)
		})
	}
}

// Case 8: a source create of a namespace the mapped target name makes too
// long for the target fails the run before any command addresses the target
// database. The occupied target database is not checked, so dropDbs leaves
// it as it was, and a resume from the failure fails the same way.
func testMappedNamespaceTooLong(ctx context.Context, t *testing.T, newCase mappedFactory) {
	t.Helper()

	for _, resolution := range mappedResolutions {
		t.Run("namespace_too_long_"+string(resolution), func(t *testing.T) {
			f := newCase(t, resolution)
			f.b = f.prefix + "_b_" + strings.Repeat("l", 40)
			f.filter([]string{f.a + ".*"}, nil)

			// One byte too long on the target, and shorter on the source by
			// the difference of the database names.
			coll := strings.Repeat("c", sel.MaxNamespaceBytes-len(f.b))
			require.LessOrEqual(t, len(f.a)+1+len(coll), sel.MaxNamespaceBytes)

			f.insert(ctx, f.admin, f.b, "occupied", "sentinel")
			occupied := f.data(ctx, f.b)

			start := f.anchor(ctx)
			f.start(ctx, start, bson.Timestamp{})
			from := f.mark(ctx, "started")

			require.NoError(t, f.source.Database(f.a).CreateCollection(ctx, coll))
			created := f.eventTime(ctx, start, Create, f.a, coll)

			check := func(err error, from int) {
				t.Helper()

				require.ErrorContains(t, err, fmt.Sprintf("is %d bytes long, the limit is %d",
					sel.MaxNamespaceBytes+1, sel.MaxNamespaceBytes))

				sent := f.window(from, f.commands())
				require.Empty(t, addressing(sent, f.b), "the create addressed target %s", f.b)
				require.Empty(t, schemaCommands(sent))
				require.Equal(t, occupied, f.data(ctx, f.b))
				require.False(t, f.r.Status().CheckpointOpTime.After(created))
			}

			first := f.failed(ctx)
			check(first, from)

			from = f.commands()
			f.resumeFromFailure(ctx)

			again := f.failed(ctx)
			require.EqualError(t, again, first.Error())
			check(again, from)
		})
	}
}

// Case 9: an index build is the first event of a namespace the mapped target
// name makes too long: the collection came into the namespace filter by a
// rename the filter hides by its old name. The build would create the
// collection on the target, so it fails the run before any command addresses
// the target database, and dropDbs leaves the occupied one as it was.
//
// Under a failing resolution the run never reaches the build: the rename into
// the filter stops it ([RenameIntoScopeError]), before any command addresses
// the target database too.
func testMappedIndexBuildTooLong(ctx context.Context, t *testing.T, newCase mappedFactory) {
	t.Helper()

	for _, resolution := range mappedResolutions {
		t.Run("index_build_too_long_"+string(resolution), func(t *testing.T) {
			f := newCase(t, resolution)
			f.b = f.prefix + "_b_" + strings.Repeat("l", 40)

			coll := strings.Repeat("c", sel.MaxNamespaceBytes-len(f.b))
			f.filter([]string{f.a + "." + coll}, nil)

			f.insert(ctx, f.source, f.a, "hidden", "doc")
			f.insert(ctx, f.admin, f.b, "occupied", "sentinel")
			occupied := f.data(ctx, f.b)

			start := f.anchor(ctx)
			f.start(ctx, start, bson.Timestamp{})
			from := f.mark(ctx, "started")

			f.rename(ctx, f.a, "hidden", f.a, coll)

			// stopped is the cluster time of the source event the run fails
			// at.
			var stopped bson.Timestamp

			if resolution.Fails() {
				// Only the new name of the rename is selected: it stops the
				// run, which never sees an index build.
				stopped = f.eventTime(ctx, start, Rename, f.a, "hidden")

				f.requireRenameIntoScope(f.failed(ctx), f.a, "hidden", f.a, coll)
			} else {
				_, err := f.source.Database(f.a).Collection(coll).Indexes().CreateOne(ctx,
					mongo.IndexModel{Keys: bson.D{{Key: "x", Value: 1}}, Options: options.Index().SetName(mappedIndex)})
				require.NoError(t, err)

				stopped = f.eventTime(ctx, start, CreateIndexes, f.a, coll)

				require.ErrorContains(t, f.failed(ctx), fmt.Sprintf("is %d bytes long, the limit is %d",
					sel.MaxNamespaceBytes+1, sel.MaxNamespaceBytes))
			}

			sent := f.window(from, f.commands())
			require.Empty(t, addressing(sent, f.b), "the failed event addressed target %s", f.b)
			require.Empty(t, schemaCommands(sent))
			require.Equal(t, occupied, f.data(ctx, f.b))
			require.False(t, f.r.Status().CheckpointOpTime.After(stopped))
		})
	}
}

// Case 4: a write into source database b that no selected create preceded,
// while target database b is recorded for source database a, fails the run
// before the write is routed.
//
// Under a failing resolution the written collection can't come into the
// filter by a rename: that rename stops the run first
// ([RenameIntoScopeError]), and nothing addresses target database b either.
func testMappedCompetingDML(ctx context.Context, t *testing.T, newCase mappedFactory) {
	t.Helper()

	for _, resolution := range mappedResolutions {
		// rename_into_filter starts a run; existing_collection restores one
		// from a checkpoint that holds the record.
		for _, shape := range []string{"rename_into_filter", "existing_collection"} {
			t.Run(fmt.Sprintf("competing_dml_%s_%s", resolution, shape), func(t *testing.T) {
				f := newCase(t, resolution)
				f.filter([]string{f.a + ".*", f.b + ".c"}, nil)

				decoy := f.decoy(ctx, "c")
				ownerDoc := bson.M{"_id": "same_id", "owner": f.a}

				f.prepare(ctx)
				f.copyCollection(ctx, "c", ownerDoc)

				// The collection the claimant writes exists before the run's
				// start position, under a name the filter hides or its own.
				existing := "c"
				if shape == "rename_into_filter" {
					existing = "audit"
				}

				require.NoError(t, f.source.Database(f.b).CreateCollection(ctx, existing))

				start := f.anchor(ctx)
				if shape == "rename_into_filter" {
					f.start(ctx, start, bson.Timestamp{})
				} else {
					cp := f.checkpoint()
					require.Equal(t, f.a, cp.TargetDatabases[f.b])
					f.restore(ctx, cp, start)
				}

				// The recorder sees the owner's write in the form the
				// claimant's write would have.
				f.insert(ctx, f.source, f.a, "c", "running")

				from := f.mark(ctx, "running")
				f.requireWrite(f.window(0, from), f.b+".c")

				owned := f.data(ctx, f.b)
				require.Equal(t, map[string][]bson.M{"c": {{"_id": "running"}, ownerDoc}}, owned)

				// passed is the last source time the run is known to have
				// passed while running, and stopped the cluster time of the
				// source event it fails at.
				passed := f.marked

				var stopped bson.Timestamp

				// Under a failing resolution the rename into the filter
				// stops the run itself: the claimant's write is never made.
				intoScope := shape == "rename_into_filter" && resolution.Fails()

				if shape == "rename_into_filter" {
					// The filter hides the rename: its namespace is b.audit.
					f.rename(ctx, f.b, "audit", f.b, "c")
					renamed := f.eventTime(ctx, start, Rename, f.b, "audit")
					require.True(t, passed.Before(renamed))

					if intoScope {
						// Only the new name is selected. The rename is not
						// judged by the target database of its names: the
						// failure is no mapping collision.
						stopped = renamed

						f.requireRenameIntoScope(f.failed(ctx), f.b, "audit", f.b, "c")
					} else {
						// The run passes the rename and goes on: a marker
						// made after it is applied, and nothing was sent for
						// the rename. A run that failed on the rename would
						// report the same collision as one that fails on the
						// insert.
						to := f.mark(ctx, "renamed")
						passed = f.marked

						require.True(t, renamed.Before(passed))
						f.running()

						sent := f.window(from, to)
						require.Empty(t, addressing(sent, f.b),
							"the rename of source %s.audit addressed target %s", f.b, f.b)
						require.Empty(t, schemaCommands(sent))
						require.Equal(t, owned, f.data(ctx, f.b))
					}
				}

				if !intoScope {
					_, err := f.source.Database(f.b).Collection("c").InsertOne(ctx,
						bson.D{{Key: "_id", Value: "same_id"}, {Key: "claimant", Value: f.b}})
					require.NoError(t, err)

					stopped = f.eventTime(ctx, start, Insert, f.b, "c")
					require.True(t, passed.Before(stopped))

					f.requireMappingCollision(f.failed(ctx), f.a, f.b)
				}

				// Nothing of the claimant reached the target: nothing at all
				// addressed target database b, by its database, by a
				// namespace of a bulk write's payload or by a listDatabases
				// that asks about it. The collision is found in the run's
				// records, before the occupancy check, and the rename into
				// the filter by its source names.
				sent := f.window(from, f.commands())
				require.Empty(t, addressing(sent, f.b), "source %s.c addressed target %s", f.b, f.b)

				for _, cmd := range sent {
					if cmd.Name == "bulkWrite" {
						require.NotContains(t, cmd.Namespaces, f.b+".c", "bulkWrite nsInfo")
					}
				}

				var doc bson.M
				require.NoError(t, f.admin.Database(f.b).Collection("c").
					FindOne(ctx, bson.D{{Key: "_id", Value: "same_id"}}).Decode(&doc))
				require.Equal(t, ownerDoc, doc)
				require.Equal(t, owned, f.data(ctx, f.b))
				require.Equal(t, decoy, f.data(ctx, f.a))

				// The resume position is inclusive: it has not passed the
				// event, so a resume delivers it again.
				require.False(t, f.r.Status().CheckpointOpTime.After(stopped))
				require.False(t, f.r.Checkpoint().CheckpointOpTime.After(stopped))

				// The failure is at that event: the run was running after
				// everything up to passed, a hidden rename it went on from
				// included, and its resume position is not behind that.
				require.False(t, f.r.Status().CheckpointOpTime.Before(passed))
				require.False(t, f.r.Checkpoint().CheckpointOpTime.Before(passed))
				f.owner(f.a)
			})
		}
	}
}

// Case 5: source database a is dropped after the clone window, which
// releases target database b, and source database b then takes it. A run
// restored from the checkpoint the new owner's first use saved meets the drop
// of a again.
//
// Under dropColls the first use of a database saves no checkpoint, so there
// is no such checkpoint to restore from.
func testMappedReleaseAndReuse(ctx context.Context, t *testing.T, newCase mappedFactory) {
	t.Helper()

	for _, resolution := range []catalog.CollisionResolution{
		catalog.CollisionFailDatabases, catalog.CollisionDropDatabases,
	} {
		t.Run("release_and_reuse_"+string(resolution), func(t *testing.T) {
			f := newCase(t, resolution)
			f.filter([]string{f.a + ".*", f.b + ".*"}, nil)

			decoy := f.decoy(ctx, "c")
			f.prepare(ctx)
			f.copyCollection(ctx, "c", bson.D{{Key: "_id", Value: "old"}})

			cat := f.cat

			var (
				mu       sync.Mutex
				saved    []byte
				resumeAt bson.Timestamp
				saves    int
			)
			// The saver runs on the dispatcher goroutine: no require here.
			cat.SetRecordSaver(func(context.Context) error {
				cat.LockWrite()
				data, err := bson.Marshal(cat.Checkpoint())
				cat.UnlockWrite()

				if err != nil {
					return errors.Wrap(err, "marshal catalog checkpoint")
				}

				mu.Lock()
				defer mu.Unlock()

				saves++
				saved, resumeAt = data, f.r.Checkpoint().CheckpointOpTime

				return nil
			})

			start := f.anchor(ctx)
			require.NoError(t, f.source.Database(f.a).Drop(ctx))
			dropped := f.eventTime(ctx, start, DropDatabase, f.a, "")
			require.NoError(t, f.source.Database(f.b).CreateCollection(ctx, "c"))
			f.insert(ctx, f.source, f.b, "c", "new")

			from := f.commands()
			f.start(ctx, start, bson.Timestamp{})
			to := f.mark(ctx, "reused")
			f.pause(ctx)

			// The drop of a.c, the release of target b by a real
			// dropDatabase, then the create of b.c by the new owner.
			require.Equal(t, []wireCommand{
				dropOf(f.b, "c"), {Name: "dropDatabase", Database: f.b}, dropOf(f.b, "c"), createOf(f.b, "c"),
			}, schemaCommands(f.window(from, to)))
			require.Equal(t, map[string][]bson.M{"c": {{"_id": "new"}}}, f.data(ctx, f.b))
			f.owner(f.b)

			// This probe is expected. The release removed the record of
			// target database b, so the new owner's first use asks the
			// target once whether it holds b, after the dropDatabase and
			// before the create.
			reused := addressing(f.window(from, to), f.b)
			require.Equal(t, []wireCommand{probeOf(f.b)}, probing(reused, f.b))
			require.Equal(t, []wireCommand{{Name: "dropDatabase", Database: f.b}, probeOf(f.b), dropOf(f.b, "c")},
				reused[1:4])

			// The checkpoint of the new owner's acquisition holds its record
			// and resumes at the old drop, inclusive.
			mu.Lock()
			require.Equal(t, 1, saves)

			var catCP catalog.Checkpoint
			require.NoError(t, bson.Unmarshal(saved, &catCP))

			resume := resumeAt
			mu.Unlock()

			require.Equal(t, f.b, catCP.TargetDatabases[f.b])
			require.Equal(t, dropped, resume)

			f.insert(ctx, f.source, f.b, "c", "newer")

			from = f.commands()
			f.restore(ctx, &catCP, resume)
			to = f.mark(ctx, "restored")

			// The stream delivers the drop of a again, before the create of
			// b.c. The first command the restored run addressed to target b
			// is that create's own drop: the drop of a sent nothing, no
			// dropDatabase followed, and the restored record of b needs no
			// probe.
			sent := f.window(from, to)
			require.Equal(t, []wireCommand{dropOf(f.b, "c"), createOf(f.b, "c")}, schemaCommands(sent))
			require.Equal(t, dropOf(f.b, "c"), addressing(sent, f.b)[0])
			require.Empty(t, probing(sent, f.b))
			require.Equal(t, []any{"new", "newer"}, f.ids(ctx, f.b, "c"))
			f.owner(f.b)
			f.running()

			f.insert(ctx, f.source, f.b, "c", "later")
			sent = f.window(to, f.mark(ctx, "later"))

			f.requireWrite(sent, f.b+".c")
			require.Empty(t, schemaCommands(sent))
			require.Equal(t, []any{"later", "new", "newer"}, f.ids(ctx, f.b, "c"))
			require.Equal(t, decoy, f.data(ctx, f.a))
			f.running()
		})
	}
}

// Case 6: under dropColls a hidden dropDatabase of source database a
// keeps the record of target database b while the catalog still holds a
// collection of a, here one renamed out of the filter.
func testMappedDropCollsSurvivor(ctx context.Context, t *testing.T, newCase mappedFactory) {
	t.Helper()

	// survive runs the case up to the marker after the drop of source
	// database a and returns that marker's position.
	survive := func(t *testing.T, f *mappedFixture) int {
		t.Helper()

		f.start(ctx, f.anchor(ctx), bson.Timestamp{})
		from := f.mark(ctx, "started")

		// The rename is selected by its source namespace and leaves the
		// filter; the drops of archive and of the database are hidden.
		f.rename(ctx, f.a, "orders", f.a, "archive")
		require.NoError(t, f.source.Database(f.a).Drop(ctx))

		to := f.mark(ctx, "dropped")
		sent := f.window(from, to)

		// The rename reads the state of both names in target database b
		// first; nothing else addresses it.
		rename := renameOf(f.b, "orders", f.b, "archive")
		require.Equal(t, []wireCommand{rename}, schemaCommands(sent))
		require.Equal(t, []wireCommand{statesOf(f.b), rename}, addressing(sent, f.b))
		require.Equal(t, map[string][]bson.M{"archive": {{"_id": "old"}}}, f.data(ctx, f.b))
		f.owner(f.a)
		f.running()

		return to
	}

	t.Run("dropColls_survivor_finalize", func(t *testing.T) {
		f := newCase(t, catalog.CollisionDropCollections)
		f.filter([]string{f.a + ".orders"}, nil)

		// The decoy has the index finalization hides, not hidden.
		decoy := f.decoy(ctx, "orders", "archive")
		index := mongo.IndexModel{Keys: bson.D{{Key: "x", Value: 1}}, Options: options.Index().SetName(mappedIndex)}

		for _, coll := range []string{"orders", "archive"} {
			_, err := f.admin.Database(f.a).Collection(coll).Indexes().CreateOne(ctx, index)
			require.NoError(t, err)
		}

		f.prepare(ctx)
		f.copyCollection(ctx, "orders", bson.D{{Key: "_id", Value: "old"}})

		// A hidden index gives finalization a write to send.
		_, err := f.source.Database(f.a).Collection("orders").Indexes().CreateOne(ctx, mongo.IndexModel{
			Keys: bson.D{{Key: "x", Value: 1}}, Options: options.Index().SetName(mappedIndex).SetHidden(true),
		})
		require.NoError(t, err)

		indexes, err := mdb.ListIndexes(ctx, f.source, f.a, "orders")
		require.NoError(t, err)
		require.NoError(t, f.cat.CreateIndexes(ctx, f.a, "orders", indexes))
		require.False(t, f.indexHidden(ctx, f.b, "orders"))

		survive(t, f)
		f.pause(ctx)

		// The run is healthy: finalization acts on the kept target database.
		from := f.commands()
		report, err := f.cat.Finalize(ctx)
		require.NoError(t, err)
		require.Empty(t, report)

		sent := f.window(from, f.commands())
		require.Equal(t, []wireCommand{
			{Name: "collMod", Database: f.b, Namespaces: []string{f.b + ".archive"}},
		}, schemaCommands(sent))
		require.Empty(t, addressing(sent, f.a))
		require.True(t, f.indexHidden(ctx, f.b, "archive"))
		require.False(t, f.indexHidden(ctx, f.a, "archive"))
		require.False(t, f.indexHidden(ctx, f.a, "orders"))
		require.Equal(t, decoy, f.data(ctx, f.a))
	})

	t.Run("dropColls_survivor_competing_create", func(t *testing.T) {
		f := newCase(t, catalog.CollisionDropCollections)
		// The filter selects the competitor's namespace.
		f.filter([]string{f.a + ".orders", f.b + ".*"}, nil)

		decoy := f.decoy(ctx, "orders", "archive")
		f.prepare(ctx)
		f.copyCollection(ctx, "orders", bson.D{{Key: "_id", Value: "old"}})

		from := survive(t, f)
		owned := f.data(ctx, f.b)

		require.NoError(t, f.source.Database(f.b).CreateCollection(ctx, "c"))
		f.requireMappingCollision(f.failed(ctx), f.a, f.b)

		sent := f.window(from, f.commands())
		require.Empty(t, addressing(sent, f.b), "the create of source %s.c addressed target %s", f.b, f.b)
		require.Empty(t, schemaCommands(sent))
		require.Equal(t, owned, f.data(ctx, f.b))
		require.Equal(t, decoy, f.data(ctx, f.a))
		f.owner(f.a)
	})
}

// Case 7, the rename event no replica set emits: both endpoints of a
// cross-database rename resolve to one target database.
func testMappedSyntheticRename(ctx context.Context, t *testing.T, newCase mappedFactory) {
	t.Helper()

	for _, direction := range []string{"from_mapped", "to_mapped"} {
		t.Run("synthetic_rename_dropDbs_"+direction, func(t *testing.T) {
			f := newCase(t, catalog.CollisionDropDatabases)
			f.filter(nil, nil)

			// Target database b is occupied and the run has no record of it:
			// dropDbs would drop it for the first endpoint.
			f.insert(ctx, f.admin, f.b, "c", "foreign")
			f.insert(ctx, f.admin, f.b, "other", "foreign")

			owned := f.data(ctx, f.b)
			decoy := f.decoy(ctx, "c")

			require.Empty(t, f.cat.RecordedDatabases())

			from, to := f.a, f.b
			if direction == "to_mapped" {
				from, to = f.b, f.a
			}

			change := &ChangeEvent{
				OperationType: Rename,
				Namespace:     catalog.Namespace{Database: from, Collection: "c"},
				ClusterTime:   f.anchor(ctx),
				Event: RenameEvent{OperationDescription: renameOpDesc{
					To: catalog.Namespace{Database: to, Collection: "c"},
				}},
			}

			sentBefore := f.commands()
			err := f.newRepl().applyDDLChange(ctx, change, nil)

			// The endpoint named first is the owner.
			f.requireMappingCollision(err, from, to)
			// No command at all: neither a listDatabases that asks whether
			// the target holds b nor a command into it.
			require.Empty(t, f.window(sentBefore, f.commands()), "the rename sent a command")
			require.Equal(t, owned, f.data(ctx, f.b))
			require.Equal(t, decoy, f.data(ctx, f.a))
			require.Empty(t, f.cat.RecordedDatabases())
		})
	}
}

// Case 7, the events a replica set does emit for a cross-database
// rename: a temporary collection in the destination database, its inserts, a
// rename inside that database, and the drop of the source collection. Each is
// applied to the target database its own source database resolves to.
func testMappedCrossDatabaseRename(ctx context.Context, t *testing.T, newCase mappedFactory) {
	t.Helper()

	t.Run("cross_database_rename_fail", func(t *testing.T) {
		f := newCase(t, catalog.CollisionFailDatabases)
		// No filter: every database of the case is selected, and only a is
		// mapped.
		f.filter(nil, nil)

		decoy := f.decoy(ctx, "c")
		x, y := f.prefix+"_x", f.prefix+"_y"

		f.start(ctx, f.anchor(ctx), bson.Timestamp{})
		f.insert(ctx, f.source, x, "c", "one", "two")

		at := f.mark(ctx, "seeded")
		require.Equal(t, []any{"one", "two"}, f.ids(ctx, x, "c"))

		// move renames a source collection into another database. It returns
		// the commands the run sent for it and the name of the temporary
		// collection the source copied through.
		move := func(id, fromDB, toDB string) ([]wireCommand, string) {
			t.Helper()

			from, start := at, f.anchor(ctx)

			f.rename(ctx, fromDB, "c", toDB, "c")

			at = f.mark(ctx, id)

			events := f.events(ctx, start, []string{fromDB, toDB}, func(change *ChangeEvent) bool {
				return change.OperationType == Drop && change.Namespace.Database == fromDB
			})

			// What this replica set emitted: no event crosses databases.
			temporary := events[0].Namespace.Collection
			require.True(t, strings.HasPrefix(temporary, "tmp"), temporary)

			got := make([]string, len(events))
			for i, change := range events {
				got[i] = string(change.OperationType) + " " + change.Namespace.String()

				if change.OperationType == Rename {
					renamed := change.Event.(RenameEvent) //nolint:forcetypeassert // Parsed as a rename.
					require.Equal(t, catalog.Namespace{Database: toDB, Collection: "c"}, renamed.OperationDescription.To)
				}
			}

			require.Equal(t, []string{
				"create " + toDB + "." + temporary,
				"insert " + toDB + "." + temporary,
				"insert " + toDB + "." + temporary,
				"rename " + toDB + "." + temporary,
				"drop " + fromDB + ".c",
			}, got)

			sent := f.window(from, at)
			require.Empty(t, addressing(sent, f.a), "commands addressed target database %s", f.a)
			require.Equal(t, decoy, f.data(ctx, f.a))
			f.running()

			return sent, temporary
		}

		// Into the mapped database: source x.c becomes source a.c, which is
		// target b.c.
		sent, temporary := move("renamed_in", x, f.a)
		require.Equal(t, []wireCommand{
			dropOf(f.b, temporary), createOf(f.b, temporary), renameOf(f.b, temporary, f.b, "c"), dropOf(x, "c"),
		}, schemaCommands(sent))
		f.requireWrite(sent, f.b+"."+temporary)
		require.Equal(t, map[string][]bson.M{"c": {{"_id": "one"}, {"_id": "two"}}}, f.data(ctx, f.b))
		require.Empty(t, f.data(ctx, x))
		f.owner(f.a)

		// Out of the mapped database: source a.c becomes source y.c, and the
		// drop of source a.c is the drop of target b.c.
		sent, temporary = move("renamed_out", f.a, y)
		require.Equal(t, []wireCommand{
			dropOf(y, temporary), createOf(y, temporary), renameOf(y, temporary, y, "c"), dropOf(f.b, "c"),
		}, schemaCommands(sent))
		f.requireWrite(sent, y+"."+temporary)
		require.Equal(t, map[string][]bson.M{"c": {{"_id": "one"}, {"_id": "two"}}}, f.data(ctx, y))
		require.Empty(t, f.data(ctx, f.b))
	})
}

// Replayed DDL and renames under a mapping: cases 1 and 7.
//
//nolint:tparallel // The cases share one source: see withMappedClusters.
func TestRepl_MappedDDLIntegration(t *testing.T) {
	t.Parallel()

	withMappedClusters(t, func(ctx context.Context, newCase mappedFactory) {
		testMappedDDLReplay(ctx, t, newCase)
		testMappedSyntheticRename(ctx, t, newCase)
		testMappedCrossDatabaseRename(ctx, t, newCase)
	})
}

// Source dropDatabase events under a mapping: cases 2, 5 and 6.
//
//nolint:tparallel // The cases share one source: see withMappedClusters.
func TestRepl_MappedSourceDropIntegration(t *testing.T) {
	t.Parallel()

	withMappedClusters(t, func(ctx context.Context, newCase mappedFactory) {
		testMappedAliasDrops(ctx, t, newCase)
		testMappedReleaseAndReuse(ctx, t, newCase)
		testMappedDropCollsSurvivor(ctx, t, newCase)
	})
}

// Mapping collisions and namespaces too long for the target, met during
// replication: cases 3, 4, 8 and 9.
//
//nolint:tparallel // The cases share one source: see withMappedClusters.
func TestRepl_MappingCollisionIntegration(t *testing.T) {
	t.Parallel()

	withMappedClusters(t, func(ctx context.Context, newCase mappedFactory) {
		testMappedCompetingCreate(ctx, t, newCase)
		testMappedCompetingDML(ctx, t, newCase)
		testMappedNamespaceTooLong(ctx, t, newCase)
		testMappedIndexBuildTooLong(ctx, t, newCase)
	})
}
