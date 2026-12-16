//go:build integration

package repl //nolint:testpackage // Drives the unexported bulk writers and the dispatcher on live servers.

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/sel"
	"github.com/percona/percona-clustersync-mongodb/util"
)

// mappedResolver returns the resolver of a migration that selects source database
// src only and replicates it into dst.
func mappedResolver(t *testing.T) sel.Resolver {
	t.Helper()

	resolver, err := sel.NewResolver([]string{"src.*"}, nil, map[string]string{"src": "dst"})
	require.NoError(t, err)

	return resolver
}

// clusterData is every document of a cluster's user databases, sorted by _id
// and keyed by namespace. An empty collection is listed with no documents.
type clusterData map[string][]bson.M

// readClusterData reads every document of every user database.
func readClusterData(ctx context.Context, t *testing.T, client *mongo.Client) clusterData {
	t.Helper()

	dbs, err := client.ListDatabaseNames(ctx, bson.D{})
	require.NoError(t, err)

	data := clusterData{}

	for _, db := range dbs {
		if db == "admin" || db == "config" || db == "local" {
			continue
		}

		colls, err := client.Database(db).ListCollectionNames(ctx, bson.D{})
		require.NoError(t, err)

		for _, coll := range colls {
			cur, err := client.Database(db).Collection(coll).Find(ctx, bson.D{},
				options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}))
			require.NoError(t, err)

			docs := []bson.M{}
			require.NoError(t, cur.All(ctx, &docs))

			data[db+"."+coll] = docs
		}
	}

	return data
}

// seedCluster inserts the documents of data, keyed by namespace.
func seedCluster(ctx context.Context, t *testing.T, client *mongo.Client, data map[string][]bson.M) {
	t.Helper()

	for name, docs := range data {
		ns, err := catalog.ParseNamespace(name)
		require.NoError(t, err)

		_, err = client.Database(ns.Database).Collection(ns.Collection).InsertMany(ctx, docs)
		require.NoError(t, err)
	}
}

// brokenArray is a document the delta update of brokenUpdate cannot be
// applied to: its array element is null, so the update fails with
// PathNotViable. The source documents have this shape too, so a repaired
// target document makes the next such update fail again.
func brokenArray(id any, from string) bson.M {
	return bson.M{"_id": id, "arr": bson.A{nil}, "from": from}
}

// brokenUpdate is the delta update that fails on a brokenArray document.
func brokenUpdate(id any) *UpdateEvent {
	return &UpdateEvent{
		DocumentKey:       bson.D{{Key: "_id", Value: id}},
		UpdateDescription: UpdateDescription{UpdatedFields: bson.D{{Key: "arr.0.x", Value: 1}}},
	}
}

func insertOf(t *testing.T, doc, key bson.D) *InsertEvent {
	t.Helper()

	raw, err := bson.Marshal(doc)
	require.NoError(t, err)

	return &InsertEvent{DocumentKey: key, FullDocument: raw}
}

// requireTargetAddressing fails if the writer's target client addressed
// anything but database dst: directly, or inside a client-level bulkWrite.
func requireTargetAddressing(t *testing.T, sent []wireCommand) {
	t.Helper()

	writes := 0

	for _, cmd := range sent {
		switch cmd.Name {
		case "bulkWrite":
			writes++

			require.Equal(t, "admin", cmd.Database)
			require.NotEmpty(t, cmd.Namespaces)

			for _, ns := range cmd.Namespaces {
				require.Contains(t, []string{"dst.c", "dst.d", "dst.n"}, ns, "bulkWrite nsInfo")
			}
		case "insert", "update", "delete":
			writes++

			require.Equal(t, "dst", cmd.Database, "%s addressed %v", cmd.Name, cmd.Namespaces)
		}
	}

	require.Positive(t, writes, "no target write was recorded")
}

// requireSourceReads fails unless every repair re-read addressed source
// database src, and the re-reads named exactly the wanted namespaces in order.
func requireSourceReads(t *testing.T, sent []wireCommand, want ...string) {
	t.Helper()

	var reads []string

	for _, cmd := range sent {
		if cmd.Name != "find" {
			continue
		}

		require.Equal(t, "src", cmd.Database, "source re-read addressed %v", cmd.Namespaces)
		reads = append(reads, cmd.Namespaces...)
	}

	// The collection writer applies namespaces concurrently.
	slices.Sort(reads)
	slices.Sort(want)
	require.Equal(t, want, reads)
}

// testMappedWriterRepair drives one real bulk writer, built by the worker's
// factory, under mapping src=dst. The source holds a decoy database named
// like the target database, and the target one named like the source
// database: a writer that confuses the two names reads or writes a decoy.
func testMappedWriterRepair(
	ctx context.Context, t *testing.T, sourceURI, targetURI string, collectionBulk bool,
) {
	t.Helper()

	// Fixtures and inspection use their own clients: the writer's clients
	// record only what the writer sends.
	sourceAdmin := connectReplTestClient(ctx, t, sourceURI, nil)
	targetAdmin := connectReplTestClient(ctx, t, targetURI, nil)

	sourceSent, targetSent := &wireCommands{}, &wireCommands{}
	source := connectReplTestClient(ctx, t, sourceURI, &event.CommandMonitor{Started: sourceSent.started})
	target := connectReplTestClient(ctx, t, targetURI, &event.CommandMonitor{Started: targetSent.started})

	ver, err := mdb.Version(ctx, targetAdmin)
	require.NoError(t, err)

	sourceC1 := brokenArray(int32(1), "source src.c")
	sourceC2 := brokenArray(int32(2), "source src.c")
	sourceD1 := brokenArray(int32(1), "source src.d")

	seedCluster(ctx, t, sourceAdmin, map[string][]bson.M{
		"src.c": {sourceC1, sourceC2},
		"src.d": {sourceD1},
		// Decoys: the names the target collections have, on the source.
		"dst.c": {brokenArray(int32(1), "source decoy"), brokenArray(int32(2), "source decoy")},
		"dst.d": {brokenArray(int32(1), "source decoy")},
	})

	kept := bson.M{"_id": "kept", "keep": true}
	targetSrcC := []bson.M{
		{"_id": int32(1), "from": "target decoy"},
		{"_id": int32(3), "from": "target decoy"},
	}
	targetSrcD := []bson.M{{"_id": int32(1), "from": "target decoy"}}

	seedCluster(ctx, t, targetAdmin, map[string][]bson.M{
		"dst.c": {
			brokenArray(int32(1), "stale target"),
			brokenArray(int32(2), "stale target"),
			{"_id": int32(3), "from": "stale target"},
			kept,
		},
		"dst.d":    {brokenArray(int32(1), "stale target")},
		"dst.kept": {kept},
		// Decoys: the names the source collections have, on the target.
		"src.c": targetSrcC,
		"src.d": targetSrcD,
	})

	sourceBefore := readClusterData(ctx, t, sourceAdmin)

	opts := &Options{}
	opts.applyDefaults()

	w := newWorker(0, opts, source, target, mappedResolver(t), collectionBulk,
		ver.Major() < 8, make(chan error, 1)) //nolint:mnd

	c, d, n := namespace("src", "c"), namespace("src", "d"), namespace("src", "n")
	event3 := bson.D{{Key: "_id", Value: int32(3)}, {Key: "from", Value: "source event"}}

	// Every operation is added under its source namespace. Operations of
	// src.n surround the failing ones, and four fallbacks follow one another:
	// each is retried from the operation after it.
	bw := w.newBulkWriter()
	// The filter matches no document, so the upsert collides on _id and takes
	// the delete+insert fallback.
	bw.Insert(c, insertOf(t, event3, bson.D{{Key: "_id", Value: int32(3)}, {Key: "missing", Value: true}}))
	bw.Update(c, brokenUpdate(int32(1)))
	bw.Insert(n, insertOf(t, bson.D{{Key: "_id", Value: "n1"}}, bson.D{{Key: "_id", Value: "n1"}}))
	bw.Update(d, brokenUpdate(int32(1)))
	bw.Update(c, brokenUpdate(int32(2)))
	bw.Insert(n, insertOf(t, bson.D{{Key: "_id", Value: "n2"}}, bson.D{{Key: "_id", Value: "n2"}}))

	size, err := bw.Do(ctx, target)
	require.NoError(t, err)
	require.Equal(t, 6, size)

	// Each repaired target document equals the source document of its own
	// source namespace, never the decoy read at the target's name.
	wantTarget := clusterData{
		"dst.c": {
			sourceC1,
			sourceC2,
			{"_id": int32(3), "from": "source event"},
			kept,
		},
		"dst.d":    {sourceD1},
		"dst.n":    {{"_id": "n1"}, {"_id": "n2"}},
		"dst.kept": {kept},
		"src.c":    targetSrcC,
		"src.d":    targetSrcD,
	}
	require.Equal(t, wantTarget, readClusterData(ctx, t, targetAdmin))
	require.Equal(t, sourceBefore, readClusterData(ctx, t, sourceAdmin))
	requireSourceReads(t, sourceSent.all(), "src.c", "src.c", "src.d")
	requireTargetAddressing(t, targetSent.all())

	// With the source documents gone the same failures delete the target
	// documents. The source decoys still hold these _id values: a repair
	// that read them would write them to the target instead.
	_, err = sourceAdmin.Database("src").Collection("c").DeleteOne(ctx, bson.D{{Key: "_id", Value: int32(1)}})
	require.NoError(t, err)
	_, err = sourceAdmin.Database("src").Collection("d").DeleteOne(ctx, bson.D{{Key: "_id", Value: int32(1)}})
	require.NoError(t, err)

	sourceBefore = readClusterData(ctx, t, sourceAdmin)
	firstReads := len(sourceSent.all())

	bw = w.newBulkWriter()
	bw.Insert(n, insertOf(t, bson.D{{Key: "_id", Value: "n3"}}, bson.D{{Key: "_id", Value: "n3"}}))
	bw.Update(c, brokenUpdate(int32(1)))
	bw.Update(c, brokenUpdate(int32(2)))
	bw.Update(d, brokenUpdate(int32(1)))
	bw.Insert(n, insertOf(t, bson.D{{Key: "_id", Value: "n4"}}, bson.D{{Key: "_id", Value: "n4"}}))

	size, err = bw.Do(ctx, target)
	require.NoError(t, err)
	require.Equal(t, 5, size)

	// Only the two target documents whose source documents are gone were
	// deleted. Nothing else on the target changed.
	wantTarget["dst.c"] = []bson.M{sourceC2, {"_id": int32(3), "from": "source event"}, kept}
	wantTarget["dst.d"] = []bson.M{}
	wantTarget["dst.n"] = []bson.M{{"_id": "n1"}, {"_id": "n2"}, {"_id": "n3"}, {"_id": "n4"}}
	require.Equal(t, wantTarget, readClusterData(ctx, t, targetAdmin))
	require.Equal(t, sourceBefore, readClusterData(ctx, t, sourceAdmin))
	requireSourceReads(t, sourceSent.all()[firstReads:], "src.c", "src.c", "src.d")
	requireTargetAddressing(t, targetSent.all())
}

// The collection-level writer under a mapping: fallbacks and repairs write the
// resolved target database and re-read the source namespace.
func TestCollectionBulkWrite_MappedRepairIntegration(t *testing.T) {
	t.Parallel()

	runReplIntegrationTest(t, func(ctx context.Context) {
		sourceURI := newReplTestReplicaSet(ctx, t)
		targetURI := newReplTestReplicaSet(ctx, t)

		testMappedWriterRepair(ctx, t, sourceURI, targetURI, true)
	})
}

// The client-level writer under a mapping. It needs a target with client bulk
// write (MongoDB 8.0+).
func TestClientBulkWrite_MappedRepairIntegration(t *testing.T) {
	t.Parallel()

	runReplIntegrationTest(t, func(ctx context.Context) {
		targetURI := newReplTestReplicaSet(ctx, t)

		ver, err := mdb.Version(ctx, connectReplTestClient(ctx, t, targetURI, nil))
		require.NoError(t, err)

		if !mdb.Support(ver).ClientBulkWrite() {
			t.Skipf("the client bulk writer needs a target with client bulk write (MongoDB 8.0+); target is %s",
				ver.String())
		}

		sourceURI := newReplTestReplicaSet(ctx, t)

		testMappedWriterRepair(ctx, t, sourceURI, targetURI, false)
	})
}

// mappedRecoveryFixture is a migration restored with the claim on target
// database dst for source database src, under mapping src=dst.
type mappedRecoveryFixture struct {
	t                         *testing.T
	sourceAdmin, targetAdmin  *mongo.Client
	source, target            *mongo.Client
	ver                       mdb.ServerVersion
	cat                       *catalog.Catalog
	sent                      *wireCommands
	sourceDecoy, targetDecoys []bson.M
}

func newMappedRecoveryFixture(
	ctx context.Context, t *testing.T, sourceURI, targetURI string,
) *mappedRecoveryFixture {
	t.Helper()

	f := &mappedRecoveryFixture{
		t:           t,
		sourceAdmin: connectReplTestClient(ctx, t, sourceURI, nil),
		targetAdmin: connectReplTestClient(ctx, t, targetURI, nil),
		source:      connectReplTestClient(ctx, t, sourceURI, nil),
		sent:        &wireCommands{},
		sourceDecoy: []bson.M{{"_id": "applied", "from": "source decoy"}},
		targetDecoys: []bson.M{
			{"_id": "applied", "from": "target decoy"},
		},
	}
	f.target = connectReplTestClient(ctx, t, targetURI, &event.CommandMonitor{Started: f.sent.started})

	var err error

	f.ver, err = mdb.Version(ctx, f.targetAdmin)
	require.NoError(t, err)

	for _, client := range []*mongo.Client{f.sourceAdmin, f.targetAdmin} {
		require.NoError(t, client.Database("src").Drop(ctx))
		require.NoError(t, client.Database("dst").Drop(ctx))
	}

	// The source database named like the target database is not selected, and
	// the target database named like the source database is not the
	// migration's.
	seedCluster(ctx, t, f.sourceAdmin, map[string][]bson.M{"dst.c": f.sourceDecoy})
	seedCluster(ctx, t, f.targetAdmin, map[string][]bson.M{"src.c": f.targetDecoys})
	// Both collections exist before change replication starts, so the only
	// event to replay is the insert: no create event recreates the target
	// collection. The catalog creates the target one below.
	require.NoError(t, f.sourceAdmin.Database("src").CreateCollection(ctx, "c"))

	f.cat = catalog.NewCatalog(f.source, f.target, f.ver, catalog.CollisionFailDatabases, mappedResolver(t))
	require.NoError(t, f.cat.Recover(&catalog.Checkpoint{TargetDatabases: map[string]string{"dst": "src"}}))
	require.Equal(t, map[string]struct{}{"src": {}}, f.cat.RecordedDatabases())

	// The catalog holds src.c the way the clone copied it: as dst.c on the
	// target, under its source UUID. Without the entry the insert is an event
	// of a collection the migration never created or copied, and failDbs
	// stops on it. The create goes through the migration's target client, so
	// the record of what the migration sent starts with it: it addresses dst
	// and checks no database.
	require.NoError(t, f.cat.CreateCollection(ctx, "src", "c", &catalog.CreateCollectionOptions{}))
	spec, err := mdb.GetCollectionSpec(ctx, f.sourceAdmin, "src", "c")
	require.NoError(t, err)
	f.cat.SetCollectionUUID(ctx, "src", "c", spec.UUID)

	return f
}

func (f *mappedRecoveryFixture) repl() *Repl {
	return NewRepl(f.source, f.target, f.cat, mappedResolver(f.t), &Options{}, f.ver, false, false)
}

// anchor returns a source cluster time before every event the test makes.
func (f *mappedRecoveryFixture) anchor(ctx context.Context) bson.Timestamp {
	f.t.Helper()

	ts, err := mdb.AdvanceClusterTime(ctx, f.sourceAdmin)
	require.NoError(f.t, err)

	return ts
}

// applied inserts a document into source src.c and waits until the target
// stream shows it in dst.c, then pauses change replication and checks what it
// sent.
func (f *mappedRecoveryFixture) applied(parent context.Context, r *Repl) {
	f.t.Helper()

	doc := bson.M{"_id": "applied", "from": "source src.c"}

	require.NoError(f.t, util.CtxWithTimeout(parent, 30*time.Second, func(ctx context.Context) error {
		stream, err := f.targetAdmin.Database("dst").Collection("c").Watch(ctx,
			mongo.Pipeline{{{Key: "$match", Value: bson.D{{Key: "fullDocument._id", Value: "applied"}}}}})
		require.NoError(f.t, err)

		defer func() { require.NoError(f.t, stream.Close(parent)) }()

		_, err = f.sourceAdmin.Database("src").Collection("c").InsertOne(ctx, doc)
		require.NoError(f.t, err)
		require.True(f.t, stream.Next(ctx), "insert not replicated: stream=%v repl=%v", stream.Err(), r.Status().Err)

		return nil
	}))

	require.NoError(f.t, r.Pause(parent))
	awaitSignal(parent, f.t, r.Done(), "change replication did not pause")
	require.NoError(f.t, r.Status().Err)

	// The insert for src.c is in dst.c; the target database named like the
	// source database still holds only its decoy.
	require.Equal(f.t, clusterData{
		"dst.c": {doc},
		"src.c": f.targetDecoys,
	}, readClusterData(parent, f.t, f.targetAdmin))

	sent := f.sent.all()
	writes := 0

	for _, cmd := range sent {
		// The claim says src uses dst: the database is not acquired again.
		require.NotEqual(f.t, "listDatabases", cmd.Name, "the claimed database was checked again")
		require.NotEqual(f.t, "src", cmd.Database, "%s addressed target database src", cmd.Name)

		switch cmd.Name {
		case "bulkWrite":
			writes++

			// The command goes to admin; the payload names the collection.
			require.Equal(f.t, []string{"dst.c"}, cmd.Namespaces, "bulkWrite nsInfo")
		case "insert", "update", "delete":
			writes++

			require.Equal(f.t, []string{"dst.c"}, cmd.Namespaces, cmd.Name)
		}
	}

	require.Positive(f.t, writes, "no target write was recorded")

	if mdb.Support(f.ver).ClientBulkWrite() {
		require.True(f.t, slices.ContainsFunc(sent, func(cmd wireCommand) bool { return cmd.Name == "bulkWrite" }),
			"the client bulk writer was not used")
	}
}

// A migration restored with the claim {dst: src} applies an insert for src.c
// into dst.c without acquiring the database again, whether change
// replication starts or resumes.
//
//nolint:paralleltest // One source/target container pair shared by serial subtests.
func TestRepl_MappedRecoveryIntegration(t *testing.T) {
	runReplIntegrationTest(t, func(ctx context.Context) {
		sourceURI := newReplTestReplicaSet(ctx, t)
		targetURI := newReplTestReplicaSet(ctx, t)

		t.Run("start", func(t *testing.T) {
			f := newMappedRecoveryFixture(ctx, t, sourceURI, targetURI)
			r := f.repl()

			runCtx, cancel := context.WithCancel(ctx)
			t.Cleanup(func() {
				cancel()
				awaitSignal(ctx, t, r.Done(), "change replication cleanup did not finish")
			})

			require.NoError(t, r.Start(runCtx, f.anchor(ctx), bson.Timestamp{}))
			f.applied(ctx, r)
		})

		t.Run("resume", func(t *testing.T) {
			f := newMappedRecoveryFixture(ctx, t, sourceURI, targetURI)
			r := f.repl()

			cp := collisionResumeCheckpoint(f.anchor(ctx))
			// Resume keeps the writer the checkpoint names.
			cp.UseClientBulkWrite = mdb.Support(f.ver).ClientBulkWrite()
			require.NoError(t, r.Recover(ctx, cp))

			runCtx, cancel := context.WithCancel(ctx)
			t.Cleanup(func() {
				cancel()
				awaitSignal(ctx, t, r.Done(), "resumed change replication did not stop")
			})

			require.NoError(t, r.Resume(runCtx, bson.Timestamp{}))
			f.applied(ctx, r)
		})
	})
}
