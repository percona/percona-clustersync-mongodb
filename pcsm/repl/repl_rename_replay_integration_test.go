//go:build integration

package repl //nolint:testpackage // Exercises the real dispatcher and catalog together.

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

const renameReplayPreDocs = 5

// How the documents written before the rename reached the target.
const (
	// renameReplayCloned copies them the way the clone does: the
	// catalog holds db.a with its source UUID and the stream starts after them.
	renameReplayCloned = "cloned"
	// renameReplayReplicated replicates them, then a later DDL advances the
	// resume point past them, as steady-state change replication does.
	renameReplayReplicated = "replicated"
)

// Which acknowledged checkpoint the crashed migration restores.
const (
	// renameReplayPending is the save taken right before the rename was
	// sent: the crash lands between the rename and its own save.
	renameReplayPending = "pending"
	// renameReplayLatest is the newest save: the crash lands after the
	// rename's own save.
	renameReplayLatest = "latest"
)

type renameReplayShape struct {
	name               string
	history            string
	insertBeforeRename bool
	// first makes the rename the first event of the stream: its pending save
	// has no token before it and resumes at the resume point.
	first bool
}

// TestRepl_ReplayRenameAfterRestore_KeepsDestinationData crashes a migration
// after it applied a source insert into db.a and a rename of db.a to db.b,
// and restores it from a checkpoint the migration actually saved. Before the
// fix the restored stream reopened at an older resume point, replayed the
// insert into a new db.a and the rename then replaced the complete db.b with
// it.
//
// The rename is saved as pending before it is sent, after the token of the
// event before it. Restoring that save replays only the rename, which finds
// the target already reflecting it; restoring the rename's own save replays
// nothing. Either way db.b keeps every document and db.a is not resurrected.
//
//nolint:paralleltest // One source/target container pair shared by serial subtests.
func TestRepl_ReplayRenameAfterRestore_KeepsDestinationData(t *testing.T) {
	runReplIntegrationTest(t, func(ctx context.Context) {
		source := connectReplTestClient(ctx, t, newReplTestReplicaSet(ctx, t), nil)
		targetURI := newReplTestReplicaSet(ctx, t)
		ver, err := mdb.Version(ctx, source)
		require.NoError(t, err)

		shapes := []renameReplayShape{
			{name: "insert_then_rename", history: renameReplayCloned, insertBeforeRename: true},
			{name: "insert_then_rename_replicated", history: renameReplayReplicated, insertBeforeRename: true},
			{name: "rename_only", history: renameReplayCloned},
			{name: "rename_first_in_stream", history: renameReplayCloned, first: true},
		}

		sequence := 0
		for _, resolution := range []catalog.CollisionResolution{
			catalog.CollisionFailDatabases, catalog.CollisionFailCollections,
			catalog.CollisionDropDatabases, catalog.CollisionDropCollections,
		} {
			for _, shape := range shapes {
				for _, crash := range []string{renameReplayPending, renameReplayLatest} {
					t.Run(fmt.Sprintf("%s/%s/%s", resolution, shape.name, crash), func(t *testing.T) {
						sequence++
						db := fmt.Sprintf("rename_replay_%d", sequence)
						commands := &collisionCommands{}
						target := connectReplTestClient(ctx, t, targetURI, commands.monitor())
						testRenameReplay(ctx, t, &collisionFixture{
							t: t, source: source, target: target,
							cat: catalog.NewCatalog(source, target, ver, resolution, sel.Resolver{}), ver: ver,
							db: db, control: db + "_control", commands: commands,
							snapshots: &snapshotLog{},
						}, shape, crash)
					})
				}
			}
		}
	})
}

func testRenameReplay(
	ctx context.Context, t *testing.T, f *collisionFixture, shape renameReplayShape, crash string,
) {
	t.Helper()

	// Given: db.a on the target with N documents.
	f.record(ctx)
	f.copyMarker(ctx)

	start := f.anchor(ctx)
	want := make([]string, 0, renameReplayPreDocs+1)
	for i := range renameReplayPreDocs {
		id := fmt.Sprintf("pre_%d", i)
		f.insert(ctx, f.source, f.db, "a", id)
		want = append(want, id)
	}
	afterPre := f.anchor(ctx)
	if shape.history == renameReplayCloned {
		require.NoError(t, f.cat.CreateCollection(ctx, f.db, "a", &catalog.CreateCollectionOptions{}))
		spec, err := mdb.GetCollectionSpec(ctx, f.source, f.db, "a")
		require.NoError(t, err)
		f.cat.SetCollectionUUID(ctx, f.db, "a", spec.UUID)
		for _, id := range want {
			f.insert(ctx, f.target, f.db, "a", id)
		}
		start = afterPre
	}
	f.start(ctx, start, bson.Timestamp{}, f.db+".*")
	if shape.history == renameReplayReplicated {
		// A DDL applies behind a barrier and moves the resume
		// point to its own time; idle workers no longer pin it.
		require.NoError(t, f.source.Database(f.db).CreateCollection(ctx, "other"))
	}
	if !shape.first {
		f.marker(ctx, "baseline")
	}

	// The live migration applies the insert (optional) and the rename.
	if shape.insertBeforeRename {
		f.insert(ctx, f.source, f.db, "a", "post")
		want = append(want, "post")
		slices.Sort(want)
	}
	f.rename(ctx, f.db, "a", f.db, "b")
	f.marker(ctx, "applied")
	f.pause(ctx)
	require.Equal(t, want, renameReplayIDs(ctx, t, f.source, f.db, "b"))
	require.Equal(t, want, renameReplayIDs(ctx, t, f.target, f.db, "b"),
		"pre-crash target db.b must match source")
	require.NotContains(t, renameReplayCollections(ctx, t, f.target, f.db), "a",
		"pre-crash target must not hold db.a")

	saved := renameReplaySave(t, f, shape, crash, start)

	// When: the process crashes and a fresh catalog and repl
	// restore from the acknowledged checkpoint.
	f.restore(ctx, saved.cat, saved.repl, f.db+".*")
	f.marker(ctx, "restored")
	f.pause(ctx)

	// Then
	assert.Equal(t, want, renameReplayIDs(ctx, t, f.target, f.db, "b"),
		"target db.b after restore (replay sent %d renameCollection, %d insert)",
		f.commands.count("admin", "renameCollection"), f.commands.count(f.db, "insert"))
	assert.NotContains(t, renameReplayCollections(ctx, t, f.target, f.db), "a",
		"target db.a after restore")
	assert.Zero(t, f.commands.count("admin", "renameCollection"),
		"the replayed rename is already reflected and sends nothing")
	assert.Zero(t, f.commands.count(f.db, "insert"), "nothing before the rename is replayed")
	require.NoError(t, f.r.Status().Err)
	uuid, ok := f.cat.CollectionUUID(f.db, "b")
	require.True(t, ok, "the catalog follows the rename")
	require.NotNil(t, uuid)
	assert.False(t, f.cat.CollectionExists(f.db, "a"))
}

func renameReplayIDs(ctx context.Context, t *testing.T, client *mongo.Client, db, coll string) []string {
	t.Helper()
	cur, err := client.Database(db).Collection(coll).Find(ctx, bson.D{})
	require.NoError(t, err)
	var docs []struct {
		ID string `bson:"_id"`
	}
	require.NoError(t, cur.All(ctx, &docs))
	ids := make([]string, 0, len(docs))
	for _, d := range docs {
		ids = append(ids, d.ID)
	}
	slices.Sort(ids)

	return ids
}

func renameReplayCollections(ctx context.Context, t *testing.T, client *mongo.Client, db string) []string {
	t.Helper()
	names, err := client.Database(db).ListCollectionNames(ctx, bson.D{})
	require.NoError(t, err)
	slices.Sort(names)

	return names
}

// renameReplaySave returns the checkpoint the migration restores after crash.
// start is where its change replication began.
func renameReplaySave(
	t *testing.T, f *collisionFixture, shape renameReplayShape, crash string, start bson.Timestamp,
) savedRun {
	t.Helper()

	isRename := func(s savedRun) bool {
		p := s.repl.PendingDDL

		return p != nil && p.Op == Rename && p.DB == f.db && p.Coll == "a"
	}
	saved, ok := f.snapshots.last(isRename)
	require.True(t, ok, "the rename was never saved as pending")
	require.Len(t, saved.repl.PendingDDL.Pre, 2)
	require.True(t, saved.repl.PendingDDL.Pre[0].State.Exists, "pre-state holds db.a")
	require.False(t, saved.repl.PendingDDL.Pre[1].State.Exists, "pre-state has no db.b")
	if crash == renameReplayLatest {
		saved, ok = f.snapshots.last(func(savedRun) bool { return true })
		require.True(t, ok)
		require.Nil(t, saved.repl.PendingDDL, "the rename's own save follows its pending one")
	}
	if shape.first && crash == renameReplayPending {
		require.Nil(t, saved.repl.ResumeToken, "no event precedes the rename")
		require.Equal(t, start, saved.repl.ResumePoint,
			"the resume point reopens the stream at the rename")
	} else {
		require.NotNil(t, saved.repl.ResumeToken, "a save around a DDL holds a resume token")
	}

	return saved
}
