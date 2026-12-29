//go:build integration

package clone_test

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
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

// TestClone_SourceRollsBackDDL drops or renames a collection where its copy
// meets it, then takes that back, as a source failover does with a DDL the
// secondaries never got (PCSM-408). No change event tells of either, so the
// clone must copy the whole collection itself. It takes a collection for gone,
// or for renamed, only when a lookup says so before and after a wait that makes
// the DDL final.
//
// One node can't roll back. The test puts a dropped collection back under its
// UUID once the clone sends that wait, where a real rollback would end.
//
//nolint:paralleltest // Drives the shared containers with a command monitor.
func TestClone_SourceRollsBackDDL(t *testing.T) {
	require.NoError(t, util.CtxWithTimeout(t.Context(), 2*time.Minute, func(ctx context.Context) error {
		admin := connect(ctx, t, sourceURI)
		defer func() { _ = admin.Disconnect(ctx) }()

		target := connect(ctx, t, targetURI)
		defer func() { _ = target.Disconnect(ctx) }()

		sourceVer, versionErr := mdb.Version(ctx, admin)
		require.NoError(t, versionErr)

		for _, tc := range []struct {
			name    string
			readers int // of one collection's documents; 0 is the default
			steps   []sourceStep
		}{
			{name: "drop before the options are read", steps: []sourceStep{
				{before: readsOptionsOf("a"), do: drop("a")},
				{before: waitsForOpenWrites, do: restore("a")},
			}},
			// The rollback ends before the clone reads the documents, which it
			// then finds: nothing but the missing indexes tells of the drop.
			{name: "drop before the indexes are read", steps: []sourceStep{
				{before: readsA("listIndexes"), do: drop("a")},
				{before: either(waitsForOpenWrites, readsA("aggregate")), do: restore("a")},
			}},
			// The driver lists no indexes for a missing collection, so it is
			// listed twice. The second time finds those of another collection.
			{name: "another collection takes the name between two index listings", steps: []sourceStep{
				{before: readsA("listIndexes"), do: rename("a", "b")},
				{before: readsA("listIndexes"), do: func(ctx context.Context, src *rollbackSource) error {
					return src.db.CreateCollection(ctx, "a")
				}},
				{
					before: either(looksUpUUID, readsA("aggregate")),
					do: func(ctx context.Context, src *rollbackSource) error {
						return errors.Join(drop("a")(ctx, src), rename("b", "a")(ctx, src))
					},
				},
			}},
			// Clients of the old name go on with the view.
			{name: "rename before the indexes are read, a view takes the name", steps: []sourceStep{
				{before: readsA("listIndexes"), do: func(ctx context.Context, src *rollbackSource) error {
					return errors.Join(rename("a", "b")(ctx, src), src.db.CreateView(ctx, "a", "b", mongo.Pipeline{}))
				}},
				{before: looksUpUUID, do: drop("a")},
			}},
			{name: "drop before the documents are read", steps: []sourceStep{
				{before: readsA("listIndexes")},
				{before: readsA("aggregate"), do: drop("a")},
				{before: waitsForOpenWrites, do: restore("a")},
			}},
			// The read finds no document, as in an empty collection.
			{name: "drop before the first document is read", steps: []sourceStep{
				{before: readsDocuments, do: drop("a")},
				{before: waitsForOpenWrites, do: restore("a")},
			}},
			// Two ordinary renames. The lookup finds the name right again.
			{name: "rename before the first document is read, back before the lookup", steps: []sourceStep{
				{before: readsDocuments, do: rename("a", "b")},
				{before: looksUpUUID, do: rename("b", "a")},
			}},
			{name: "drop before the first document is read, back before the lookup", steps: []sourceStep{
				{before: readsDocuments, do: drop("a")},
				{before: looksUpUUID, do: restore("a")},
			}},
			{name: "rename between two reads, back before the lookup", readers: 2, steps: []sourceStep{
				{before: readsDocuments},
				{before: readsDocuments},
				{before: readsDocuments, do: rename("a", "b")},
				{before: looksUpUUID, do: rename("b", "a")},
			}},
			{name: "another collection has the name for one read", steps: []sourceStep{
				{before: readsDocuments, do: func(ctx context.Context, src *rollbackSource) error {
					err := errors.Join(rename("a", "b")(ctx, src), src.db.CreateCollection(ctx, "a"))
					if err != nil {
						return err
					}
					_, err = src.db.Collection("a").InsertOne(ctx, bson.D{{"_id", 1}})

					return errors.Wrap(err, "insert")
				}},
				{before: looksUpUUID, do: func(ctx context.Context, src *rollbackSource) error {
					return errors.Join(drop("a")(ctx, src), rename("b", "a")(ctx, src))
				}},
			}},
			{name: "drop while the documents are read", steps: []sourceStep{
				{before: getMoreOf("a"), do: drop("a")},
				{before: waitsForOpenWrites, do: restore("a")},
			}},
			// The copy has a part of the collection by then, and no read meets the
			// drop: the next one finds the name without a collection.
			{name: "drop between two reads", readers: 2, steps: []sourceStep{
				{before: readsDocumentsAfterInsert(t, target, "a"), do: drop("a")},
			}},
			{name: "drop while two readers read the documents", readers: 2, steps: []sourceStep{
				{before: getMoreBesideReader(t, target, "a"), do: drop("a")},
				{before: waitsForOpenWrites, do: restore("a")},
			}},
			// The copy met the rename, so only the lookup meets the drop.
			{name: "drop after a rename, before the first lookup", steps: []sourceStep{
				{before: readsOptionsOf("a"), do: rename("a", "b")},
				{before: looksUpUUID, do: drop("b")},
				{before: waitsForOpenWrites, do: restore("b")},
			}},
			{name: "drop after a rename, before the second lookup", steps: []sourceStep{
				{before: readsOptionsOf("a"), do: rename("a", "b")},
				{before: looksUpUUID},
				{before: looksUpUUID, do: drop("b")},
				{before: waitsForOpenWrites, do: restore("b")},
			}},
			{name: "rename before the options are read", steps: []sourceStep{
				{before: readsOptionsOf("a"), do: rename("a", "b")},
				{before: looksUpUUID},
				{before: waitsForOpenWrites, do: rename("b", "a")},
			}},
			{name: "rename while the documents are read", steps: []sourceStep{
				{before: getMoreOf("a"), do: rename("a", "b")},
				{before: looksUpUUID, do: rename("b", "a")},
			}},
			// Outside the scope the collection is not copied under its new name.
			{name: "rename out of scope before the options are read", steps: []sourceStep{
				{before: readsOptionsOf("a"), do: rename("a", "out")},
				{before: looksUpUUID},
				{before: waitsForOpenWrites, do: rename("out", "a")},
			}},
			{name: "rename out of scope after the copy", steps: []sourceStep{
				{before: looksUpUUID, do: rename("a", "out")},
				{before: waitsForOpenWrites, do: rename("out", "a")},
			}},
			// The view must not pass for the collection, whose name is right again
			// by the time it is looked up.
			{name: "rename before the options are read, a view takes the name", steps: []sourceStep{
				{before: readsOptionsOf("a"), do: func(ctx context.Context, src *rollbackSource) error {
					return errors.Join(rename("a", "b")(ctx, src), src.db.CreateView(ctx, "a", "b", mongo.Pipeline{}))
				}},
				{before: looksUpUUID, do: func(ctx context.Context, src *rollbackSource) error {
					return errors.Join(drop("a")(ctx, src), rename("b", "a")(ctx, src))
				}},
			}},
			{name: "drop of a view", steps: []sourceStep{
				{before: readsOptionsOf("v"), do: drop("v")},
				{before: waitsForOpenWrites, do: func(ctx context.Context, src *rollbackSource) error {
					return src.db.CreateView(ctx, "v", "a", mongo.Pipeline{})
				}},
			}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				src := &rollbackSource{db: admin.Database(uniqueDB("rollback")), mixedIDs: tc.readers > 1}
				dropAfter(t, []*mongo.Client{admin, target}, src.db.Name()) //nolint:contextcheck // Cleanup outlives ctx.

				require.NoError(t, src.seed(ctx, "a"))
				require.NoError(t, src.db.CreateView(ctx, "v", "a", mongo.Pipeline{}))
				spec, err := mdb.GetCollectionSpec(ctx, admin, src.db.Name(), "a")
				require.NoError(t, err)
				src.uuid = spec.UUID

				monitor, taken := src.takeSteps(ctx, t, tc.steps)
				source := connectWithMonitor(ctx, t, sourceURI, monitor)
				defer func() { _ = source.Disconnect(ctx) }()

				c := clone.NewClone(source, target,
					catalog.NewCatalog(source, target, sourceVer, catalog.CollisionFailDatabases, sel.Resolver{}),
					includeResolver(t, src.db.Name()+".a", src.db.Name()+".b", src.db.Name()+".v"),
					&clone.Options{Parallelism: 1, ReadWorkers: tc.readers}, false)
				require.NoError(t, c.Start(ctx))
				awaitClone(ctx, t, c.Done(), "clone did not finish")
				status := c.Status()
				require.NoError(t, status.Err)
				assert.Len(t, tc.steps, taken(), "the clone finished before every step was taken")

				userColls := bson.D{{"name", bson.D{{"$ne", "system.views"}}}}
				names, err := src.db.ListCollectionNames(ctx, userColls)
				require.NoError(t, err)
				copied, err := target.Database(src.db.Name()).ListCollectionNames(ctx, userColls)
				require.NoError(t, err)
				assert.ElementsMatch(t, names, copied)
				assert.Contains(t, copied, "v")
				for _, name := range copied {
					if name == "v" {
						continue
					}
					coll := target.Database(src.db.Name()).Collection(name)
					assert.Equal(t, countDocs(ctx, t, src.db.Collection(name)), countDocs(ctx, t, coll))
					assert.Contains(t, indexKeys(ctx, t, coll), "x_1")
				}
				assert.Equal(t, status.EstimatedTotalSizeBytes, status.CopiedSizeBytes, "a removed copy still counts")
			})
		}

		return nil
	}))
}

// TestClone_ShardKeyOfItsOwn has another, sharded collection under a's name when
// the clone reads the sharding of a, as two renames can leave it for a moment. A
// unique key of it on the target would refuse documents of a as duplicates, which
// counts as copied before (PCSM-408).
//
// Neither side is sharded here. The entry in config.collections stands for the
// other collection, and the target refuses to shard anything.
//
//nolint:paralleltest // Writes to the shared source's config database.
func TestClone_ShardKeyOfItsOwn(t *testing.T) {
	require.NoError(t, util.CtxWithTimeout(t.Context(), time.Minute, func(ctx context.Context) error {
		source := connect(ctx, t, sourceURI)
		t.Cleanup(func() { _ = source.Disconnect(context.Background()) }) //nolint:contextcheck // Outlives ctx.

		target := connect(ctx, t, targetURI)
		t.Cleanup(func() { _ = target.Disconnect(context.Background()) }) //nolint:contextcheck // Outlives ctx.

		sourceVer, err := mdb.Version(ctx, source)
		require.NoError(t, err)

		db := uniqueDB("shardkey")
		dropAfter(t, []*mongo.Client{source, target}, db) //nolint:contextcheck // Cleanup outlives ctx.
		seedPadded(ctx, t, source.Database(db).Collection("a"), 10, 64)

		sharded := source.Database("config").Collection("collections")
		other := bson.NewObjectID()
		_, err = sharded.InsertOne(ctx, bson.D{
			{"_id", db + ".a"},
			{"uuid", bson.Binary{Subtype: bson.TypeBinaryUUID, Data: append(other[:], 0, 0, 0, 0)}},
			{"key", bson.D{{"k", 1}}},
			{"unique", true},
		})
		require.NoError(t, err)
		defer func() { _, _ = sharded.DeleteOne(ctx, bson.D{{"_id", db + ".a"}}) }()

		c := clone.NewClone(source, target,
			catalog.NewCatalog(source, target, sourceVer, catalog.CollisionFailDatabases, sel.Resolver{}),
			includeResolver(t, db+".*"), &clone.Options{}, true)
		require.NoError(t, c.Start(ctx))
		awaitClone(ctx, t, c.Done(), "clone did not finish")
		require.NoError(t, c.Status().Err)
		assert.Equal(t, int64(10), countDocs(ctx, t, target.Database(db).Collection("a")))

		return nil
	}))
}

// TestClone_VacatedCopySurvives copies a's collection and then lets another
// task need the name it was copied under. The copy is the only one there will
// be, so it must follow its collection to the name that has now (PCSM-408).
//
//nolint:paralleltest // Drives the shared containers with a command monitor.
func TestClone_VacatedCopySurvives(t *testing.T) {
	// p's task follows its collection to a, whose copy is of b by then.
	takeNameOfCopy := sourceStep{before: readsOptionsOf("p"), do: func(ctx context.Context, src *rollbackSource) error {
		return errors.Join(rename("a", "b")(ctx, src), rename("p", "a")(ctx, src))
	}}
	// a's collection is copied as v and moves on, and v is a view again for the
	// view's own task.
	viewIsBack := []sourceStep{
		{before: readsOptionsOf("a"), do: func(ctx context.Context, src *rollbackSource) error {
			return errors.Join(drop("v")(ctx, src), rename("a", "v")(ctx, src))
		}},
		{before: readsOptionsOf("v")},
		{before: readsOptionsOf("v"), do: func(ctx context.Context, src *rollbackSource) error {
			return errors.Join(rename("v", "b")(ctx, src), src.db.CreateView(ctx, "v", "base", mongo.Pipeline{}))
		}},
	}

	require.NoError(t, util.CtxWithTimeout(t.Context(), 2*time.Minute, func(ctx context.Context) error {
		admin := connect(ctx, t, sourceURI)
		defer func() { _ = admin.Disconnect(ctx) }()

		target := connect(ctx, t, targetURI)
		defer func() { _ = target.Disconnect(ctx) }()

		sourceVer, versionErr := mdb.Version(ctx, admin)
		require.NoError(t, versionErr)

		for _, tc := range []struct {
			name  string
			steps []sourceStep
			want  map[string]int64 // documents by collection
		}{
			{"its collection was renamed", []sourceStep{takeNameOfCopy}, map[string]int64{"a": 10, "b": 20, "base": 0}},
			{
				"its collection was dropped",
				[]sourceStep{takeNameOfCopy, {before: vacates("a"), do: drop("b")}},
				map[string]int64{"a": 10, "base": 0},
			},
			{
				"the source rolls back the drop",
				[]sourceStep{
					takeNameOfCopy,
					{before: vacates("a"), do: drop("b")},
					{before: either(waitsForOpenWrites, readsA("listIndexes")), do: restore("b")},
				},
				map[string]int64{"a": 10, "b": 20, "base": 0},
			},
			{"for a view", viewIsBack, map[string]int64{"b": 20, "base": 0, "p": 10}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				src := &rollbackSource{db: admin.Database(uniqueDB("vacate"))}
				dropAfter(t, []*mongo.Client{admin, target}, src.db.Name()) //nolint:contextcheck // Cleanup outlives ctx.

				require.NoError(t, src.seed(ctx, "a"))
				seedPadded(ctx, t, src.db.Collection("p"), 10, 64)
				require.NoError(t, src.db.CreateCollection(ctx, "base"))
				require.NoError(t, src.db.CreateView(ctx, "v", "base", mongo.Pipeline{}))
				spec, err := mdb.GetCollectionSpec(ctx, admin, src.db.Name(), "a")
				require.NoError(t, err)
				src.uuid = spec.UUID

				monitor, taken := src.takeSteps(ctx, t, tc.steps)
				source := connectWithMonitor(ctx, t, sourceURI, monitor)
				defer func() { _ = source.Disconnect(ctx) }()

				c := clone.NewClone(source, target,
					catalog.NewCatalog(source, target, sourceVer, catalog.CollisionFailDatabases, sel.Resolver{}),
					includeResolver(t, src.db.Name()+".*"), &clone.Options{Parallelism: 1}, false)
				require.NoError(t, c.Start(ctx))
				awaitClone(ctx, t, c.Done(), "clone did not finish")
				require.NoError(t, c.Status().Err)
				assert.Len(t, tc.steps, taken(), "the clone finished before every step was taken")

				copied := map[string]int64{}
				names, err := target.Database(src.db.Name()).ListCollectionNames(ctx, bson.D{{"type", "collection"}})
				require.NoError(t, err)
				for _, name := range names {
					if name != "system.views" {
						copied[name] = countDocs(ctx, t, target.Database(src.db.Name()).Collection(name))
					}
				}
				assert.Equal(t, tc.want, copied)
			})
		}

		return nil
	}))
}

// sourceStep changes the source right before the clone sends a command.
type sourceStep struct {
	before commandMatcher
	do     sourceChange
}

type sourceChange func(ctx context.Context, src *rollbackSource) error

// rollbackSource is the source database of a rollback test.
type rollbackSource struct {
	db   *mongo.Database
	uuid *bson.Binary // of the collection the steps are about
	// mixedIDs makes the clone read the collection in several segments, one for
	// each type of _id.
	mixedIDs bool
}

// takeSteps returns a monitor that takes steps in order, and a func that
// reports how many it took.
func (s *rollbackSource) takeSteps(
	ctx context.Context, t *testing.T, steps []sourceStep,
) (*event.CommandMonitor, func() int) {
	t.Helper()

	var (
		lock sync.Mutex
		done int
	)
	taken := func() int {
		lock.Lock()
		defer lock.Unlock()

		return done
	}

	return &event.CommandMonitor{
		Started: func(cmdCtx context.Context, cmd *event.CommandStartedEvent) {
			n := taken()
			// Not under the lock: a matcher can wait for another command.
			if n == len(steps) || !steps[n].before(cmdCtx, cmd) {
				return
			}

			lock.Lock()
			defer lock.Unlock()
			if n != done {
				return
			}
			if do := steps[n].do; do != nil {
				assert.NoError(t, do(ctx, s))
			}
			done++
		},
	}, taken
}

// seed gives coll an index and documents, more than one 16 MB cursor batch for
// each type of _id.
func (s *rollbackSource) seed(ctx context.Context, coll string) error {
	_, err := s.db.Collection(coll).Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{"x", 1}}})
	if err != nil {
		return errors.Wrap(err, "create index")
	}

	docs := make([]any, 0, 60)
	for i := range 20 {
		pad := bson.E{"pad", strings.Repeat("x", 1<<20)}
		docs = append(docs, bson.D{{"_id", i}, pad})
		if s.mixedIDs {
			docs = append(docs, bson.D{{"_id", strconv.Itoa(i)}, pad}, bson.D{{"_id", bson.NewObjectID()}, pad})
		}
	}
	_, err = s.db.Collection(coll).InsertMany(ctx, docs)

	return errors.Wrap(err, "insert documents")
}

func drop(coll string) sourceChange {
	return func(ctx context.Context, src *rollbackSource) error {
		return errors.Wrap(src.db.Collection(coll).Drop(ctx), "drop")
	}
}

func rename(from, to string) sourceChange {
	return func(ctx context.Context, src *rollbackSource) error {
		return errors.Wrap(src.db.Client().Database("admin").RunCommand(ctx, bson.D{
			{"renameCollection", src.db.Name() + "." + from}, {"to", src.db.Name() + "." + to},
		}).Err(), "rename")
	}
}

// restore puts the dropped collection coll back under its UUID.
func restore(coll string) sourceChange {
	return func(ctx context.Context, src *rollbackSource) error {
		err := src.db.Client().Database("admin").RunCommand(ctx, bson.D{{"applyOps", bson.A{bson.D{
			{"op", "c"}, {"ns", src.db.Name() + ".$cmd"}, {"ui", src.uuid}, {"o", bson.D{{"create", coll}}},
		}}}}).Err()
		if err != nil {
			return errors.Wrap(err, "create under the old UUID")
		}

		return src.seed(ctx, coll)
	}
}

// commandMatcher reports whether cmd, sent with ctx, is the one a test acts on.
type commandMatcher func(ctx context.Context, cmd *event.CommandStartedEvent) bool

func either(a, b commandMatcher) commandMatcher {
	return func(ctx context.Context, cmd *event.CommandStartedEvent) bool { return a(ctx, cmd) || b(ctx, cmd) }
}

func waitsForOpenWrites(_ context.Context, cmd *event.CommandStartedEvent) bool {
	return cmd.CommandName == "appendOplogNote"
}

// readsOptionsOf matches the lookup of coll's options that begins its copy.
func readsOptionsOf(coll string) commandMatcher {
	return func(_ context.Context, cmd *event.CommandStartedEvent) bool {
		name, _ := cmd.Command.Lookup("filter", "name").StringValueOK()

		return cmd.CommandName == "listCollections" && name == coll
	}
}

// looksUpUUID matches the lookup of a collection's name by its UUID.
func looksUpUUID(_ context.Context, cmd *event.CommandStartedEvent) bool {
	return cmd.CommandName == "listCollections" && !cmd.Command.Lookup("filter", "info.uuid").IsZero()
}

// vacates matches the lookup of the collection copied under coll that begins
// once another task has read coll's options.
func vacates(coll string) commandMatcher {
	var optionsRead atomic.Bool
	readsOptions := readsOptionsOf(coll)

	return func(ctx context.Context, cmd *event.CommandStartedEvent) bool {
		if readsOptions(ctx, cmd) {
			optionsRead.Store(true)
		}

		return optionsRead.Load() && looksUpUUID(ctx, cmd)
	}
}

// readsA matches command name on collection a.
func readsA(name string) commandMatcher {
	return func(_ context.Context, cmd *event.CommandStartedEvent) bool {
		on, _ := cmd.Command.Lookup(name).StringValueOK()

		return cmd.CommandName == name && on == "a"
	}
}

// readsDocuments matches a command that opens a cursor on the documents of a.
func readsDocuments(ctx context.Context, cmd *event.CommandStartedEvent) bool {
	if readsA("find")(ctx, cmd) {
		return true
	}

	first, _ := cmd.Command.Lookup("pipeline", "0").DocumentOK()

	return readsA("aggregate")(ctx, cmd) && first.Lookup("$collStats").IsZero() &&
		first.Lookup("$indexStats").IsZero()
}

// readsDocumentsAfterInsert matches a command that opens a cursor on a segment of
// a other than the first, and waits until a part of coll is on the target.
func readsDocumentsAfterInsert(t *testing.T, target *mongo.Client, coll string) commandMatcher {
	t.Helper()

	var segments atomic.Int32

	return func(ctx context.Context, cmd *event.CommandStartedEvent) bool {
		from := cmd.Command.Lookup("pipeline", "0", "$match", "_id", "$gte")
		if !readsDocuments(ctx, cmd) || from.IsZero() || segments.Add(1) == 1 {
			return false
		}

		return assert.Eventually(t, func() bool {
			n, err := target.Database(cmd.DatabaseName).Collection(coll).CountDocuments(ctx, bson.D{})

			return err == nil && n > 0
		}, 20*time.Second, 20*time.Millisecond)
	}
}

func getMoreOf(coll string) commandMatcher {
	return func(_ context.Context, cmd *event.CommandStartedEvent) bool {
		return cmd.CommandName == "getMore" && cmd.Command.Lookup("collection").StringValue() == coll
	}
}

// getMoreBesideReader matches a getMore on coll while another of its readers is
// between two batches and a part of coll is on the target. The other one goes
// on only once its copy is canceled, so it never meets the drop itself.
func getMoreBesideReader(t *testing.T, target *mongo.Client, coll string) commandMatcher {
	t.Helper()

	var (
		lock    sync.Mutex
		cursors []int64
	)
	isGetMore := getMoreOf(coll)
	waiting := make(chan struct{})

	return func(ctx context.Context, cmd *event.CommandStartedEvent) bool {
		if !isGetMore(ctx, cmd) {
			return false
		}

		id := cmd.Command.Lookup("getMore").AsInt64()
		lock.Lock()
		if !slices.Contains(cursors, id) {
			cursors = append(cursors, id)
		}
		reader := slices.Index(cursors, id)
		lock.Unlock()

		switch reader {
		case 0: // meets the drop
			select {
			case <-waiting:
			case <-ctx.Done():
			}

			return true
		case 1: // reads its segment to the end, which puts it on the target
		case 2:
			assert.Eventually(t, func() bool {
				n, err := target.Database(cmd.DatabaseName).Collection(coll).CountDocuments(ctx, bson.D{})

				return err == nil && n > 0
			}, 20*time.Second, 20*time.Millisecond)
			close(waiting)
			<-ctx.Done()
		}

		return false
	}
}
