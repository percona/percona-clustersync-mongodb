//go:build integration

package clone_test

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/pcsm/clone"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

// targetWriteCommands are the commands that change a target database.
var targetWriteCommands = []string{ //nolint:gochecknoglobals // Shared by the mapping tests.
	"drop", "dropDatabase", "create", "createIndexes", "insert", "delete", "update",
}

var collisionResolutions = []catalog.CollisionResolution{ //nolint:gochecknoglobals // Shared by the mapping tests.
	catalog.CollisionFailDatabases, catalog.CollisionDropDatabases, catalog.CollisionFailCollections,
	catalog.CollisionDropCollections,
}

func allDocuments(ctx context.Context, t *testing.T, coll *mongo.Collection) []bson.M {
	t.Helper()

	cur, err := coll.Find(ctx, bson.D{})
	require.NoError(t, err)

	var docs []bson.M
	require.NoError(t, cur.All(ctx, &docs))

	return docs
}

// indexKeys returns the key of every index of coll by index name.
func indexKeys(ctx context.Context, t *testing.T, coll *mongo.Collection) map[string]bson.D {
	t.Helper()

	specs, err := coll.Indexes().ListSpecifications(ctx)
	require.NoError(t, err)

	keys := make(map[string]bson.D, len(specs))
	for _, spec := range specs {
		var key bson.D
		require.NoError(t, bson.Unmarshal(spec.KeysDocument, &key))
		keys[spec.Name] = key
	}

	return keys
}

// A mapped source database is cloned into the target database it resolves to:
// the documents and the secondary index land there, and the target's own
// database of the source's name is never addressed, so its same-named
// collection is left as it was.
func TestClone_MappedDatabaseIsClonedIntoResolvedTarget(t *testing.T) {
	t.Parallel()

	const numDocs = 20

	for _, resolution := range collisionResolutions {
		t.Run(string(resolution), func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			source := connect(t, sourceURI)
			// The target is seeded and inspected through a client the
			// recorder does not see.
			inspect := connect(t, targetURI)
			var commands commandLog
			target := connectWithMonitor(t, targetURI, commands.monitor())
			src := uniqueDB("pcsm403_src")
			dst := uniqueDB("pcsm403_dst")
			dropAfter(t, []*mongo.Client{source, inspect}, src, dst)

			sourceColl := source.Database(src).Collection("c1")
			docs := make([]any, numDocs)
			for i := range docs {
				docs[i] = bson.D{{"_id", i}, {"v", i * 10}}
			}
			_, err := sourceColl.InsertMany(ctx, docs)
			require.NoError(t, err)
			_, err = sourceColl.Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{"v", 1}}})
			require.NoError(t, err)

			// The decoy sits where a site that addressed the source name
			// would write. Its document shares an _id with a source document.
			decoy := inspect.Database(src).Collection("c1")
			_, err = decoy.InsertOne(ctx, bson.D{{"_id", 0}, {"v", "decoy"}})
			require.NoError(t, err)

			resolver, err := sel.NewResolver([]string{src + ".*"}, nil, map[string]string{src: dst})
			require.NoError(t, err)
			sourceVer, err := mdb.Version(ctx, source)
			require.NoError(t, err)
			cat := catalog.NewCatalog(source, target, sourceVer, resolution, resolver)
			c := clone.NewClone(source, target, cat, resolver, &clone.Options{}, false)

			commands.reset()
			require.NoError(t, c.Start(ctx))
			awaitClone(ctx, t, c.Done(), "clone did not finish")
			require.NoError(t, c.Status().Err)

			cloned := inspect.Database(dst).Collection("c1")
			assert.ElementsMatch(t, allDocuments(ctx, t, sourceColl), allDocuments(ctx, t, cloned),
				"the resolved target database holds the source documents")
			assert.Equal(t, map[string]bson.D{"_id_": {{"_id", int32(1)}}, "v_1": {{"v", int32(1)}}},
				indexKeys(ctx, t, cloned), "the resolved target database holds the source index")

			assert.Equal(t, []bson.M{{"_id": int32(0), "v": "decoy"}}, allDocuments(ctx, t, decoy),
				"the target database of the source's name must keep its documents")
			assert.Equal(t, map[string]bson.D{"_id_": {{"_id", int32(1)}}}, indexKeys(ctx, t, decoy),
				"the target database of the source's name must keep its indexes")

			assert.Empty(t, commands.sentTo(src), "no target command may address the source database name")
			sentToTarget := commands.sentTo(dst)
			for _, write := range []string{"create", "createIndexes", "insert"} {
				assert.Contains(t, sentToTarget, write, "the clone writes to the resolved target database")
			}
		})
	}
}

// Two inventory source databases that resolve to one target database are a
// mapping collision. Start fails with it under every collision resolution
// before it writes to the target: the occupied target database is not what
// fails the run under fail, and it is neither dropped nor copied into under
// dropDbs and dropColls.
func TestCloneStart_MappingCollisionFailsBeforeAnyTargetWrite(t *testing.T) {
	t.Parallel()

	for _, resolution := range collisionResolutions {
		t.Run(string(resolution), func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			source := connect(t, sourceURI)
			inspect := connect(t, targetURI)
			var commands commandLog
			target := connectWithMonitor(t, targetURI, commands.monitor())
			a := uniqueDB("pcsm403_a")
			b := uniqueDB("pcsm403_b")
			dropAfter(t, []*mongo.Client{source, inspect}, a, b)

			_, err := source.Database(a).Collection("c").InsertOne(ctx, bson.D{{"_id", 1}, {"v", "a"}})
			require.NoError(t, err)
			_, err = source.Database(b).Collection("c").InsertOne(ctx, bson.D{{"_id", 1}, {"v", "b"}})
			require.NoError(t, err)

			// The sentinel is the collection both source collections would
			// be copied into.
			sentinel := inspect.Database(b).Collection("c")
			_, err = sentinel.InsertMany(ctx, []any{
				bson.D{{"_id", 1}, {"v", "sentinel"}},
				bson.D{{"_id", 2}, {"v", "sentinel-only"}},
			})
			require.NoError(t, err)

			resolver, err := sel.NewResolver([]string{a + ".*", b + ".*"}, nil, map[string]string{a: b})
			require.NoError(t, err)
			sourceVer, err := mdb.Version(ctx, source)
			require.NoError(t, err)
			cat := catalog.NewCatalog(source, target, sourceVer, resolution, resolver)
			c := clone.NewClone(source, target, cat, resolver, &clone.Options{}, false)

			commands.reset()
			err = c.Start(ctx)

			require.Error(t, err)
			require.True(t, catalog.IsTargetDatabaseError(err), "got %v", err)
			var collision catalog.MappingCollisionError
			require.ErrorAs(t, err, &collision)
			assert.Equal(t, b, collision.Target)
			assert.ElementsMatch(t, []string{a, b}, []string{collision.Owner, collision.Claimant})
			require.ErrorContains(t, err, "mapping collision")
			require.ErrorContains(t, err, `"`+a+`"`)
			require.ErrorContains(t, err, `"`+b+`"`)

			sent := commands.sent()
			for _, write := range targetWriteCommands {
				assert.NotContains(t, sent, write, "a mapping collision must not write to the target")
			}

			status := c.Status()
			assert.False(t, status.IsStarted())
			assert.Nil(t, c.Checkpoint(), "an unstarted clone has no checkpoint")
			assert.Empty(t, cat.RecordedDatabases())

			assert.ElementsMatch(t, []bson.M{
				{"_id": int32(1), "v": "sentinel"},
				{"_id": int32(2), "v": "sentinel-only"},
			}, allDocuments(ctx, t, sentinel), "the occupied target database must keep its documents")
			names, err := inspect.ListDatabaseNames(ctx, bson.D{{"name", a}})
			require.NoError(t, err)
			assert.Empty(t, names, "the mapped source database must not appear on the target")
		})
	}
}

// A mapping to a longer database name can make a namespace the source holds
// too long for the target. Start fails on it under every collision resolution
// before preparing the target databases, so dropDbs does not drop an occupied
// target database for a clone that could not create its collection.
func TestCloneStart_MappedNamespaceTooLongFailsBeforePreparing(t *testing.T) {
	t.Parallel()

	for _, resolution := range collisionResolutions {
		t.Run(string(resolution), func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			source := connect(t, sourceURI)
			inspect := connect(t, targetURI)
			var commands commandLog
			target := connectWithMonitor(t, targetURI, commands.monitor())
			src := uniqueDB("pcsm403_src")                       // 36 bytes
			dst := uniqueDB("pcsm403_long_target_database_name") // 58 bytes
			dropAfter(t, []*mongo.Client{source, inspect}, src, dst)

			// 247 bytes on the source, 269 on the target.
			coll := strings.Repeat("c", 210)
			_, err := source.Database(src).Collection(coll).InsertOne(ctx, bson.D{{"_id", 1}})
			require.NoError(t, err)

			sentinel := inspect.Database(dst).Collection("c")
			_, err = sentinel.InsertOne(ctx, bson.D{{"_id", 1}, {"v", "sentinel"}})
			require.NoError(t, err)

			resolver, err := sel.NewResolver([]string{src + ".*"}, nil, map[string]string{src: dst})
			require.NoError(t, err)
			sourceVer, err := mdb.Version(ctx, source)
			require.NoError(t, err)
			cat := catalog.NewCatalog(source, target, sourceVer, resolution, resolver)
			c := clone.NewClone(source, target, cat, resolver, &clone.Options{}, false)

			commands.reset()
			err = c.Start(ctx)

			require.ErrorContains(t, err, "check target namespaces")
			require.ErrorContains(t, err, "bytes long, the limit is 255")

			sent := commands.sent()
			assert.NotContains(t, sent, "listDatabases", "the target databases must not be prepared")
			for _, write := range targetWriteCommands {
				assert.NotContains(t, sent, write, "a namespace the target can't hold must not write to the target")
			}

			status := c.Status()
			assert.False(t, status.IsStarted())
			assert.Empty(t, cat.RecordedDatabases())
			assert.Equal(t, []bson.M{{"_id": int32(1), "v": "sentinel"}}, allDocuments(ctx, t, sentinel),
				"the occupied target database must keep its documents")
		})
	}
}
