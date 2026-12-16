//go:build integration

package catalog //nolint:testpackage // Integration tests inspect unexported catalog claims.

import (
	"context"
	"math"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

// addressed is one command the catalog sent to the target and the database
// it addressed.
type addressed struct {
	Name     string
	Database string
}

// addressing is a live target for a sequence of catalog sends. Fixture setup
// and inspection use target.admin, which the recorder does not see.
type addressing struct {
	target mappingTarget
	source *mongo.Client
	// decoy is the target database named like the mapped source database,
	// with its state as seeded. Empty when the case has none.
	decoy      string
	decoyState []string
	// absent is a target database no send may create. Empty when the case
	// has none.
	absent string
}

func newAddressing(t *testing.T) *addressing {
	t.Helper()

	source := connectToMongoDB(t)
	t.Cleanup(func() { require.NoError(t, source.Disconnect(context.Background())) })

	return &addressing{target: newMappingTarget(t), source: source}
}

// sourceDatabase registers source database db for removal at the end.
func (a *addressing) sourceDatabase(t *testing.T, db string) *mongo.Database {
	t.Helper()
	t.Cleanup(func() { require.NoError(t, a.source.Database(db).Drop(context.Background())) })

	return a.source.Database(db)
}

// decoyIndexes are the names of every index the sequence creates, drops or
// modifies. The decoy holds an index of each name on another key, so a send
// that addressed the decoy would change it or fail on it.
var decoyIndexes = []string{ //nolint:gochecknoglobals // Shared by the decoy fixture and its sequence.
	"plain_1", "ttl_1", "conflict_1", "restored_1", "failed_1", "incomplete_1", "inconsistent_1",
	"ghost_1", "gone_1", "clash_1",
}

// seedDecoy creates target database db, named like the mapped source
// database: collection items with one document and the decoy indexes.
func (a *addressing) seedDecoy(t *testing.T, db string) {
	t.Helper()

	coll := a.target.admin.Database(db).Collection("items")
	_, err := coll.InsertOne(t.Context(), bson.D{{"_id", "decoy"}, {"db", db}})
	require.NoError(t, err)

	for _, name := range decoyIndexes {
		_, err = coll.Indexes().CreateOne(t.Context(), mongo.IndexModel{
			Keys:    bson.D{{"decoy_" + name, 1}},
			Options: options.Index().SetName(name).SetExpireAfterSeconds(111),
		})
		require.NoError(t, err)
	}

	a.decoy = db
	a.decoyState = a.databaseState(t, db)
	require.Len(t, a.decoyState, 2+1+len(decoyIndexes), "collection, document, _id index and the decoy indexes")
}

// databaseState returns every collection of target database db with its
// options, documents and index specifications.
func (a *addressing) databaseState(t *testing.T, db string) []string {
	t.Helper()

	ctx := t.Context()
	database := a.target.admin.Database(db)
	cur, err := database.ListCollections(ctx, bson.D{})
	require.NoError(t, err)
	var colls []bson.Raw
	require.NoError(t, cur.All(ctx, &colls))

	var state []string
	for _, coll := range colls {
		name := coll.Lookup("name").StringValue()
		state = append(state, "collection "+coll.String())
		if coll.Lookup("type").StringValue() == mdb.TypeView {
			continue
		}

		cur, err = database.Collection(name).Find(ctx, bson.D{})
		require.NoError(t, err)
		var docs []bson.Raw
		require.NoError(t, cur.All(ctx, &docs))
		for _, doc := range docs {
			state = append(state, "document "+name+" "+doc.String())
		}

		cur, err = database.Collection(name).Indexes().List(ctx)
		require.NoError(t, err)
		var indexes []bson.Raw
		require.NoError(t, cur.All(ctx, &indexes))
		for _, index := range indexes {
			state = append(state, "index "+name+" "+index.String())
		}
	}

	slices.Sort(state)

	return state
}

// expect asserts that the catalog sent exactly want since the last call, each
// to the database named, and that the decoy and the absent database are as
// they were. It returns the full command documents.
func (a *addressing) expect(t *testing.T, step string, want ...addressed) []bson.Raw {
	t.Helper()

	commands := a.target.monitor.take()
	got := make([]addressed, 0, len(commands))
	for _, command := range commands {
		elements, err := command.Elements()
		require.NoError(t, err)
		got = append(got, addressed{Name: elements[0].Key(), Database: command.Lookup("$db").StringValue()})
	}

	if len(want) == 0 {
		want = []addressed{}
	}
	require.Equal(t, want, got, step)
	a.assertUntouched(t, step)

	return commands
}

// assertUntouched asserts that the decoy is as seeded and that the absent
// database does not exist.
func (a *addressing) assertUntouched(t *testing.T, step string) {
	t.Helper()

	if a.decoy != "" {
		require.Equal(t, a.decoyState, a.databaseState(t, a.decoy), "decoy database after: "+step)
	}

	if a.absent != "" {
		assert.False(t, a.listed(t, a.absent), "target database %q exists after: %s", a.absent, step)
	}
}

// listed reports whether the target lists database db.
func (a *addressing) listed(t *testing.T, db string) bool {
	t.Helper()

	names, err := a.target.admin.ListDatabaseNames(t.Context(), bson.D{{"name", db}})
	require.NoError(t, err)

	return slices.Contains(names, db)
}

// collections returns the sorted names of the non-system collections and
// views of target database db.
func (a *addressing) collections(t *testing.T, db string) []string {
	t.Helper()

	names, err := mdb.ListCollectionNames(t.Context(), a.target.admin, db)
	require.NoError(t, err)
	slices.Sort(names)

	return names
}

// collectionSpec returns the specification of collection coll of target
// database db.
func (a *addressing) collectionSpec(t *testing.T, db, coll string) mongo.CollectionSpecification {
	t.Helper()

	specs, err := a.target.admin.Database(db).ListCollectionSpecifications(t.Context(), bson.D{{"name", coll}})
	require.NoError(t, err)
	require.Len(t, specs, 1, "collection %s.%s", db, coll)

	return specs[0]
}

// index returns index name of target collection db.items, nil when it does
// not exist.
func (a *addressing) index(t *testing.T, db, name string) *mdb.IndexSpecification {
	t.Helper()

	return listedIndexByName(t, t.Context(), a.target.admin, db, "items", name)
}

// sentIndex returns the name and the ns of the one index specification of a
// recorded createIndexes.
func sentIndex(t *testing.T, command bson.Raw) (string, string) {
	t.Helper()

	specs, err := command.Lookup("indexes").Array().Values()
	require.NoError(t, err)
	require.Len(t, specs, 1)
	ns, ok := specs[0].Document().Lookup("ns").StringValueOK()
	require.True(t, ok, "the specification must carry ns")

	return specs[0].Document().Lookup("name").StringValue(), ns
}

func addressingIndex(t *testing.T, name, ns string, ttl *int64) *mdb.IndexSpecification {
	t.Helper()

	return &mdb.IndexSpecification{
		Name:               name,
		Namespace:          ns,
		KeysDocument:       mustMarshal(t, bson.D{{name, 1}}),
		Version:            2,
		ExpireAfterSeconds: ttl,
	}
}

// seedSourceIndex creates index name on source collection db.items, with a
// partial filter the stored specification of the catalog does not have.
func seedSourceIndex(t *testing.T, source *mongo.Database, name string) {
	t.Helper()

	_, err := source.Collection("items").Indexes().CreateOne(t.Context(), mongo.IndexModel{
		Keys:    bson.D{{name, 1}},
		Options: options.Index().SetName(name).SetPartialFilterExpression(bson.D{{"active", true}}),
	})
	require.NoError(t, err)
}

// Every catalog send addresses the target database its source database
// resolves to, and nothing addresses the database named like the source.
//
//nolint:paralleltest,tparallel // failCommand is shared by every client of the target process.
func TestCatalogSendsAddressResolvedTarget(t *testing.T) {
	for _, mapped := range []bool{true, false} {
		name := "unmapped"
		if mapped {
			name = "mapped"
		}

		t.Run(name, func(t *testing.T) {
			a := newAddressing(t)
			src, other := a.target.database(t), a.target.database(t)
			dst, resolver := src, sel.Resolver{}
			if mapped {
				dst = a.target.database(t)
				resolver = mappedResolver(t, map[string]string{src: dst})
				a.seedDecoy(t, src)
			}
			a.target.monitor.take()

			runAddressingSequence(t, a, resolver, src, dst, other)
		})
	}
}

// runAddressingSequence sends every kind of catalog command for source
// database src and asserts, per step, the effect on target database dst, the
// exact commands and the database each addressed. other is a source database
// that keeps its name on the target.
//
//nolint:maintidx // One sequence on one catalog: each step needs the state the earlier ones left.
func runAddressingSequence(t *testing.T, a *addressing, resolver sel.Resolver, src, dst, other string) {
	t.Helper()

	ctx := t.Context()
	cat := NewCatalog(a.source, a.target.client, mdb.ServerVersion{}, CollisionFailDatabases, resolver)
	srcItems, dstItems := src+".items", dst+".items"

	// Create collection: the first use of dst is checked by its name.
	require.NoError(t, cat.CreateCollection(ctx, src, "items", &CreateCollectionOptions{}))
	commands := a.expect(t, "create collection", addressed{"listDatabases", "admin"}, addressed{"create", dst})
	assertCollisionListing(t, commands[0], dst)
	assert.Equal(t, "items", commands[1].Lookup("create").StringValue())
	assert.Equal(t, []string{"items"}, a.collections(t, dst))
	assert.True(t, cat.CollectionExists(src, "items"), "the catalog is keyed by the source database")
	assert.Equal(t, map[string]string{dst: src}, collisionCheckpoint(t, cat).TargetDatabases)
	assert.Equal(t, map[string]struct{}{src: {}}, cat.RecordedDatabases())

	// A claimed database is not checked again.
	capped, cappedSize := true, int64(4096)
	require.NoError(t, cat.CreateCollection(ctx, src, "capped",
		&CreateCollectionOptions{Capped: &capped, Size: &cappedSize}))
	a.expect(t, "create capped collection", addressed{"create", dst})
	require.NoError(t, cat.CreateCollection(ctx, src, "scratch", &CreateCollectionOptions{}))
	a.expect(t, "create second collection", addressed{"create", dst})

	// Create view.
	require.NoError(t, cat.CreateCollection(ctx, src, "items_view",
		&CreateCollectionOptions{ViewOn: "items", Pipeline: bson.A{}}))
	commands = a.expect(t, "create view", addressed{"create", dst})
	assert.Equal(t, "items", commands[0].Lookup("viewOn").StringValue())
	assert.Equal(t, []string{"capped", "items", "items_view", "scratch"}, a.collections(t, dst))
	assert.Equal(t, mdb.TypeView, a.collectionSpec(t, dst, "items_view").Type)

	// Create indexes: a specification naming its source namespace is sent
	// naming the target one, and stored as it was.
	ttl := int64(3600)
	plainIndex := addressingIndex(t, "plain_1", "", nil)
	ttlIndex := addressingIndex(t, "ttl_1", srcItems, &ttl)
	require.NoError(t, cat.CreateIndexes(ctx, src, "items", []*mdb.IndexSpecification{plainIndex, ttlIndex}))
	commands = a.expect(t, "create indexes", addressed{"createIndexes", dst}, addressed{"createIndexes", dst})
	sentName, sentNS := sentIndex(t, commands[0])
	assert.Equal(t, "plain_1", sentName)
	assert.Empty(t, sentNS, "an empty ns stays empty")
	sentName, sentNS = sentIndex(t, commands[1])
	assert.Equal(t, "ttl_1", sentName)
	assert.Equal(t, dstItems, sentNS)
	assert.Equal(t, srcItems, ttlIndex.Namespace, "the caller's specification is not changed")
	assert.Equal(t, srcItems, catalogIndexByName(t, cat, src, "items", "ttl_1").Namespace)
	require.NotNil(t, a.index(t, dst, "plain_1"))
	require.NotNil(t, a.index(t, dst, "ttl_1"))
	assert.EqualValues(t, math.MaxInt32, *a.index(t, dst, "ttl_1").ExpireAfterSeconds)

	// collMod: capped size.
	newSize := int64(8192)
	require.NoError(t, cat.ModifyCappedCollection(ctx, src, "capped", &newSize, nil))
	commands = a.expect(t, "modify capped collection", addressed{"collMod", dst})
	assert.Equal(t, "capped", commands[0].Lookup("collMod").StringValue())
	assert.Equal(t, newSize, a.collectionSpec(t, dst, "capped").Options.Lookup("size").AsInt64())

	// collMod: view.
	require.NoError(t, cat.ModifyView(ctx, src, "items_view", "items",
		bson.A{bson.D{{"$match", bson.D{{"plain", 1}}}}}))
	commands = a.expect(t, "modify view", addressed{"collMod", dst})
	assert.Equal(t, "items_view", commands[0].Lookup("collMod").StringValue())
	pipeline, err := a.collectionSpec(t, dst, "items_view").Options.Lookup("pipeline").Array().Values()
	require.NoError(t, err)
	assert.Len(t, pipeline, 1)

	// collMod: changeStreamPreAndPostImages. The test target is a standalone
	// server: 7.0 accepts the option there, and a version that refuses it
	// still proves the address.
	err = cat.ModifyChangeStreamPreAndPostImages(ctx, src, "items", true)
	commands = a.expect(t, "modify changeStreamPreAndPostImages", addressed{"collMod", dst})
	assert.Equal(t, "items", commands[0].Lookup("collMod").StringValue())
	assert.True(t, commands[0].Lookup("changeStreamPreAndPostImages", "enabled").Boolean())
	if err == nil {
		assert.True(t, a.collectionSpec(t, dst, "items").Options.
			Lookup("changeStreamPreAndPostImages", "enabled").Boolean())
	} else {
		assert.False(t, IsTargetDatabaseError(err))
		var commandErr mongo.CommandError
		require.ErrorAs(t, err, &commandErr, "only the server may refuse the option")
	}

	// collMod: validation.
	validator := mustMarshal(t, bson.D{{"plain", bson.D{{"$exists", true}}}})
	level, action := "moderate", "warn"
	require.NoError(t, cat.ModifyValidation(ctx, src, "items", &validator, &level, &action))
	commands = a.expect(t, "modify validation", addressed{"collMod", dst})
	assert.Equal(t, "items", commands[0].Lookup("collMod").StringValue())
	assert.Equal(t, level, a.collectionSpec(t, dst, "items").Options.Lookup("validationLevel").StringValue())

	// collMod: index. The target keeps the widened TTL until finalize; the
	// catalog entry of the source database takes the new value.
	newTTL := int64(7200)
	require.NoError(t, cat.ModifyIndex(ctx, src, "items", &ModifyIndexOption{Name: "ttl_1", ExpireAfterSeconds: &newTTL}))
	commands = a.expect(t, "modify index", addressed{"collMod", dst})
	assert.Equal(t, "ttl_1", commands[0].Lookup("index", "name").StringValue())
	assert.Equal(t, newTTL, *catalogIndexByName(t, cat, src, "items", "ttl_1").ExpireAfterSeconds)
	assert.EqualValues(t, math.MaxInt32, *a.index(t, dst, "ttl_1").ExpireAfterSeconds)

	// Drop index.
	require.NoError(t, cat.DropIndex(ctx, src, "items", "plain_1"))
	commands = a.expect(t, "drop index", addressed{"dropIndexes", dst})
	assert.Equal(t, "items", commands[0].Lookup("dropIndexes").StringValue())
	assert.Nil(t, a.index(t, dst, "plain_1"))

	// Rename inside the database: an admin command naming dst twice.
	require.NoError(t, cat.Rename(ctx, src, "items", src, "renamed"))
	commands = a.expect(t, "rename inside the database", addressed{"renameCollection", "admin"})
	assert.Equal(t, dstItems, commands[0].Lookup("renameCollection").StringValue())
	assert.Equal(t, dst+".renamed", commands[0].Lookup("to").StringValue())
	assert.Equal(t, []string{"capped", "items_view", "renamed", "scratch"}, a.collections(t, dst))
	assert.True(t, cat.CollectionExists(src, "renamed"))
	assert.False(t, cat.CollectionExists(src, "items"))

	// Rename into a database that keeps its name: each endpoint is named by
	// its own pair, and the new database is checked first.
	require.NoError(t, cat.Rename(ctx, src, "renamed", other, "moved"))
	commands = a.expect(t, "rename to another database",
		addressed{"listDatabases", "admin"}, addressed{"renameCollection", "admin"})
	assertCollisionListing(t, commands[0], other)
	assert.Equal(t, dst+".renamed", commands[1].Lookup("renameCollection").StringValue())
	assert.Equal(t, other+".moved", commands[1].Lookup("to").StringValue())
	assert.Equal(t, []string{"capped", "items_view", "scratch"}, a.collections(t, dst))
	assert.Equal(t, []string{"moved"}, a.collections(t, other))
	assert.True(t, cat.CollectionExists(other, "moved"))
	assert.Equal(t, map[string]string{dst: src, other: other}, collisionCheckpoint(t, cat).TargetDatabases)

	// Drop collection.
	require.NoError(t, cat.DropCollection(ctx, other, "moved"))
	a.expect(t, "drop collection of the unmapped database", addressed{"drop", other})
	assert.Empty(t, a.collections(t, other))
	require.NoError(t, cat.DropCollection(ctx, src, "scratch"))
	commands = a.expect(t, "drop collection", addressed{"drop", dst})
	assert.Equal(t, "scratch", commands[0].Lookup("drop").StringValue())
	assert.Equal(t, []string{"capped", "items_view"}, a.collections(t, dst))

	// A selected source dropDatabase inside the clone window lists dst and
	// drops each of its collections.
	require.NoError(t, cat.ApplySourceDropDatabase(ctx, src, true, false, false))
	commands = a.expect(t, "database drop inside the clone window",
		addressed{"listCollections", dst}, addressed{"drop", dst}, addressed{"drop", dst})
	dropped := []string{commands[1].Lookup("drop").StringValue(), commands[2].Lookup("drop").StringValue()}
	slices.Sort(dropped)
	assert.Equal(t, []string{"capped", "items_view"}, dropped)
	assert.Empty(t, a.collections(t, dst))
	assert.False(t, cat.CollectionExists(src, "capped"))
	assert.True(t, cat.IsDatabaseRecorded(src), "a drop inside the clone window keeps the claim")

	// A source dropDatabase after the clone window disowns dst.
	require.NoError(t, cat.ApplySourceDropDatabase(ctx, src, true, true, false))
	a.expect(t, "disownment", addressed{"dropDatabase", dst})
	assert.False(t, a.listed(t, dst))
	assert.Equal(t, map[string]struct{}{other: {}}, cat.RecordedDatabases())

	// Finalize works on a collection created after the disownment, so dst is
	// checked as on its first use.
	require.NoError(t, cat.CreateCollection(ctx, src, "items", &CreateCollectionOptions{}))
	commands = a.expect(t, "create collection after disownment",
		addressed{"listDatabases", "admin"}, addressed{"create", dst})
	assertCollisionListing(t, commands[0], dst)

	conflictTTL, restoredTTL := int64(600), int64(1200)
	conflictIndex := addressingIndex(t, "conflict_1", srcItems, &conflictTTL)
	restoredIndex := addressingIndex(t, "restored_1", "", &restoredTTL)
	require.NoError(t, cat.CreateIndexes(ctx, src, "items", []*mdb.IndexSpecification{conflictIndex, restoredIndex}))
	a.expect(t, "create indexes for finalize", addressed{"createIndexes", dst}, addressed{"createIndexes", dst})

	// The incomplete and the inconsistent index are read again from the
	// source database, under its own name.
	sourceDB := a.sourceDatabase(t, src)
	_, err = sourceDB.Collection("items").InsertOne(ctx, bson.D{{"_id", 1}})
	require.NoError(t, err)
	seedSourceIndex(t, sourceDB, "incomplete_1")
	seedSourceIndex(t, sourceDB, "inconsistent_1")

	failedIndex := addressingIndex(t, "failed_1", srcItems, nil)
	seedFailedIndex(cat, src, "items", failedIndex)
	seedUnsuccessfulIndex(cat, src, "items", indexCatalogEntry{
		IndexSpecification: addressingIndex(t, "incomplete_1", "", nil), Incomplete: true,
	})
	seedUnsuccessfulIndex(cat, src, "items", indexCatalogEntry{
		IndexSpecification: addressingIndex(t, "inconsistent_1", "", nil), Inconsistent: true,
	})

	// The first collMod of finalize, for conflict_1, is refused with
	// IndexOptionsConflict, which makes finalize drop and recreate the index.
	collisionFailCommand(t, a.target.admin, "collMod", 85)

	report, err := cat.Finalize(ctx)
	require.NoError(t, err)

	commands = a.expect(t, "finalize",
		addressed{"collMod", dst}, addressed{"dropIndexes", dst}, addressed{"createIndexes", dst},
		addressed{"collMod", dst},
		addressed{"createIndexes", dst}, addressed{"createIndexes", dst}, addressed{"createIndexes", dst})
	require.Empty(t, report)
	assert.Equal(t, "conflict_1", commands[0].Lookup("index", "name").StringValue())
	assert.Equal(t, "items", commands[1].Lookup("dropIndexes").StringValue())
	assert.Equal(t, "conflict_1", commands[1].Lookup("index").StringValue())
	sentName, sentNS = sentIndex(t, commands[2])
	assert.Equal(t, "conflict_1", sentName)
	assert.Equal(t, dstItems, sentNS)
	assert.Equal(t, "restored_1", commands[3].Lookup("index", "name").StringValue())
	sentName, sentNS = sentIndex(t, commands[4])
	assert.Equal(t, "failed_1", sentName)
	assert.Equal(t, dstItems, sentNS, "the failed index's ns names the target namespace")
	sentName, sentNS = sentIndex(t, commands[5])
	assert.Equal(t, "incomplete_1", sentName)
	assert.Empty(t, sentNS, "a specification read from the source carries no ns")
	sentName, sentNS = sentIndex(t, commands[6])
	assert.Equal(t, "inconsistent_1", sentName)
	assert.Empty(t, sentNS)

	// Restored through the fallback and through collMod.
	assert.Equal(t, conflictTTL, *a.index(t, dst, "conflict_1").ExpireAfterSeconds)
	assert.Equal(t, restoredTTL, *a.index(t, dst, "restored_1").ExpireAfterSeconds)
	// Recreated; the stored specifications still name the source namespace.
	require.NotNil(t, a.index(t, dst, "failed_1"))
	assert.Equal(t, srcItems, failedIndex.Namespace)
	stored := catalogIndexByName(t, cat, src, "items", "failed_1")
	assert.False(t, stored.Unsuccessful())
	assert.Equal(t, srcItems, stored.Namespace)
	assert.Equal(t, srcItems, catalogIndexByName(t, cat, src, "items", "conflict_1").Namespace)
	// Recreated from the specification the source database holds now.
	for _, name := range []string{"incomplete_1", "inconsistent_1"} {
		assertPartialFilter(t, a.index(t, dst, name), "active")
		assert.False(t, catalogIndexByName(t, cat, src, "items", name).Unsuccessful())
	}

	// The report keeps the source namespace and names the target namespace
	// only when it differs.
	reporting := NewCatalog(a.source, a.target.client, mdb.ServerVersion{}, CollisionFailDatabases, resolver)
	visible := false
	ghostIndex := addressingIndex(t, "ghost_1", "", nil)
	ghostIndex.Hidden = &visible
	seedIndex(t, reporting, src, "items", ghostIndex)
	seedUnsuccessfulIndex(reporting, src, "items", indexCatalogEntry{
		IndexSpecification: addressingIndex(t, "gone_1", "", nil), Inconsistent: true,
	})
	clashIndex := addressingIndex(t, "clash_1", "", nil)
	clashIndex.KeysDocument = failedIndex.KeysDocument
	seedFailedIndex(reporting, src, "items", clashIndex)

	report, err = reporting.Finalize(ctx)
	require.NoError(t, err)

	commands = a.expect(t, "finalize with unsuccessful indexes",
		addressed{"collMod", dst}, addressed{"createIndexes", dst})
	assert.Equal(t, "ghost_1", commands[0].Lookup("index", "name").StringValue())
	sentName, _ = sentIndex(t, commands[1])
	assert.Equal(t, "clash_1", sentName)
	wantTargetNS := ""
	if dst != src {
		wantTargetNS = dstItems
	}
	require.Len(t, report, 3)
	for i, want := range []struct {
		name string
		kind IndexUnsuccessfulType
	}{{"clash_1", IndexFailed}, {"ghost_1", IndexFailed}, {"gone_1", IndexInconsistent}} {
		assert.Equal(t, want.name, report[i].Name)
		assert.Equal(t, want.kind, report[i].Type, want.name)
		assert.Equal(t, srcItems, report[i].Namespace, want.name)
		assert.Equal(t, wantTargetNS, report[i].TargetNamespace, want.name)
	}
	assert.Equal(t, finalizeReasonNoLongerPresent, report[2].Reason)
	for _, name := range []string{"ghost_1", "gone_1", "clash_1"} {
		assert.Nil(t, a.index(t, dst, name))
	}
}

// Under mapping a=b,b=c both source databases are in use at once: every
// command for source a addresses b and every command for source b addresses
// c. A name resolved twice would send the commands of a to c.
func TestCatalogSendsAddressEachPairOfMappingChain(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	a := newAddressing(t)
	dbA, dbB, dbC := a.target.database(t), a.target.database(t), a.target.database(t)
	a.absent = dbA
	a.target.monitor.take()
	cat := NewCatalog(a.source, a.target.client, mdb.ServerVersion{}, CollisionFailDatabases,
		mappedResolver(t, map[string]string{dbA: dbB, dbB: dbC}))
	chain := []struct{ src, dst string }{{dbA, dbB}, {dbB, dbC}}

	for _, p := range chain {
		require.NoError(t, cat.CreateCollection(ctx, p.src, "items", &CreateCollectionOptions{}))
		commands := a.expect(t, "create collection of "+p.src,
			addressed{"listDatabases", "admin"}, addressed{"create", p.dst})
		assertCollisionListing(t, commands[0], p.dst)

		ttl := int64(3600)
		require.NoError(t, cat.CreateIndexes(ctx, p.src, "items",
			[]*mdb.IndexSpecification{addressingIndex(t, "ttl_1", p.src+".items", &ttl)}))
		commands = a.expect(t, "create index of "+p.src, addressed{"createIndexes", p.dst})
		_, sentNS := sentIndex(t, commands[0])
		assert.Equal(t, p.dst+".items", sentNS)

		level := "moderate"
		require.NoError(t, cat.ModifyValidation(ctx, p.src, "items", nil, &level, nil))
		a.expect(t, "modify validation of "+p.src, addressed{"collMod", p.dst})

		// Each source database holds its own incomplete_1, on its own key.
		sourceDB := a.sourceDatabase(t, p.src)
		_, err := sourceDB.Collection("items").Indexes().CreateOne(ctx, mongo.IndexModel{
			Keys:    bson.D{{"from_" + p.src, 1}},
			Options: options.Index().SetName("incomplete_1"),
		})
		require.NoError(t, err)
		seedFailedIndex(cat, p.src, "items", addressingIndex(t, "failed_1", p.src+".items", nil))
		seedUnsuccessfulIndex(cat, p.src, "items", indexCatalogEntry{
			IndexSpecification: addressingIndex(t, "incomplete_1", "", nil), Incomplete: true,
		})
	}

	assert.Equal(t, map[string]string{dbB: dbA, dbC: dbB}, collisionCheckpoint(t, cat).TargetDatabases)
	assert.Equal(t, []string{"items"}, a.collections(t, dbB))
	assert.Equal(t, []string{"items"}, a.collections(t, dbC))

	// Finalize walks the databases in no fixed order: compare per database.
	report, err := cat.Finalize(ctx)
	require.NoError(t, err)
	require.Empty(t, report)

	commands := a.target.monitor.take()
	a.assertUntouched(t, "finalize")
	require.Len(t, commands, 6)
	for _, p := range chain {
		var sent []string
		for _, command := range commands {
			if command.Lookup("$db").StringValue() != p.dst {
				continue
			}

			elements, err := command.Elements()
			require.NoError(t, err)
			entry := elements[0].Key()
			if entry == "createIndexes" {
				name, ns := sentIndex(t, command)
				entry += " " + name + " ns=" + ns
			}
			sent = append(sent, entry)
		}

		assert.Equal(t, []string{
			"collMod",
			"createIndexes failed_1 ns=" + p.dst + ".items",
			"createIndexes incomplete_1 ns=",
		}, sent, "commands for source %s must address %s", p.src, p.dst)
		assert.EqualValues(t, 3600, *a.index(t, p.dst, "ttl_1").ExpireAfterSeconds)
		require.NotNil(t, a.index(t, p.dst, "failed_1"))
		incomplete := a.index(t, p.dst, "incomplete_1")
		require.NotNil(t, incomplete)
		assert.Equal(t, mustMarshal(t, bson.D{{"from_" + p.src, int32(1)}}), incomplete.KeysDocument,
			"the specification must be read from source database %s", p.src)
	}

	for _, p := range chain {
		require.NoError(t, cat.DropIndex(ctx, p.src, "items", "ttl_1"))
		a.expect(t, "drop index of "+p.src, addressed{"dropIndexes", p.dst})
		assert.Nil(t, a.index(t, p.dst, "ttl_1"))
	}

	// A rename between the two source databases names both targets, each by
	// its own pair, in both directions.
	require.NoError(t, cat.Rename(ctx, dbA, "items", dbB, "from_a"))
	commands = a.expect(t, "rename from a to b", addressed{"renameCollection", "admin"})
	assert.Equal(t, dbB+".items", commands[0].Lookup("renameCollection").StringValue())
	assert.Equal(t, dbC+".from_a", commands[0].Lookup("to").StringValue())
	assert.Empty(t, a.collections(t, dbB))
	assert.Equal(t, []string{"from_a", "items"}, a.collections(t, dbC))

	require.NoError(t, cat.Rename(ctx, dbB, "items", dbA, "from_b"))
	commands = a.expect(t, "rename from b to a", addressed{"renameCollection", "admin"})
	assert.Equal(t, dbC+".items", commands[0].Lookup("renameCollection").StringValue())
	assert.Equal(t, dbB+".from_b", commands[0].Lookup("to").StringValue())
	assert.Equal(t, []string{"from_b"}, a.collections(t, dbB))
	assert.Equal(t, []string{"from_a"}, a.collections(t, dbC))
	assert.True(t, cat.CollectionExists(dbA, "from_b"))
	assert.True(t, cat.CollectionExists(dbB, "from_a"))

	require.NoError(t, cat.DropCollection(ctx, dbB, "from_a"))
	a.expect(t, "drop collection of b", addressed{"drop", dbC})
	assert.Empty(t, a.collections(t, dbC))

	// Inside the clone window the drop of a drops the collections of b only.
	require.NoError(t, cat.ApplySourceDropDatabase(ctx, dbA, true, false, false))
	a.expect(t, "database drop of a inside the clone window",
		addressed{"listCollections", dbB}, addressed{"drop", dbB})
	assert.Empty(t, a.collections(t, dbB))
	assert.True(t, cat.IsDatabaseRecorded(dbA), "a drop inside the clone window keeps the claim")

	for _, p := range chain {
		require.NoError(t, cat.ApplySourceDropDatabase(ctx, p.src, true, true, false))
		a.expect(t, "disownment of "+p.src, addressed{"dropDatabase", p.dst})
		assert.False(t, a.listed(t, p.dst))
	}

	assert.Empty(t, cat.RecordedDatabases())
}
