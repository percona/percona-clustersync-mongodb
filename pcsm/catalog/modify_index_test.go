//go:build integration

package catalog //nolint:testpackage // Seeds unexported catalog entries.

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

//nolint:paralleltest,tparallel // The subtests change one index in turn.
func TestDropAndRecreateIndex(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := connectToMongoDB(t)
	defer func() { _ = client.Disconnect(ctx) }()

	db := testDB + "_drop_recreate"
	coll := "test_ttl"
	indexName := "created_at_ttl"

	defer func() { _ = client.Database(db).Drop(ctx) }()

	ttlSeconds := int64(3600)
	spec := &mdb.IndexSpecification{
		Name:               indexName,
		KeysDocument:       mustMarshal(t, bson.D{{"created_at", 1}}),
		Version:            2,
		ExpireAfterSeconds: &ttlSeconds,
	}

	_, err := client.Database(db).Collection(coll).InsertOne(ctx, bson.D{{"created_at", time.Now()}})
	require.NoError(t, err)

	err = client.Database(db).RunCommand(ctx, bson.D{
		{"createIndexes", coll},
		{"indexes", bson.A{spec}},
	}).Err()
	require.NoError(t, err)

	cat := NewCatalog(client, client, mdb.ServerVersion{}, CollisionDropCollections, sel.Resolver{})
	seedIndex(t, cat, db, coll, spec)

	t.Run("drops and recreates index from catalog spec", func(t *testing.T) {
		err := cat.dropAndRecreateIndex(ctx, db, coll, indexName)
		require.NoError(t, err)

		cursor, err := client.Database(db).Collection(coll).Indexes().List(ctx)
		require.NoError(t, err)

		var indexes []bson.M
		require.NoError(t, cursor.All(ctx, &indexes))

		found := false
		for _, idx := range indexes {
			if idx["name"] == indexName {
				found = true
				assert.EqualValues(t, ttlSeconds, idx["expireAfterSeconds"])
			}
		}

		assert.True(t, found, "index %q should exist after drop-and-recreate", indexName)
	})

	t.Run("returns error when spec not in catalog", func(t *testing.T) {
		err := cat.dropAndRecreateIndex(ctx, db, coll, "nonexistent_index")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "spec is nil")
	})
}

func TestDropAndRecreateIndex_KeepsSimpleCollation(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := connectToMongoDB(t)
	defer func() { _ = client.Disconnect(ctx) }()

	db := testDB + "_drop_recreate_simple"
	coll := "collated"
	indexName := "email_1"

	defer func() { _ = client.Database(db).Drop(ctx) }()

	cat := NewCatalog(client, client, mdb.ServerVersion{}, CollisionDropCollections, sel.Resolver{})
	require.NoError(t, cat.CreateCollection(ctx, db, coll,
		&CreateCollectionOptions{Collation: mustMarshal(t, bson.D{{"locale", "en"}})}))
	require.NoError(t, cat.CreateIndexes(ctx, db, coll, []*mdb.IndexSpecification{
		{Name: indexName, KeysDocument: mustMarshal(t, bson.D{{"email", 1}}), Version: 2},
	}))
	require.Nil(t, listedIndexByName(t, ctx, client, db, coll, indexName).Collation)

	require.NoError(t, cat.dropAndRecreateIndex(ctx, db, coll, indexName))

	recreated := listedIndexByName(t, ctx, client, db, coll, indexName)
	require.NotNil(t, recreated)
	assert.Nil(t, recreated.Collation)
}

// A TTL index on the target would delete documents that the source keeps, so an
// index gets its TTL at finalize: with the value the source has by then, also when
// the target doesn't have the index until then.
func TestFinalize_SetsIndexTTL(t *testing.T) {
	t.Parallel()

	seconds := func(v int64) *int64 { return &v }

	tests := []struct {
		name    string
		failed  bool
		created *int64
		changes []int64
		want    int64
	}{
		{name: "unchanged", created: seconds(3600), want: 3600},
		{name: "changed", created: seconds(3600), changes: []int64{7200, 10800}, want: 10800},
		{name: "added", changes: []int64{7200}, want: 7200},
		{name: "changed_after_failing", failed: true, created: seconds(3600), changes: []int64{7200, 10800}, want: 10800},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			client := connectToMongoDB(t)
			defer func() { _ = client.Disconnect(ctx) }()

			db := testDB + "_ttl_" + tt.name
			coll := "sessions"
			indexName := "seen_at_1"

			defer func() { _ = client.Database(db).Drop(ctx) }()

			cat := NewCatalog(client, client, mdb.ServerVersion{}, CollisionDropCollections, sel.Resolver{})
			require.NoError(t, cat.CreateCollection(ctx, db, coll, &CreateCollectionOptions{}))

			spec := &mdb.IndexSpecification{
				Name:               indexName,
				KeysDocument:       mustMarshal(t, bson.D{{"seen_at", 1}}),
				Version:            2,
				ExpireAfterSeconds: tt.created,
			}
			if tt.failed {
				seedFailedIndex(cat, db, coll, spec)
			} else {
				require.NoError(t, cat.CreateIndexes(ctx, db, coll, []*mdb.IndexSpecification{spec}))
			}

			for _, ttl := range tt.changes {
				cat.ModifyIndex(ctx, db, coll, &ModifyIndexOption{Name: indexName, ExpireAfterSeconds: &ttl})
			}

			before := listedIndexByName(t, ctx, client, db, coll, indexName)
			require.Equal(t, tt.failed, before == nil)
			if before != nil {
				require.Nil(t, before.ExpireAfterSeconds, "no TTL before finalize")
			}

			report, err := cat.Finalize(ctx)
			require.NoError(t, err)
			require.Empty(t, report)

			after := listedIndexByName(t, ctx, client, db, coll, indexName)
			require.NotNil(t, after)
			require.NotNil(t, after.ExpireAfterSeconds)
			assert.Equal(t, tt.want, *after.ExpireAfterSeconds)
		})
	}
}

//nolint:paralleltest,tparallel // The subtests change one index in turn.
func TestDoModifyIndexOption(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := connectToMongoDB(t)
	defer func() { _ = client.Disconnect(ctx) }()

	db := testDB + "_modify_idx"
	coll := "test_modify"
	indexName := "modified_at_ttl"

	defer func() { _ = client.Database(db).Drop(ctx) }()

	ttlSeconds := int64(7200)
	spec := &mdb.IndexSpecification{
		Name:               indexName,
		KeysDocument:       mustMarshal(t, bson.D{{"modified_at", 1}}),
		Version:            2,
		ExpireAfterSeconds: &ttlSeconds,
	}

	_, err := client.Database(db).Collection(coll).InsertOne(ctx, bson.D{{"modified_at", time.Now()}})
	require.NoError(t, err)

	err = client.Database(db).RunCommand(ctx, bson.D{
		{"createIndexes", coll},
		{"indexes", bson.A{spec}},
	}).Err()
	require.NoError(t, err)

	cat := NewCatalog(client, client, mdb.ServerVersion{}, CollisionDropCollections, sel.Resolver{})
	seedIndex(t, cat, db, coll, spec)

	t.Run("modifies expireAfterSeconds via collMod", func(t *testing.T) {
		newTTL := int64(1800)
		err := cat.doModifyIndexOption(ctx, db, coll, indexName, "expireAfterSeconds", newTTL)
		require.NoError(t, err)

		cursor, err := client.Database(db).Collection(coll).Indexes().List(ctx)
		require.NoError(t, err)

		var indexes []bson.M
		require.NoError(t, cursor.All(ctx, &indexes))

		for _, idx := range indexes {
			if idx["name"] == indexName {
				assert.EqualValues(t, newTTL, idx["expireAfterSeconds"])
			}
		}
	})

	t.Run("modifies hidden via collMod", func(t *testing.T) {
		err := cat.doModifyIndexOption(ctx, db, coll, indexName, "hidden", true)
		require.NoError(t, err)

		cursor, err := client.Database(db).Collection(coll).Indexes().List(ctx)
		require.NoError(t, err)

		var indexes []bson.M
		require.NoError(t, cursor.All(ctx, &indexes))

		for _, idx := range indexes {
			if idx["name"] == indexName {
				assert.Equal(t, true, idx["hidden"])
			}
		}
	})

	t.Run("returns nil when namespace not found", func(t *testing.T) {
		err := cat.doModifyIndexOption(ctx, db, "nonexistent_collection", indexName, "expireAfterSeconds", int64(999))
		assert.NoError(t, err)
	})

	t.Run("converts non-unique to unique via prepareUnique", func(t *testing.T) {
		unique := true
		uniqueSpec := &mdb.IndexSpecification{
			Name:         indexName,
			KeysDocument: mustMarshal(t, bson.D{{"modified_at", 1}}),
			Version:      2,
			Unique:       &unique,
		}
		seedIndex(t, cat, db, coll, uniqueSpec)

		// Two-step conversion matching finalizeUniqueIndex:
		// MongoDB requires prepareUnique=true before unique=true.
		err := cat.doModifyIndexOption(ctx, db, coll, indexName, "prepareUnique", true)
		require.NoError(t, err)

		err = cat.doModifyIndexOption(ctx, db, coll, indexName, "unique", true)
		require.NoError(t, err)

		cursor, err := client.Database(db).Collection(coll).Indexes().List(ctx)
		require.NoError(t, err)

		var indexes []bson.M
		require.NoError(t, cursor.All(ctx, &indexes))

		found := false
		for _, idx := range indexes {
			if idx["name"] == indexName {
				found = true
				assert.Equal(t, true, idx["unique"])
			}
		}
		assert.True(t, found, "index %q should exist after unique modification", indexName)
	})
}

func mustMarshal(t *testing.T, v any) bson.Raw {
	t.Helper()

	raw, err := bson.Marshal(v)
	require.NoError(t, err)

	return raw
}

func seedIndex(t *testing.T, cat *Catalog, db, coll string, spec *mdb.IndexSpecification) {
	t.Helper()

	dbCat, ok := cat.Databases[db]
	if !ok {
		dbCat = databaseCatalog{Collections: make(map[string]collectionCatalog)}
		cat.Databases[db] = dbCat
	}

	collCat := dbCat.Collections[coll]
	collCat.Indexes = append(collCat.Indexes, indexCatalogEntry{IndexSpecification: spec})
	dbCat.Collections[coll] = collCat
}
