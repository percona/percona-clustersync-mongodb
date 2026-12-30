//go:build integration

package catalog //nolint:testpackage // Seeds unexported catalog entries.

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

func TestFinalizeUnsuccessfulIndexes_RecreatesCurrentSourceSpec(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		originalType IndexUnsuccessfulType
	}{
		{name: "incomplete", originalType: IndexIncomplete},
		{name: "inconsistent", originalType: IndexInconsistent},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			source := connectToMongoDB(t)
			defer func() { _ = source.Disconnect(ctx) }()
			target := connectToTargetMongoDB(t)
			defer func() { _ = target.Disconnect(ctx) }()

			db := testDB + "_finalize_live_" + tt.name
			coll := "users"
			indexName := "email_active"
			defer func() { _ = source.Database(db).Drop(ctx) }()
			defer func() { _ = target.Database(db).Drop(ctx) }()

			_, err := source.Database(db).Collection(coll).InsertOne(ctx, bson.D{{"email", "a@example.com"}, {"active", true}})
			require.NoError(t, err)
			_, err = source.Database(db).Collection(coll).Indexes().CreateOne(ctx, mongo.IndexModel{
				Keys: bson.D{{"email", 1}},
				Options: options.Index().
					SetName(indexName).
					SetPartialFilterExpression(bson.D{{"active", true}}),
			})
			require.NoError(t, err)
			_, err = target.Database(db).Collection(coll).InsertOne(ctx, bson.D{{"seed", true}})
			require.NoError(t, err)

			stored := &mdb.IndexSpecification{
				Name:                    indexName,
				KeysDocument:            mustMarshal(t, bson.D{{"email", 1}}),
				Version:                 2,
				PartialFilterExpression: bson.D{{"legacy", true}},
			}
			entry := indexCatalogEntry{
				IndexSpecification: stored,
				Incomplete:         tt.originalType == IndexIncomplete,
				Inconsistent:       tt.originalType == IndexInconsistent,
			}
			cat := NewCatalog(source, target, mdb.ServerVersion{}, CollisionDropCollections, sel.Resolver{})
			seedUnsuccessfulIndex(cat, db, coll, entry)

			require.Nil(t, listedIndexByName(t, ctx, target, db, coll, indexName))

			report := cat.finalizeUnsuccessful(ctx)

			require.Empty(t, report)
			assertPartialFilter(t, listedIndexByName(t, ctx, target, db, coll, indexName), "active")
			catalogEntry := catalogIndexByName(t, cat, db, coll, indexName)
			require.False(t, catalogEntry.Unsuccessful())
			assertPartialFilter(t, catalogEntry.IndexSpecification, "active")
		})
	}
}

// The source lists an index with the simple collation without one, and the target
// would give an index created that way the default collation of its collection.
func TestFinalizeUnsuccessfulIndexes_KeepsSimpleCollation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		opts  *options.IndexOptionsBuilder
		entry indexCatalogEntry
	}{
		{
			name:  "failed",
			opts:  options.Index().SetCollation(&options.Collation{Locale: "simple"}),
			entry: indexCatalogEntry{Failed: true},
		},
		{
			name:  "incomplete",
			opts:  options.Index().SetCollation(&options.Collation{Locale: "simple"}),
			entry: indexCatalogEntry{Incomplete: true},
		},
		{
			// The server refuses a version 1 index that names a collation.
			name:  "failed_v1",
			opts:  options.Index().SetVersion(1),
			entry: indexCatalogEntry{Failed: true},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			source := connectToMongoDB(t)
			defer func() { _ = source.Disconnect(ctx) }()
			target := connectToTargetMongoDB(t)
			defer func() { _ = target.Disconnect(ctx) }()

			db := testDB + "_finalize_simple_" + tt.name
			coll := "users"
			indexName := "email_1"
			defer func() { _ = source.Database(db).Drop(ctx) }()
			defer func() { _ = target.Database(db).Drop(ctx) }()

			collated := options.CreateCollection().SetCollation(&options.Collation{Locale: "en"})
			require.NoError(t, source.Database(db).CreateCollection(ctx, coll, collated))
			require.NoError(t, target.Database(db).CreateCollection(ctx, coll, collated))

			_, err := source.Database(db).Collection(coll).Indexes().CreateOne(ctx, mongo.IndexModel{
				Keys:    bson.D{{"email", 1}},
				Options: tt.opts.SetName(indexName),
			})
			require.NoError(t, err)

			listed := listedIndexByName(t, ctx, source, db, coll, indexName)
			require.Nil(t, listed.Collation, "the source lists no collation")

			tt.entry.IndexSpecification = listed
			cat := NewCatalog(source, target, mdb.ServerVersion{}, CollisionDropCollections, sel.Resolver{})
			seedUnsuccessfulIndex(cat, db, coll, tt.entry)

			report := cat.finalizeUnsuccessful(ctx)

			require.Empty(t, report)
			require.Equal(t, listed, listedIndexByName(t, ctx, target, db, coll, indexName))
			require.Nil(t, catalogIndexByName(t, cat, db, coll, indexName).Collation,
				"the catalog keeps what the source returned")
		})
	}
}

// A unique index is created as non-unique, so a second index on the same keys is
// refused until the first one is gone.
func TestRetryShardKeyIndexes(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := connectToTargetMongoDB(t)
	defer func() { _ = client.Disconnect(ctx) }()

	db := testDB + "_retry_shard_key"
	coll := "users"
	shardKey := bson.D{{"email", 1}}
	defer func() { _ = client.Database(db).Drop(ctx) }()

	cat := NewCatalog(client, client, mdb.ServerVersion{}, CollisionDropCollections, sel.Resolver{})
	require.NoError(t, cat.CreateCollection(ctx, db, coll, &CreateCollectionOptions{}))
	require.NoError(t, cat.RetryShardKeyIndexes(ctx, db, coll, shardKey), "no index at all")

	unique := true
	keys := mustMarshal(t, shardKey)
	require.NoError(t, cat.CreateIndexes(ctx, db, coll, []*mdb.IndexSpecification{
		{Name: "first", KeysDocument: keys, Version: 2, Unique: &unique},
		{Name: "second", KeysDocument: keys, Version: 2},
	}))
	require.True(t, catalogIndexByName(t, cat, db, coll, "second").Failed)

	require.NoError(t, cat.RetryShardKeyIndexes(ctx, db, coll, shardKey))
	require.True(t, catalogIndexByName(t, cat, db, coll, "second").Failed, "the first index still exists")

	require.NoError(t, cat.DropIndex(ctx, db, coll, "first"))
	require.NoError(t, cat.RetryShardKeyIndexes(ctx, db, coll, shardKey))
	require.False(t, catalogIndexByName(t, cat, db, coll, "second").Unsuccessful())
	require.NotNil(t, listedIndexByName(t, ctx, client, db, coll, "second"))

	// A replayed event runs on a catalog from before the first attempt.
	cat.Databases[db].Collections[coll].Indexes[0].Failed = true
	require.NoError(t, cat.RetryShardKeyIndexes(ctx, db, coll, shardKey))
	require.False(t, catalogIndexByName(t, cat, db, coll, "second").Unsuccessful())
}

// An index the shard key doesn't need stays failed: finalize creates it, with the
// options it has on the source.
func TestRetryShardKeyIndexes_OnlySupportingOnes(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := connectToTargetMongoDB(t)
	defer func() { _ = client.Disconnect(ctx) }()

	db := testDB + "_retry_shard_key_only"
	coll := "users"
	defer func() { _ = client.Database(db).Drop(ctx) }()

	cat := NewCatalog(client, client, mdb.ServerVersion{}, CollisionDropCollections, sel.Resolver{})
	require.NoError(t, cat.CreateCollection(ctx, db, coll, &CreateCollectionOptions{}))

	tests := []struct {
		name    string
		keys    bson.D
		created bool
	}{
		{"same", bson.D{{"a", 1}, {"b", 1}}, true},
		{"longer", bson.D{{"a", 1}, {"b", 1}, {"c", 1}}, true},
		{"shorter", bson.D{{"a", 1}}, false},
		{"reversed", bson.D{{"b", 1}, {"a", 1}}, false},
		{"unrelated", bson.D{{"seen_at", 1}}, false},
	}

	for _, tt := range tests {
		seedFailedIndex(cat, db, coll,
			&mdb.IndexSpecification{Name: tt.name, KeysDocument: mustMarshal(t, tt.keys), Version: 2})
	}

	require.NoError(t, cat.RetryShardKeyIndexes(ctx, db, coll, bson.D{{"a", 1}, {"b", 1}}))

	for _, tt := range tests {
		assert.Equal(t, tt.created, !catalogIndexByName(t, cat, db, coll, tt.name).Failed, tt.name)
		assert.Equal(t, tt.created, listedIndexByName(t, ctx, client, db, coll, tt.name) != nil, tt.name)
	}
}

func TestFinalizeUnsuccessfulIndexes_ReportsMissingSourceIndex(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	source := connectToMongoDB(t)
	defer func() { _ = source.Disconnect(ctx) }()
	target := connectToTargetMongoDB(t)
	defer func() { _ = target.Disconnect(ctx) }()

	db := testDB + "_finalize_missing"
	coll := "users"
	indexName := "missing_email"
	defer func() { _ = source.Database(db).Drop(ctx) }()
	defer func() { _ = target.Database(db).Drop(ctx) }()

	_, err := source.Database(db).Collection(coll).InsertOne(ctx, bson.D{{"seed", true}})
	require.NoError(t, err)
	_, err = target.Database(db).Collection(coll).InsertOne(ctx, bson.D{{"seed", true}})
	require.NoError(t, err)

	cat := NewCatalog(source, target, mdb.ServerVersion{}, CollisionDropCollections, sel.Resolver{})
	seedUnsuccessfulIndex(cat, db, coll, indexCatalogEntry{
		IndexSpecification: &mdb.IndexSpecification{
			Name:         indexName,
			KeysDocument: mustMarshal(t, bson.D{{"email", 1}}),
			Version:      2,
		},
		Inconsistent: true,
	})

	report := cat.finalizeUnsuccessful(ctx)

	require.Equal(t, []UnsuccessfulIndex{{
		Namespace: db + "." + coll,
		Name:      indexName,
		Keys:      mustMarshal(t, bson.D{{"email", 1}}),
		Type:      IndexInconsistent,
		Reason:    finalizeReasonNoLongerPresent,
	}}, report)
	require.Nil(t, listedIndexByName(t, ctx, target, db, coll, indexName))
}

//nolint:paralleltest // failCommand is shared by every client of the source process.
func TestFinalizeUnsuccessfulIndexes_ReportsDroppedSourceCollection(t *testing.T) {
	tests := []struct {
		name           string
		dbSuffix       string
		failIndexStats bool
	}{
		{name: "natural drop", dbSuffix: "natural"},
		{name: "index stats namespace not found", dbSuffix: "index_stats", failIndexStats: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			source := connectToMongoDB(t)
			t.Cleanup(func() {
				cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()

				_ = source.Disconnect(cleanupCtx)
			})
			target := connectToTargetMongoDB(t)
			defer func() { _ = target.Disconnect(ctx) }()

			db := testDB + "_finalize_dropped_source_" + tt.dbSuffix
			coll := "users"
			indexName := "dropped_email"
			defer func() { _ = source.Database(db).Drop(ctx) }()
			defer func() { _ = target.Database(db).Drop(ctx) }()

			_, err := source.Database(db).Collection(coll).InsertOne(ctx, bson.D{{"seed", true}})
			require.NoError(t, err)
			_, err = source.Database(db).Collection(coll).Indexes().CreateOne(ctx, mongo.IndexModel{
				Keys:    bson.D{{"email", 1}},
				Options: options.Index().SetName(indexName),
			})
			require.NoError(t, err)
			_, err = target.Database(db).Collection(coll).InsertOne(ctx, bson.D{{"seed", true}})
			require.NoError(t, err)

			keys := mustMarshal(t, bson.D{{"email", 1}})
			entry := indexCatalogEntry{
				IndexSpecification: &mdb.IndexSpecification{
					Name:         indexName,
					KeysDocument: keys,
					Version:      2,
				},
				Inconsistent: true,
			}
			cat := NewCatalog(source, target, mdb.ServerVersion{}, CollisionDropCollections, sel.Resolver{})
			seedUnsuccessfulIndex(cat, db, coll, entry)

			require.NoError(t, source.Database(db).Collection(coll).Drop(ctx))
			if tt.failIndexStats {
				require.NoError(t, source.Database("admin").RunCommand(ctx, bson.D{
					{"configureFailPoint", "failCommand"},
					{"mode", bson.D{{"skip", 1}}},
					{"data", bson.D{{"failCommands", bson.A{"aggregate"}}, {"errorCode", 26}}},
				}).Err())
				t.Cleanup(func() {
					cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()

					_ = source.Database("admin").RunCommand(cleanupCtx, bson.D{
						{"configureFailPoint", "failCommand"},
						{"mode", "off"},
					}).Err()
				})
			}

			report := cat.finalizeUnsuccessful(ctx)

			require.Equal(t, []UnsuccessfulIndex{{
				Namespace: db + "." + coll,
				Name:      indexName,
				Keys:      keys,
				Type:      IndexInconsistent,
				Reason:    finalizeReasonNoLongerPresent,
			}}, report)
			require.Equal(t, entry, catalogIndexByName(t, cat, db, coll, indexName))

			targetDocuments, err := target.Database(db).Collection(coll).CountDocuments(ctx, bson.D{})
			require.NoError(t, err)
			require.EqualValues(t, 1, targetDocuments)

			targetIndexes, err := mdb.ListIndexes(ctx, target, db, coll)
			require.NoError(t, err)
			require.Len(t, targetIndexes, 1)
			require.Equal(t, "_id_", targetIndexes[0].Name)
			require.Nil(t, listedIndexByName(t, ctx, target, db, coll, indexName))
		})
	}
}

//nolint:paralleltest // failCommand is shared by every client of the source process.
func TestFinalizeUnsuccessfulIndexes_ContinuesAfterSourceProbeFailure(t *testing.T) {
	ctx := t.Context()
	source := connectToMongoDB(t)
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		_ = source.Disconnect(cleanupCtx)
	})
	target := connectToTargetMongoDB(t)
	defer func() { _ = target.Disconnect(ctx) }()

	db := testDB + "_finalize_probe_error"
	coll := "users"
	defer func() { _ = source.Database(db).Drop(ctx) }()
	defer func() { _ = target.Database(db).Drop(ctx) }()

	_, err := source.Database(db).Collection(coll).InsertOne(ctx, bson.D{{"seed", true}})
	require.NoError(t, err)
	_, err = target.Database(db).Collection(coll).InsertOne(ctx, bson.D{{"seed", true}})
	require.NoError(t, err)

	cat := NewCatalog(source, target, mdb.ServerVersion{}, CollisionDropCollections, sel.Resolver{})
	probeIndex := &mdb.IndexSpecification{
		Name:         "source_probe_error",
		KeysDocument: mustMarshal(t, bson.D{{"probe", 1}}),
		Version:      2,
	}
	seedUnsuccessfulIndex(cat, db, coll, indexCatalogEntry{
		IndexSpecification: probeIndex,
		Incomplete:         true,
	})
	failedIndex := &mdb.IndexSpecification{
		Name:         "failed_retry",
		KeysDocument: mustMarshal(t, bson.D{{"retry", 1}}),
		Version:      2,
	}
	seedFailedIndex(cat, db, coll, failedIndex)

	require.NoError(t, source.Database("admin").RunCommand(ctx, bson.D{
		{"configureFailPoint", "failCommand"},
		{"mode", bson.D{{"times", 1}}},
		{"data", bson.D{{"failCommands", bson.A{"aggregate"}}, {"errorCode", 2}}},
	}).Err())
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		_ = source.Database("admin").RunCommand(cleanupCtx, bson.D{
			{"configureFailPoint", "failCommand"},
			{"mode", "off"},
		}).Err()
	})

	report := cat.finalizeUnsuccessful(ctx)

	require.Len(t, report, 1)
	require.Equal(t, IndexIncomplete, report[0].Type)
	require.Equal(t, probeIndex.Name, report[0].Name)
	require.Contains(t, report[0].Reason, "list source in-progress index builds")
	require.NotNil(t, listedIndexByName(t, ctx, target, db, coll, failedIndex.Name))
}

// TestFinalizeUnsuccessfulIndexes_CheckpointRace exercises synchronization
// between checkpoint readers and finalize's catalog mutation.
//
// Checkpoint callers hold the catalog read lock while marshaling the live
// catalog map. Successful finalize mutations use the catalog write lock, so
// this test reproduces concurrent readers and a writer under `go test -race`.
func TestFinalizeUnsuccessfulIndexes_CheckpointRace(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := connectToMongoDB(t)
	defer func() { _ = client.Disconnect(ctx) }()

	cat := NewCatalog(client, client, mdb.ServerVersion{}, CollisionDropCollections, sel.Resolver{})

	db := testDB + "_finalize_race"
	coll := "race_coll"
	defer func() { _ = client.Database(db).Drop(ctx) }()

	// Materialize the target collection so createIndexes has a namespace.
	_, err := client.Database(db).Collection(coll).InsertOne(ctx, bson.D{{"seed", time.Now()}})
	require.NoError(t, err)

	// Seed failed entries for indexes that do not yet exist on the collection,
	// so finalize actually creates each one on the target and then writes it
	// back into the catalog map (the write that races the checkpoint reader).
	const numIndexes = 30
	for i := range numIndexes {
		spec := &mdb.IndexSpecification{
			Name:         fmt.Sprintf("idx_%d", i),
			KeysDocument: mustMarshal(t, bson.D{{fmt.Sprintf("f%d", i), 1}}),
			Version:      2,
		}
		seedFailedIndex(cat, db, coll, spec)
	}

	// Reader goroutines mirror PCSM.Checkpoint: hold the read lock while
	// marshaling the checkpoint, which walks the live catalog map.
	stop := make(chan struct{})
	var wg sync.WaitGroup

	const numReaders = 4
	for range numReaders {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}

				cat.LockWrite()
				cp := cat.Checkpoint()
				_, _ = bson.Marshal(cp)
				cat.UnlockWrite()
			}
		})
	}

	// Writer: recreate the failed indexes on the target. Each successful
	// recreate writes the spec back into the catalog map via addIndexesToCatalog
	// under the catalog write lock, serializing against the readers.
	report := cat.finalizeUnsuccessful(ctx)

	close(stop)
	wg.Wait()

	// Every seeded index recreates cleanly, so finalize reports nothing.
	require.Empty(t, report, "expected no unsuccessful-index reports")

	// Confirm each seeded index now exists on the target collection.
	cursor, err := client.Database(db).Collection(coll).Indexes().List(ctx)
	require.NoError(t, err)

	var existing []bson.M
	require.NoError(t, cursor.All(ctx, &existing))

	names := make(map[string]bool, len(existing))
	for _, idx := range existing {
		if name, ok := idx["name"].(string); ok {
			names[name] = true
		}
	}

	for i := range numIndexes {
		require.True(t, names[fmt.Sprintf("idx_%d", i)], "index idx_%d missing on target", i)
	}
}

func TestFinalizeUnsuccessfulIndexes_ReportsAttemptedSourceKeysOnRecreateFailure(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	source := connectToMongoDB(t)
	defer func() { _ = source.Disconnect(ctx) }()
	target := connectToTargetMongoDB(t)
	defer func() { _ = target.Disconnect(ctx) }()

	db := testDB + "_finalize_recreate_error"
	coll := "users"
	indexName := "current_source_keys"
	defer func() { _ = source.Database(db).Drop(ctx) }()
	defer func() { _ = target.Database(db).Drop(ctx) }()

	_, err := source.Database(db).Collection(coll).InsertOne(ctx, bson.D{{"current", 1}})
	require.NoError(t, err)
	_, err = source.Database(db).Collection(coll).Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys:    bson.D{{"current", 1}},
		Options: options.Index().SetName(indexName),
	})
	require.NoError(t, err)
	_, err = target.Database(db).Collection(coll).InsertOne(ctx, bson.D{{"blocker", 1}})
	require.NoError(t, err)
	_, err = target.Database(db).Collection(coll).Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys:    bson.D{{"blocker", 1}},
		Options: options.Index().SetName(indexName),
	})
	require.NoError(t, err)

	cat := NewCatalog(source, target, mdb.ServerVersion{}, CollisionDropCollections, sel.Resolver{})
	seedUnsuccessfulIndex(cat, db, coll, indexCatalogEntry{
		IndexSpecification: &mdb.IndexSpecification{
			Name:         indexName,
			KeysDocument: mustMarshal(t, bson.D{{"legacy", 1}}),
			Version:      2,
		},
		Incomplete: true,
	})

	report := cat.finalizeUnsuccessful(ctx)

	require.Len(t, report, 1)
	require.Equal(t, IndexIncomplete, report[0].Type)
	require.Equal(t, mustMarshal(t, bson.D{{"current", 1}}), report[0].Keys)
}

//nolint:paralleltest // failCommand is shared by every client of the source process.
func TestFinalizeUnsuccessfulIndexes_FailedIndexRetriesStoredSpecWithoutSourceProbe(t *testing.T) {
	ctx := t.Context()
	source := connectToMongoDB(t)
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		_ = source.Disconnect(cleanupCtx)
	})
	target := connectToTargetMongoDB(t)
	defer func() { _ = target.Disconnect(ctx) }()

	db := testDB + "_finalize_failed_no_probe"
	coll := "users"
	indexName := "failed_stored_spec"
	defer func() { _ = target.Database(db).Drop(ctx) }()

	_, err := target.Database(db).Collection(coll).InsertOne(ctx, bson.D{{"email", "a@example.com"}})
	require.NoError(t, err)

	stored := &mdb.IndexSpecification{
		Name:                    indexName,
		KeysDocument:            mustMarshal(t, bson.D{{"email", 1}}),
		Version:                 2,
		PartialFilterExpression: bson.D{{"stored", true}},
	}
	cat := NewCatalog(source, target, mdb.ServerVersion{}, CollisionDropCollections, sel.Resolver{})
	seedFailedIndex(cat, db, coll, stored)

	require.NoError(t, source.Database("admin").RunCommand(ctx, bson.D{
		{"configureFailPoint", "failCommand"},
		{"mode", "alwaysOn"},
		{"data", bson.D{{"failCommands", bson.A{"aggregate"}}, {"errorCode", 2}}},
	}).Err())
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		_ = source.Database("admin").RunCommand(cleanupCtx, bson.D{
			{"configureFailPoint", "failCommand"},
			{"mode", "off"},
		}).Err()
	})

	report := cat.finalizeUnsuccessful(ctx)

	require.Empty(t, report)
	targetIndex := listedIndexByName(t, ctx, target, db, coll, indexName)
	assertPartialFilter(t, targetIndex, "stored")
	require.False(t, catalogIndexByName(t, cat, db, coll, indexName).Unsuccessful())
}

// finalizeUnsuccessful runs finalize's second pass over every unsuccessful
// index the catalog holds.
func (c *Catalog) finalizeUnsuccessful(ctx context.Context) []UnsuccessfulIndex {
	var targets []finalizeTarget

	for _, target := range c.finalizeTargets() {
		if target.index.Unsuccessful() {
			targets = append(targets, target)
		}
	}

	return c.finalizeUnsuccessfulIndexes(ctx, targets)
}

func seedUnsuccessfulIndex(cat *Catalog, db, coll string, entry indexCatalogEntry) {
	dbCat, ok := cat.Databases[db]
	if !ok {
		dbCat = databaseCatalog{Collections: make(map[string]collectionCatalog)}
		cat.Databases[db] = dbCat
	}

	collCat := dbCat.Collections[coll]
	collCat.Indexes = append(collCat.Indexes, entry)
	dbCat.Collections[coll] = collCat
}

func listedIndexByName(
	t *testing.T,
	ctx context.Context,
	client *mongo.Client,
	db, coll, name string,
) *mdb.IndexSpecification {
	t.Helper()

	indexes, err := mdb.ListIndexes(ctx, client, db, coll)
	require.NoError(t, err)

	return findIndexByName(indexes, name)
}

func assertPartialFilter(t *testing.T, spec *mdb.IndexSpecification, field string) {
	t.Helper()
	require.NotNil(t, spec)

	raw, err := bson.Marshal(spec.PartialFilterExpression)
	require.NoError(t, err)
	value := bson.Raw(raw).Lookup(field)
	require.Equal(t, bson.TypeBoolean, value.Type)
	require.True(t, value.Boolean())
}

func catalogIndexByName(t *testing.T, cat *Catalog, db, coll, name string) indexCatalogEntry {
	t.Helper()

	for _, index := range cat.Databases[db].Collections[coll].Indexes {
		if index.Name == name {
			return index
		}
	}

	t.Fatalf("index %q missing from catalog", name)

	return indexCatalogEntry{}
}

// seedFailedIndex appends a failed unsuccessful-index entry to the catalog.
// It mirrors seedIndex but marks the entry Failed so that
// finalizeUnsuccessfulIndexes takes the unconditional-recreate path (which
// skips the source recheck and only touches the target).
func seedFailedIndex(cat *Catalog, db, coll string, spec *mdb.IndexSpecification) {
	seedUnsuccessfulIndex(cat, db, coll, indexCatalogEntry{IndexSpecification: spec, Failed: true})
}
