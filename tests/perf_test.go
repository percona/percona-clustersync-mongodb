// go test -run="^$" -bench=. -benchmem -benchtime=30s ./...
package perf_test

import (
	"context"
	"math/rand"
	"os"
	"testing"
	"time"

	"github.com/dustin/go-humanize"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/percona/percona-clustersync-mongodb/config"
	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/mdb"
)

var seed = time.Now().Unix() //nolint:gochecknoglobals // One seed per run, shared by the benchmarks.

// BenchmarkInsertOne repeatedly inserts the same _id, accepting duplicate-key errors.
func BenchmarkInsertOne(b *testing.B) {
	mongodbURI := os.Getenv("TEST_TARGET_URI")
	if mongodbURI == "" {
		b.Fatal("no MongoDB URI provided")
	}

	client, err := mdb.Connect(b.Context(), mongodbURI, &config.Config{})
	if err != nil {
		b.Fatalf("Failed to connect to MongoDB: %v", err)
	}
	defer client.Disconnect(b.Context()) //nolint:errcheck // The benchmark is done; nothing depends on it.

	collection := client.Database("db_0").Collection("coll_0")
	collection.Drop(b.Context()) //nolint:errcheck // The benchmark accepts a document that is already there.

	payload := make([]byte, humanize.KiByte)
	rnd := rand.New(rand.NewSource(seed)) //nolint:gosec // Filler data needs no secure source.
	rnd.Read(payload)

	id := bson.NewObjectID()
	doc := map[string]any{
		"_id":  id,
		"data": payload,
	}

	b.ResetTimer()

	for b.Loop() {
		_, err := collection.InsertOne(b.Context(), doc)
		if err != nil && !mongo.IsDuplicateKeyError(err) {
			b.Fatalf("Failed to insert document: %v", err)
		}
	}
}

// BenchmarkReplaceOne repeatedly upserts the same document in MongoDB.
func BenchmarkReplaceOne(b *testing.B) {
	mongodbURI := os.Getenv("TEST_TARGET_URI")
	if mongodbURI == "" {
		b.Fatal("no MongoDB URI provided")
	}

	cfg := &config.Config{}
	client, err := mdb.Connect(b.Context(), mongodbURI, cfg)
	if err != nil {
		b.Fatalf("Failed to connect to MongoDB: %v", err)
	}
	defer client.Disconnect(b.Context()) //nolint:errcheck // The benchmark is done; nothing depends on it.

	collection := client.Database("db_0").Collection("coll_0")
	collection.Drop(b.Context()) //nolint:errcheck // The benchmark replaces a document that is already there.

	payload := make([]byte, humanize.KiByte)
	rnd := rand.New(rand.NewSource(seed)) //nolint:gosec // Filler data needs no secure source.
	rnd.Read(payload)

	id := bson.NewObjectID()
	key := bson.D{{"_id", id}}
	doc := map[string]any{
		"_id":  id,
		"data": payload,
	}

	b.ResetTimer()

	for b.Loop() {
		_, err := collection.ReplaceOne(b.Context(), key, doc, options.Replace().SetUpsert(true))
		if err != nil && !mongo.IsDuplicateKeyError(err) {
			b.Fatalf("Failed to insert document: %v", err)
		}
	}
}

// Benchmark_NoIndex benchmarks copying documents without a secondary index.
func Benchmark_NoIndex(b *testing.B) {
	performIndexTest(b, performIndexTestOptions{NoIndex: true})
}

// Benchmark_UniquePostBuild benchmarks copying documents with a non-unique secondary index,
// then converting it to unique after the copy.
func Benchmark_UniquePostBuild(b *testing.B) {
	performIndexTest(b, performIndexTestOptions{PostBuild: true})
}

// Benchmark_UniquePrepared benchmarks the performance of copying documents with a prepared unique
// index.
func Benchmark_UniquePrepared(b *testing.B) {
	performIndexTest(b, performIndexTestOptions{Prepared: true})
}

// Benchmark_UniquePreBuild benchmarks copying documents with a unique secondary index
// created before the copy.
func Benchmark_UniquePreBuild(b *testing.B) {
	performIndexTest(b, performIndexTestOptions{PreBuild: true})
}

type performIndexTestOptions struct {
	NoIndex   bool
	PreBuild  bool
	Prepared  bool
	PostBuild bool
}

// performIndexTest performs the index test based on the provided options.
func performIndexTest(b *testing.B, opts performIndexTestOptions) {
	b.Helper()

	ctx := b.Context()

	source := connect(b, "TEST_SOURCE_URI")
	defer source.Disconnect(ctx) //nolint:errcheck // The benchmark is done; nothing depends on it.

	target := connect(b, "TEST_TARGET_URI")
	defer target.Disconnect(ctx) //nolint:errcheck // The benchmark is done; nothing depends on it.

	b.ResetTimer()

	for b.Loop() {
		b.StopTimer()

		collection := target.Database("db_0").Collection("coll_0")

		err := collection.Drop(ctx)
		if err != nil {
			b.Fatalf("Failed to drop collection: %v", err)
		}

		b.StartTimer()

		if !opts.NoIndex {
			runCommand(b, target, "create index", bson.D{
				{"createIndexes", "coll_0"},
				{"indexes", bson.A{
					bson.D{
						{"key", bson.D{{"n", 1}}},
						{"name", "n_1"},
						{"prepareUnique", opts.Prepared},
						{"unique", opts.PreBuild},
					},
				}},
			})
		}

		totalSize, err := copyDocuments(b, source, target, "db_0", "coll_0")
		if err != nil {
			b.Fatalf("Failed to copy documents: %v", err)
		}

		if opts.PostBuild {
			runCommand(b, target, "set prepareUnique", bson.D{
				{"collMod", "coll_0"},
				{"index", bson.D{{"name", "n_1"}, {"prepareUnique", true}}},
			})
		}

		if opts.PostBuild || opts.Prepared {
			runCommand(b, target, "set unique", bson.D{
				{"collMod", "coll_0"},
				{"index", bson.D{{"name", "n_1"}, {"unique", true}}},
			})
		}

		b.SetBytes(totalSize)
	}
}

// connect connects to the deployment whose URI is in the environment variable env.
func connect(b *testing.B, env string) *mongo.Client {
	b.Helper()

	uri := os.Getenv(env)
	if uri == "" {
		b.Fatalf("no MongoDB URI provided in %s", env)
	}

	client, err := mdb.Connect(b.Context(), uri, &config.Config{})
	if err != nil {
		b.Fatalf("Failed to connect to MongoDB: %v", err)
	}

	return client
}

func runCommand(b *testing.B, client *mongo.Client, name string, command bson.D) {
	b.Helper()

	err := client.Database("db_0").RunCommand(b.Context(), command).Err()
	if err != nil {
		b.Fatalf("Failed to %s: %v", name, err)
	}
}

// copyDocuments copies documents from the source to the target MongoDB collection.
func copyDocuments(b *testing.B, source, target *mongo.Client, db, coll string) (int64, error) {
	b.Helper()

	ctx, cancel := context.WithCancel(b.Context())
	defer cancel()

	collStats, err := mdb.GetCollStats(ctx, source, db, coll, nil)
	if err != nil {
		return 0, errors.Wrap(err, "collStats")
	}

	if collStats.Count == 0 {
		return 0, nil
	}

	averageDocumentSize := int(collStats.AvgObjSize)
	maxWriteCount := config.MaxWriteBatchSizeBytes / averageDocumentSize
	maxReadCount := maxWriteCount

	documentCh := make(chan bson.Raw, maxWriteCount)
	doneCh := make(chan insertOutcome, 1)

	go func() {
		size, insertErr := insertDocuments(ctx, target.Database(db).Collection(coll), documentCh, maxReadCount)
		doneCh <- insertOutcome{size, insertErr}
	}()

	cur, err := source.Database(db).Collection(coll).
		//nolint:gosec // At most MaxWriteBatchSizeBytes, which fits an int32.
		Find(ctx, bson.D{}, options.Find().SetBatchSize(int32(maxReadCount)))
	if err != nil {
		return 0, errors.Wrap(err, "open cursor")
	}
	defer cur.Close(ctx)

	for cur.Next(ctx) {
		documentCh <- cur.Current
	}

	close(documentCh)

	err = cur.Err()
	if err != nil {
		return 0, errors.Wrap(err, "cursor")
	}

	inserted := <-doneCh

	return inserted.size, errors.Wrap(inserted.err, "insert documents")
}

// insertOutcome is what [insertDocuments] returned.
type insertOutcome struct {
	size int64
	err  error
}

// insertDocuments inserts the documents of documentCh in batches of at most
// maxCount and returns the bytes inserted.
func insertDocuments(
	ctx context.Context, coll *mongo.Collection, documentCh <-chan bson.Raw, maxCount int,
) (int64, error) {
	insertOptions := options.InsertMany().SetOrdered(false)
	totalSize := int64(0)
	batch := make([]any, 0, maxCount)
	batchSize := 0

	for doc := range documentCh {
		if len(batch) == maxCount || batchSize+len(doc) > config.MaxWriteBatchSizeBytes {
			_, err := coll.InsertMany(ctx, batch, insertOptions)
			if err != nil {
				return totalSize, errors.Wrap(err, "insert batch")
			}

			totalSize += int64(batchSize)
			batch = batch[:0]
			batchSize = 0
		}

		batch = append(batch, doc)
		batchSize += len(doc)
	}

	if len(batch) == 0 {
		return totalSize, nil
	}

	_, err := coll.InsertMany(ctx, batch, insertOptions)
	if err != nil {
		return totalSize, errors.Wrap(err, "insert batch")
	}

	return totalSize + int64(batchSize), nil
}
