package clone_test

import (
	"container/list"
	"context"
	"fmt"
	"io"
	"os"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/dustin/go-humanize"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"golang.org/x/sync/errgroup"

	"github.com/percona/percona-clustersync-mongodb/config"
	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
)

func BenchmarkRead(b *testing.B) {
	ctx := b.Context()

	ns := getNamespace()
	mc, err := mdb.Connect(ctx, getSourceURI(), &config.Config{})
	if err != nil {
		b.Fatal(err)
	}
	defer mc.Disconnect(ctx) //nolint:errcheck // The benchmark is done; nothing depends on it.

	stats, _ := mdb.GetCollStats(ctx, mc, ns.Database, ns.Collection, nil)
	b.Logf("read size %s\n", humanize.Bytes(uint64(stats.Size))) //nolint:gosec // A collection size is not negative.

	if stats.AvgObjSize == 0 {
		b.Fatal("zero AvgObjSize")
	}

	file, err := os.Create(ns.String() + ".bson")
	if err != nil {
		b.Fatal(err)
	}
	defer file.Close()

	mcoll := mc.Database(ns.Database).Collection(ns.Collection)
	//nolint:gosec // Set by the developer; a useful size fits an int32.
	cur, err := mcoll.Find(ctx, bson.D{}, options.Find().SetBatchSize(int32(getReadBatchSize())))
	if err != nil {
		b.Fatal(err)
	}
	defer cur.Close(ctx)

	b.ResetTimer()

	for cur.Next(ctx) {
		n, writeErr := file.Write(cur.Current)
		if writeErr != nil {
			b.Fatal(writeErr)
		}
		if n != len(cur.Current) {
			b.Fatal(io.ErrShortWrite)
		}
	}

	err = cur.Err()
	if err != nil {
		b.Fatal(err)
	}

	err = file.Close()
	if err != nil {
		b.Fatal(err)
	}
}

func getSourceURI() string {
	s := os.Getenv("PCSM_SOURCE_URI")
	if s == "" {
		panic("PCSM_SOURCE_URI is empty")
	}

	return s
}

func getReadBatchSize() int {
	size, err := humanize.ParseBytes(os.Getenv("PCSM_TEST_READ_BACTH_SIZE"))
	if err != nil {
		panic(fmt.Sprintf("PCSM_TEST_READ_BACTH_SIZE: %v", err))
	}

	size = max(size, 1)

	return int(size) //nolint:gosec // Set by the developer; a useful size fits an int.
}

func BenchmarkInsert(b *testing.B) {
	ctx := b.Context()

	ns := getNamespace()
	mc, err := mdb.Connect(ctx, getTargetURI(), &config.Config{})
	if err != nil {
		b.Fatal(err)
	}
	defer mc.Disconnect(ctx) //nolint:errcheck // The benchmark is done; nothing depends on it.

	file, err := os.Open(ns.String() + ".bson")
	if err != nil {
		b.Fatal(err)
	}
	defer file.Close()

	stats, _ := file.Stat()
	b.Logf("insert size %s\n", humanize.Bytes(uint64(stats.Size()))) //nolint:gosec // A file size is not negative.

	mcoll := mc.Database(ns.Database).Collection(ns.Collection)
	mcoll.Drop(ctx) //nolint:errcheck // insertBatches accepts the duplicates a failed drop leaves.

	insertOptions := options.InsertMany().SetBypassDocumentValidation(true).SetOrdered(false)

	all, err := readInsertBatches(file, getInsertBatchSize())
	if err != nil {
		b.Fatal(err)
	}

	file.Close()

	concurrency := getNumInsertWorker()
	docCh := make(chan []any, concurrency)
	grp, grpCtx := errgroup.WithContext(ctx)

	for range concurrency {
		grp.Go(func() error {
			return insertBatches(grpCtx, mcoll, docCh, insertOptions)
		})
	}

	b.ResetTimer()

	sendBatches(grpCtx, all, docCh)
	close(docCh)

	err = grp.Wait()
	if err != nil {
		b.Fatal(err)
	}
}

func getTargetURI() string {
	s := os.Getenv("PCSM_TARGET_URI")
	if s == "" {
		panic("PCSM_TARGET_URI is empty")
	}

	return s
}

// readInsertBatches splits the BSON documents of r into batches within the
// server's write limits.
func readInsertBatches(r io.Reader, batchSize int) (*list.List, error) {
	batches := list.New()
	size := 0
	docs := make([]any, 0, batchSize)

	for {
		raw, err := bson.ReadDocument(r)
		if errors.Is(err, io.EOF) {
			break
		}

		if err != nil {
			return nil, errors.Wrap(err, "read document")
		}

		if size+len(raw) > config.MaxWriteBatchSizeBytes || len(docs) >= batchSize {
			batches.PushBack(docs)

			docs = make([]any, 0, batchSize)
			size = 0
		}

		docs = append(docs, raw)
		size += len(raw)
	}

	if len(docs) != 0 {
		batches.PushBack(docs)
	}

	return batches, nil
}

func getInsertBatchSize() int {
	size, err := humanize.ParseBytes(os.Getenv("PCSM_TEST_INSERT_BACTH_SIZE"))
	if err != nil {
		panic(fmt.Sprintf("PCSM_TEST_INSERT_BACTH_SIZE: %v", err))
	}

	size = max(size, 1)

	return int(size) //nolint:gosec // Set by the developer; a useful size fits an int.
}

func getNumInsertWorker() int {
	num, err := strconv.Atoi(os.Getenv("PCSM_TEST_NUM_INSERT_WORKER"))
	if err != nil {
		panic(fmt.Sprintf("PCSM_TEST_NUM_INSERT_WORKER: %v", err))
	}

	if num < 1 {
		num = runtime.NumCPU()
	}

	return num
}

func insertBatches(
	ctx context.Context, mcoll *mongo.Collection, batches <-chan []any,
	opts *options.InsertManyOptionsBuilder,
) error {
	for docs := range batches {
		_, err := mcoll.InsertMany(ctx, docs, opts)
		if err != nil && !mongo.IsDuplicateKeyError(err) {
			return errors.Wrap(err, "insert batch")
		}
	}

	return nil
}

// sendBatches moves batches to docCh until none is left or ctx ends, which
// happens when a worker fails: nobody may read docCh anymore.
func sendBatches(ctx context.Context, batches *list.List, docCh chan<- []any) {
	for el := batches.Front(); el != nil; el = batches.Front() {
		docs := batches.Remove(el).([]any) //nolint:forcetypeassert // readInsertBatches stores only []any.

		select {
		case docCh <- docs:
		case <-ctx.Done():
			return
		}
	}
}

func getNamespace() catalog.Namespace {
	s := os.Getenv("PCSM_TEST_NAMESPACE")
	if s == "" {
		panic("PCSM_TEST_NAMESPACE is empty")
	}

	db, coll, _ := strings.Cut(s, ".")
	if db == "" || coll == "" {
		panic("PCSM_TEST_NAMESPACE contains invalid namespace")
	}

	return catalog.Namespace{Database: db, Collection: coll}
}
