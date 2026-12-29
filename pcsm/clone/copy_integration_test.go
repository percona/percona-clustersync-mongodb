//go:build integration

package clone_test

import (
	"context"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/pcsm/clone"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

// TestCopyCountsProcessedDocuments checks the document count a copy reports
// when a batch is retried or finds documents already on the target. A batch
// that succeeds counts all its documents once, and a failed one counts none.
//
//nolint:paralleltest // Drives a server-global failpoint on the shared target.
func TestCopyCountsProcessedDocuments(t *testing.T) {
	const (
		numDocs = 10
		appName = "pcsm422"
	)

	for _, tt := range []struct {
		name string
		// seeded is how many of the batch's documents are on the target first.
		seeded int
		// wceCode is the write concern error the first insert returns; 0 for none.
		wceCode      int32
		wantErr      bool
		wantCount    int
		wantAttempts int32
	}{
		{"complete insert, then a transient write concern error", 0, 189, false, numDocs, 2},
		{"partial insert, then a transient write concern error", numDocs / 2, 189, false, numDocs, 2},
		{"documents already on the target", numDocs / 2, 0, false, numDocs, 1},
		{"non-transient write concern error", 0, 64, true, 0, 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()

			source := connect(ctx, t, sourceURI)
			defer func() { require.NoError(t, source.Disconnect(ctx)) }()
			admin := connect(ctx, t, targetURI)
			defer func() { require.NoError(t, admin.Disconnect(ctx)) }()

			// The copy's target client counts insert attempts. The failpoint
			// matches its app name only, so seeding is not affected.
			var attempts atomic.Int32
			target, err := mongo.Connect(options.Client().ApplyURI(targetURI).
				SetAppName(appName).
				SetMonitor(&event.CommandMonitor{
					Started: func(_ context.Context, e *event.CommandStartedEvent) {
						if e.CommandName == "insert" {
							attempts.Add(1)
						}
					},
				}))
			require.NoError(t, err)
			defer func() { require.NoError(t, target.Disconnect(ctx)) }()

			ns := catalog.Namespace{Database: "pcsm422_" + bson.NewObjectID().Hex(), Collection: "data"}
			defer func() { require.NoError(t, source.Database(ns.Database).Drop(ctx)) }()
			defer func() { require.NoError(t, admin.Database(ns.Database).Drop(ctx)) }()

			docs := make([]any, numDocs)
			for i := range docs {
				docs[i] = bson.D{{"_id", i}}
			}
			_, err = source.Database(ns.Database).Collection(ns.Collection).InsertMany(ctx, docs)
			require.NoError(t, err)
			if tt.seeded > 0 {
				_, err = admin.Database(ns.Database).Collection(ns.Collection).InsertMany(ctx, docs[:tt.seeded])
				require.NoError(t, err)
			}

			if tt.wceCode != 0 {
				require.NoError(t, admin.Database("admin").RunCommand(ctx, bson.D{
					{"configureFailPoint", "failCommand"},
					{"mode", bson.D{{"times", 1}}},
					{"data", bson.D{
						{"failCommands", bson.A{"insert"}},
						{"appName", appName},
						{"writeConcernError", bson.D{{"code", tt.wceCode}, {"errmsg", "injected"}}},
						{"errorLabels", bson.A{}},
					}},
				}).Err())
				defer func() {
					require.NoError(t, admin.Database("admin").RunCommand(context.WithoutCancel(ctx), bson.D{
						{"configureFailPoint", "failCommand"}, {"mode", "off"},
					}).Err())
				}()
			}

			spec, err := mdb.GetCollectionSpec(ctx, source, ns.Database, ns.Collection)
			require.NoError(t, err)

			cm := clone.NewCopyManager(source, target, sel.Resolver{},
				clone.CopyManagerOptions{NumReadWorkers: 1, NumInsertWorkers: 1})
			defer cm.Close()

			var count int
			copied, copyErr := cm.Copy(ctx, ns, spec, func(documents int, _ uint64) { count += documents })

			require.Equal(t, tt.wantAttempts, attempts.Load(), "insert attempts")
			require.Equal(t, tt.wantCount, count, "reported documents")
			require.Equal(t, int64(tt.wantCount), copied.Documents, "documents in the result")
			if tt.wantErr {
				require.Error(t, copyErr)

				return
			}
			require.NoError(t, copyErr)

			onTarget, err := admin.Database(ns.Database).Collection(ns.Collection).CountDocuments(ctx, bson.D{})
			require.NoError(t, err)
			require.Equal(t, int64(numDocs), onTarget)
		})
	}
}

// TestCopy_NaNInID copies whole documents whatever NaN their _id holds. A range
// of numbers doesn't match a numeric NaN, so the copy reads that document apart
// from the others. NaN in a string or in a subdocument is a value like any other.
//
//nolint:paralleltest // Shares the source and target containers.
func TestCopy_NaNInID(t *testing.T) {
	decimalNaN, parseErr := bson.ParseDecimal128("NaN")
	require.NoError(t, parseErr)

	for _, tt := range []struct {
		name string
		ids  []any
	}{
		{"a number, first", []any{math.NaN(), 1, 2}},
		{"a number, after null", []any{nil, math.NaN(), 1}},
		{"a number, before other types", []any{math.NaN(), 1.5, "a", bson.NewObjectID()}},
		{"a number, alone", []any{math.NaN()}},
		{"a decimal", []any{decimalNaN, 1, 2.5}},
		{"a string, first", []any{"NaN", "b", "c"}},
		{"a string, last", []any{"A", "B", "NaN"}},
		{"a string, alone", []any{"NaN"}},
		{"in a subdocument", []any{bson.D{{"a", math.NaN()}}, bson.D{{"a", 1}}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()

			source := connect(ctx, t, sourceURI)
			defer func() { require.NoError(t, source.Disconnect(ctx)) }()
			target := connect(ctx, t, targetURI)
			defer func() { require.NoError(t, target.Disconnect(ctx)) }()

			ns := catalog.Namespace{Database: "nan_" + bson.NewObjectID().Hex(), Collection: "data"}
			defer func() { require.NoError(t, source.Database(ns.Database).Drop(ctx)) }()
			defer func() { require.NoError(t, target.Database(ns.Database).Drop(ctx)) }()

			docs := make([]any, len(tt.ids))
			for i, id := range tt.ids {
				docs[i] = bson.D{{"_id", id}, {"i", i}}
			}
			_, err := source.Database(ns.Database).Collection(ns.Collection).InsertMany(ctx, docs)
			require.NoError(t, err)

			spec, err := mdb.GetCollectionSpec(ctx, source, ns.Database, ns.Collection)
			require.NoError(t, err)

			cm := clone.NewCopyManager(source, target, sel.Resolver{}, clone.CopyManagerOptions{})
			defer cm.Close()

			copied, err := cm.Copy(ctx, ns, spec, func(int, uint64) {})
			require.NoError(t, err)
			require.False(t, copied.Lost)

			contents := func(m *mongo.Client) []string {
				cur, findErr := m.Database(ns.Database).Collection(ns.Collection).Find(ctx, bson.D{})
				require.NoError(t, findErr)
				var docs []bson.Raw
				require.NoError(t, cur.All(ctx, &docs))

				got := make([]string, len(docs))
				for i, doc := range docs {
					got[i] = doc.String()
				}

				return got
			}
			require.ElementsMatch(t, contents(source), contents(target))
		})
	}
}

// copyDisruption disrupts the copy of a source collection with two segments. The
// second read begins once the first insert has.
type copyDisruption struct {
	// dropped drops the source collection before the second read. The first insert
	// goes on only after that read failed.
	dropped bool
	// refused makes the target refuse every insert. When there are two, the first
	// goes on once the second has begun, and the second only once it is canceled.
	refused bool
	// canceled cancels the copy during the first insert.
	canceled bool
	// canceledAfter cancels it once the first insert landed, before the second
	// read: no insert fails then.
	canceledAfter bool
}

// copyDisruptor carries out a [copyDisruption] from the copy's own commands.
type copyDisruptor struct {
	copyDisruption

	drop   func() error
	cancel context.CancelFunc

	reads         atomic.Int32
	inserts       atomic.Int32
	inserting     atomic.Int32 // inserts without an answer yet
	insertStarted chan struct{}
	secondStarted chan struct{}
	readFailed    chan struct{}
	dropErr       chan error
}

func (d *copyDisruptor) sourceMonitor() *event.CommandMonitor {
	return &event.CommandMonitor{
		Started: func(ctx context.Context, e *event.CommandStartedEvent) {
			// Only the read of a segment includes its lower bound.
			if !strings.Contains(e.Command.String(), "$gte") || d.reads.Add(1) != 2 {
				return
			}

			waitFor(ctx, d.insertStarted)

			if d.canceledAfter {
				<-ctx.Done()
			}
			if d.dropped {
				d.dropErr <- d.drop()
			}
		},
		Failed: func(context.Context, *event.CommandFailedEvent) {
			if d.dropped {
				close(d.readFailed)
			}
		},
	}
}

func (d *copyDisruptor) targetMonitor() *event.CommandMonitor {
	answered := func(command string) {
		if command == "insert" {
			d.inserting.Add(-1)
		}
	}

	return &event.CommandMonitor{
		Started: func(ctx context.Context, e *event.CommandStartedEvent) {
			if e.CommandName != "insert" {
				return
			}

			d.inserting.Add(1)
			overlap := d.refused && !d.dropped

			switch d.inserts.Add(1) {
			case 1:
				close(d.insertStarted)

				if d.canceled {
					d.cancel()
				}
				if d.dropped {
					waitFor(ctx, d.readFailed)
				}
				if overlap {
					waitFor(ctx, d.secondStarted)
				}
			case 2:
				if overlap {
					close(d.secondStarted)
					<-ctx.Done()
				}
			}
		},
		Succeeded: func(_ context.Context, e *event.CommandSucceededEvent) { answered(e.CommandName) },
		Failed:    func(_ context.Context, e *event.CommandFailedEvent) { answered(e.CommandName) },
	}
}

func waitFor(ctx context.Context, done <-chan struct{}) {
	select {
	case <-done:
	case <-ctx.Done():
	}
}

// TestCopy_Outcome checks what a copy tells its caller. Whatever the outcome, no
// insert runs after the copy returned, and the manager copies the next collection
// whole.
//
//nolint:paralleltest // Shares the source and target containers.
func TestCopy_Outcome(t *testing.T) {
	for _, tt := range []struct {
		name       string
		disruption copyDisruption
		wantLost   bool
		wantDocs   int64
		wantErr    string
	}{
		{"whole", copyDisruption{}, false, 2 * segmentDocs, ""},
		{"lost with an insert on its way", copyDisruption{dropped: true}, true, segmentDocs, ""},
		// The error is the first one, not a cancel it caused.
		{"failed insert", copyDisruption{refused: true}, false, 0, "is a view, not a collection"},
		{
			"failed insert of a lost collection",
			copyDisruption{dropped: true, refused: true},
			true, 0, "is a view, not a collection",
		},
		{"canceled during an insert", copyDisruption{canceled: true}, false, 0, "context canceled"},
		{
			"canceled between two inserts",
			copyDisruption{canceledAfter: true},
			false, segmentDocs, "context canceled",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()

			copyCtx, cancelCopy := context.WithCancel(ctx)
			defer cancelCopy()

			ns := catalog.Namespace{Database: "outcome_" + bson.NewObjectID().Hex(), Collection: "data"}
			next := catalog.Namespace{Database: ns.Database, Collection: "next"}

			sourceAdmin := connect(ctx, t, sourceURI)
			defer func() { require.NoError(t, sourceAdmin.Disconnect(ctx)) }()
			sourceDB := sourceAdmin.Database(ns.Database)
			defer func() { require.NoError(t, sourceDB.Drop(ctx)) }()

			targetAdmin := connect(ctx, t, targetURI)
			defer func() { require.NoError(t, targetAdmin.Disconnect(ctx)) }()
			targetDB := targetAdmin.Database(ns.Database)
			defer func() { require.NoError(t, targetDB.Drop(ctx)) }()

			disruptor := &copyDisruptor{
				copyDisruption: tt.disruption,
				drop:           func() error { return sourceDB.Collection(ns.Collection).Drop(ctx) },
				cancel:         cancelCopy,
				insertStarted:  make(chan struct{}),
				secondStarted:  make(chan struct{}),
				readFailed:     make(chan struct{}),
				dropErr:        make(chan error, 1),
			}
			source := connectWithMonitor(ctx, t, sourceURI, disruptor.sourceMonitor())
			defer func() { require.NoError(t, source.Disconnect(ctx)) }()
			target := connectWithMonitor(ctx, t, targetURI, disruptor.targetMonitor())
			defer func() { require.NoError(t, target.Disconnect(ctx)) }()

			spec := seedTwoSegments(ctx, t, sourceDB.Collection(ns.Collection))
			nextSpec := seedTwoSegments(ctx, t, sourceDB.Collection(next.Collection))

			if tt.disruption.refused {
				require.NoError(t, targetDB.CreateView(ctx, ns.Collection, "none", mongo.Pipeline{}))
			}

			cm := clone.NewCopyManager(source, target, sel.Resolver{},
				clone.CopyManagerOptions{NumReadWorkers: 1, NumInsertWorkers: 2})
			defer cm.Close()

			var reported int64
			copied, err := cm.Copy(copyCtx, ns, spec, func(documents int, _ uint64) {
				reported += int64(documents)

				if tt.disruption.canceledAfter {
					cancelCopy()
				}
			})

			require.Zero(t, disruptor.inserting.Load(), "inserts after the copy returned")
			require.Equal(t, tt.wantLost, copied.Lost)
			require.Equal(t, tt.wantDocs, copied.Documents)
			require.Equal(t, tt.wantDocs, reported, "documents reported on the way")

			if tt.disruption.dropped {
				require.NoError(t, <-disruptor.dropErr)
			}

			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
				require.Equal(t, tt.wantDocs, countDocs(ctx, t, targetDB.Collection(ns.Collection)))
			}

			copied, err = cm.Copy(ctx, next, nextSpec, func(int, uint64) {})
			require.NoError(t, err)
			require.False(t, copied.Lost)
			require.Equal(t, int64(2*segmentDocs), countDocs(ctx, t, targetDB.Collection(next.Collection)))
		})
	}
}

// TestCopy_FailsBesideStalledInsert checks that a failing copy returns its error
// while another copy's insert holds the only insert worker: the caller cancels the
// other copies with that error.
//
//nolint:paralleltest // Drives a server-global failpoint on the shared source.
func TestCopy_FailsBesideStalledInsert(t *testing.T) {
	const appName = "copy_stalled_insert"

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	dbName := "stalled_" + bson.NewObjectID().Hex()
	stalled := catalog.Namespace{Database: dbName, Collection: "stalled"}
	failing := catalog.Namespace{Database: dbName, Collection: "failing"}

	sourceAdmin := connect(ctx, t, sourceURI)
	defer func() { require.NoError(t, sourceAdmin.Disconnect(ctx)) }()
	defer func() { require.NoError(t, sourceAdmin.Database(dbName).Drop(ctx)) }()

	setFailPoint := func(ctx context.Context, mode any) error {
		return sourceAdmin.Database("admin").RunCommand(ctx, bson.D{
			{"configureFailPoint", "failCommand"},
			{"mode", mode},
			{"data", bson.D{
				{"failCommands", bson.A{"aggregate"}},
				{"appName", appName},
				{"errorCode", 2},
			}},
		}).Err()
	}
	defer func() { require.NoError(t, setFailPoint(context.WithoutCancel(ctx), "off")) }()

	// The second segment of the failing collection can't be read.
	var reads atomic.Int32
	failPointErr := make(chan error, 1)
	source, err := mongo.Connect(options.Client().ApplyURI(sourceURI).
		SetAppName(appName).
		SetMonitor(&event.CommandMonitor{
			Started: func(_ context.Context, e *event.CommandStartedEvent) {
				name, _ := e.Command.Lookup("aggregate").StringValueOK()
				if name == failing.Collection && strings.Contains(e.Command.String(), "$gte") && reads.Add(1) == 2 {
					failPointErr <- setFailPoint(ctx, bson.D{{"times", 1}})
				}
			},
		}))
	require.NoError(t, err)
	defer func() { require.NoError(t, source.Disconnect(ctx)) }()

	var once sync.Once
	insertStarted := make(chan struct{})
	release := make(chan struct{})
	target := connectWithMonitor(ctx, t, targetURI, &event.CommandMonitor{
		Started: func(_ context.Context, e *event.CommandStartedEvent) {
			if e.CommandName == "insert" {
				once.Do(func() { close(insertStarted) })
				waitFor(ctx, release)
			}
		},
	})
	defer func() { require.NoError(t, target.Disconnect(ctx)) }()
	defer func() { require.NoError(t, target.Database(dbName).Drop(ctx)) }()

	stalledSpec := seedTwoSegments(ctx, t, sourceAdmin.Database(dbName).Collection(stalled.Collection))
	failingSpec := seedTwoSegments(ctx, t, sourceAdmin.Database(dbName).Collection(failing.Collection))

	cm := clone.NewCopyManager(source, target, sel.Resolver{},
		clone.CopyManagerOptions{NumReadWorkers: 2, NumInsertWorkers: 1})
	defer cm.Close()

	stalledErr := make(chan error, 1)
	go func() {
		_, copyErr := cm.Copy(ctx, stalled, stalledSpec, func(int, uint64) {})
		stalledErr <- copyErr
	}()
	waitFor(ctx, insertStarted)

	failingErr := make(chan error, 1)
	go func() {
		_, copyErr := cm.Copy(ctx, failing, failingSpec, func(int, uint64) {})
		failingErr <- copyErr
	}()

	waited := false

	select {
	case err = <-failingErr:
		close(release)
	case <-time.After(10 * time.Second):
		waited = true
		close(release)
		err = <-failingErr
	}

	require.NoError(t, <-stalledErr)
	require.NotEmpty(t, failPointErr, "the second segment was never read")
	require.NoError(t, <-failPointErr)
	require.ErrorContains(t, err, "failCommand")
	require.False(t, waited, "the failing copy waited for the other one's insert")
	require.Equal(t, int64(2*segmentDocs), countDocs(ctx, t, target.Database(dbName).Collection(stalled.Collection)))
}

// segmentDocs is how many documents seedTwoSegments puts in a segment.
const segmentDocs = 3

// seedTwoSegments fills coll with documents of two _id types, which a copy reads as
// a segment each.
func seedTwoSegments(ctx context.Context, t *testing.T, coll *mongo.Collection) *mdb.CollectionSpecification {
	t.Helper()

	docs := make([]any, 0, 2*segmentDocs)
	for i := range segmentDocs {
		docs = append(docs, bson.D{{"_id", i}}, bson.D{{"_id", strconv.Itoa(i)}})
	}

	_, err := coll.InsertMany(ctx, docs)
	require.NoError(t, err)

	spec, err := mdb.GetCollectionSpec(ctx, coll.Database().Client(), coll.Database().Name(), coll.Name())
	require.NoError(t, err)

	return spec
}
