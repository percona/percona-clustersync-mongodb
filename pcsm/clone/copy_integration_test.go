//go:build integration

package clone_test

import (
	"context"
	"math"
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

			cm := clone.NewCopyManager(ctx, source, target, sel.Resolver{},
				clone.CopyManagerOptions{NumReadWorkers: 1, NumInsertWorkers: 1})
			defer cm.Close()

			var count int
			var copyErr error
			for update := range cm.Start(ctx, ns, spec) {
				count += update.Count
				if update.Err != nil {
					copyErr = update.Err
				}
			}

			require.Equal(t, tt.wantAttempts, attempts.Load(), "insert attempts")
			require.Equal(t, tt.wantCount, count, "reported documents")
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
	decimalNaN, err := bson.ParseDecimal128("NaN")
	require.NoError(t, err)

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

			cm := clone.NewCopyManager(ctx, source, target, sel.Resolver{}, clone.CopyManagerOptions{})
			defer cm.Close()

			for update := range cm.Start(ctx, ns, spec) {
				require.NoError(t, update.Err)
			}

			contents := func(m *mongo.Client) []string {
				cur, err := m.Database(ns.Database).Collection(ns.Collection).Find(ctx, bson.D{})
				require.NoError(t, err)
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
