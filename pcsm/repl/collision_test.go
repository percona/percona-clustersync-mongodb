package repl //nolint:testpackage // Exercises dispatcher failure and resume-frontier internals.

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

func TestCollision_TargetDatabaseErrorsKeepResumeFloor(t *testing.T) {
	t.Parallel()

	// The benign DDL error filter matches the first two by name; none of the
	// three is transient. NotWritablePrimary is: it is retried, not failed.
	names := map[int32]string{
		26: "NamespaceNotFound", 215: "DatabaseDropPending", 13: "Unauthorized", 10107: "NotWritablePrimary",
	}

	for code, name := range names {
		transient := code == 10107
		for _, path := range []string{"dml_gate", "ddl_gate", "release"} {
			t.Run(fmt.Sprintf("%s_%s", path, name), func(t *testing.T) {
				t.Parallel()
				// A transient cause waits out the first retry delay; the run
				// context ends inside it, so nothing is applied or failed.
				timeout := 3 * time.Second
				if transient {
					timeout = time.Second
				}
				ctx, cancel := context.WithTimeout(t.Context(), timeout)
				defer cancel()
				cause := mongo.CommandError{Code: code, Name: name, Message: "target command rejected"}
				dbErr := &catalog.TargetDatabaseError{Err: cause}
				cat := &mockCatalog{resolution: catalog.CollisionFail}
				pool := makeTestPoolLiveWithParent(t, ctx, []bulkWriter{&mockBulkWriter{}},
					func() bulkWriter { return &mockBulkWriter{} })
				before := bson.Timestamp{T: 10}
				eventTS := bson.Timestamp{T: 20}
				r := &Repl{
					catalog: cat, pool: pool, resolver: sel.Resolver{},
					checkpointOpTime: before, lastReplicatedOpTime: before,
					pauseCh: make(chan struct{}), doneCh: make(chan struct{}),
				}
				op := Create
				switch path {
				case "dml_gate":
					cat.useDatabaseErr = dbErr
					require.False(t, r.useDatabase(ctx, "shop", eventTS))
				case "ddl_gate", "release":
					if path == "release" {
						op = DropDatabase
						cat.recorded = map[string]struct{}{"shop": {}}
						cat.sourceDropErr = dbErr
					} else {
						cat.dropCollectionErr = dbErr
					}
					raw, err := bson.Marshal(bson.D{
						{Key: "operationType", Value: op},
						{Key: "clusterTime", Value: eventTS},
						{Key: "ns", Value: bson.D{{Key: "db", Value: "shop"}, {Key: "coll", Value: "orders"}}},
					})
					require.NoError(t, err)
					change := &ChangeEvent{RawData: raw}
					require.NoError(t, parseEventHeader(raw, &change.EventHeader))
					require.False(t, r.applyDDL(ctx, change))
				}
				status := r.Status()
				if transient {
					require.NoError(t, status.Err)
				} else {
					require.ErrorIs(t, status.Err, dbErr)
					var got mongo.CommandError
					require.ErrorAs(t, status.Err, &got)
					require.Equal(t, code, got.Code)
				}
				require.Equal(t, before, status.CheckpointOpTime)
				require.False(t, status.CheckpointOpTime.After(eventTS))
				require.Zero(t, status.EventsApplied)
				require.False(t, cat.createCollectionCalled)
				if path == "ddl_gate" {
					require.Equal(t, 1, cat.dropCollectionCalls)
				}
			})
		}
	}
}

func TestCollision_RedeliveredDropDatabaseKeepsNewerGeneration(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name        string
		resolver    sel.Resolver
		usedAt      bson.Timestamp
		cloneFinish bson.Timestamp
		want        sourceDropFacts
	}{
		{
			"newer use",
			sel.Resolver{},
			bson.Timestamp{T: 30},
			bson.Timestamp{T: 10},
			sourceDropFacts{"shop", true, true, true},
		},
		{
			"hidden newer use",
			includeResolver(t, "shop.orders"),
			bson.Timestamp{T: 30},
			bson.Timestamp{T: 10},
			sourceDropFacts{"shop", false, true, true},
		},
		{
			"equal use and clone finish",
			sel.Resolver{},
			bson.Timestamp{T: 20},
			bson.Timestamp{T: 20},
			sourceDropFacts{"shop", true, false, false},
		},
		{
			"prepared record inside clone window",
			sel.Resolver{},
			bson.Timestamp{},
			bson.Timestamp{T: 30},
			sourceDropFacts{"shop", true, false, false},
		},
		{
			"older use",
			sel.Resolver{},
			bson.Timestamp{T: 19},
			bson.Timestamp{T: 10},
			sourceDropFacts{"shop", true, true, false},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cat := &mockCatalog{}
			r := &Repl{
				catalog: cat, resolver: tt.resolver, cloneFinishTS: tt.cloneFinish,
				recordedAt: map[string]bson.Timestamp{"shop": tt.usedAt},
			}
			drop := &ChangeEvent{
				OperationType: DropDatabase, Namespace: catalog.Namespace{Database: "shop"},
				ClusterTime: bson.Timestamp{T: 20},
			}
			require.NoError(t, r.applyDDLChange(t.Context(), drop))
			require.Equal(t, []sourceDropFacts{tt.want}, cat.sourceDrops)
		})
	}
}

// includeResolver returns a resolver whose filter includes the given
// namespaces.
func includeResolver(t *testing.T, include ...string) sel.Resolver {
	t.Helper()

	resolver, err := sel.NewResolver(include, nil, nil)
	require.NoError(t, err)

	return resolver
}
