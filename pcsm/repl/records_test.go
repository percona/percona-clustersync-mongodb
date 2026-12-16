package repl //nolint:testpackage // Exercises dispatcher stamps with the real catalog.

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/drivertest"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/xoptions"

	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

// Count full copies of the database claims at the catalog boundary to guard
// DDL's O(1) reconciliation contract.
type snapshotCountingCatalog struct {
	*catalog.Catalog

	snapshots int
}

func (c *snapshotCountingCatalog) RecordedDatabases() map[string]struct{} {
	c.snapshots++

	return c.Catalog.RecordedDatabases()
}

func newRecordTestRepl(t *testing.T, responses ...bson.D) (*Repl, *snapshotCountingCatalog) {
	t.Helper()

	deployment := drivertest.NewMockDeployment(responses...)
	opts := options.Client()
	require.NoError(t, xoptions.SetInternalClientOptions(opts, "deployment", deployment))
	client, err := mongo.Connect(opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(t.Context())) })
	cat := &snapshotCountingCatalog{
		Catalog: catalog.NewCatalog(nil, client, mdb.ServerVersion{}, catalog.CollisionDropCollections, sel.Resolver{}),
	}
	r := &Repl{
		catalog: cat, resolver: sel.Resolver{}, recordedAt: make(map[string]bson.Timestamp),
		pool: makeTestPoolLive(t, []bulkWriter{&mockBulkWriter{}}),
	}

	return r, cat
}

func TestRecordedDatabaseReleaseAndReuse(t *testing.T) {
	t.Parallel()

	r, cat := newRecordTestRepl(t, bson.D{
		{"ok", 1},
		{"cursor", bson.D{
			{"id", int64(0)},
			{"ns", "shop.$cmd.listCollections"},
			{"firstBatch", bson.A{bson.D{{"name", "orders"}}}},
		}},
	}, bson.D{{"ok", 1}})
	require.True(t, r.useDatabase(t.Context(), "shop", bson.Timestamp{T: 10}))
	raw, err := bson.Marshal(bson.D{
		{"operationType", DropDatabase},
		{"clusterTime", bson.Timestamp{T: 20}},
		{"ns", bson.D{{"db", "shop"}}},
	})
	require.NoError(t, err)
	drop := &ChangeEvent{RawData: raw}
	require.NoError(t, parseEventHeader(raw, &drop.EventHeader))

	require.True(t, r.applyDDL(t.Context(), drop))
	require.Empty(t, r.recordedAt, "disownment must remove the old stamp")
	require.False(t, cat.IsDatabaseRecorded("shop"))

	require.True(t, r.useDatabase(t.Context(), "shop", bson.Timestamp{T: 30}))
	require.True(t, r.useDatabase(t.Context(), "shop", bson.Timestamp{T: 40}))
	require.Equal(t, map[string]bson.Timestamp{"shop": {T: 30}}, r.recordedAt,
		"recreation gets a new stamp; later use preserves it")

	// A redelivery of the old drop cannot disown the new claim.
	require.True(t, r.applyDDL(t.Context(), drop))
	assert.True(t, cat.IsDatabaseRecorded("shop"))
	assert.Equal(t, map[string]bson.Timestamp{"shop": {T: 30}}, r.recordedAt)
	assert.Zero(t, cat.snapshots, "gates and DDL must never copy the full set of claims")
}

func TestRecordedDatabasesCrossDatabaseRename(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name     string
		existing map[string]bson.Timestamp
		want     map[string]bson.Timestamp
	}{
		{
			"both new",
			map[string]bson.Timestamp{},
			map[string]bson.Timestamp{"shop": {T: 20}, "archive": {T: 20}},
		},
		{
			"prepared source",
			map[string]bson.Timestamp{"shop": {}},
			map[string]bson.Timestamp{"shop": {}, "archive": {T: 20}},
		},
		{
			"existing target",
			map[string]bson.Timestamp{"archive": {T: 10}},
			map[string]bson.Timestamp{"shop": {T: 20}, "archive": {T: 10}},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// The rename's saved target state lists both names first.
			r, cat := newRecordTestRepl(t, emptyListing("shop"), bson.D{{"ok", 1}, {"isWritablePrimary", true}},
				emptyListing("archive"), bson.D{{"ok", 1}})
			r.recordedAt = tt.existing
			for db := range tt.existing {
				require.NoError(t, cat.UseDatabases(t.Context(), db))
			}
			raw, err := bson.Marshal(bson.D{
				{"operationType", Rename},
				{"clusterTime", bson.Timestamp{T: 20}},
				{"ns", bson.D{{"db", "shop"}, {"coll", "orders"}}},
				{"operationDescription", bson.D{{"to", bson.D{{"db", "archive"}, {"coll", "orders"}}}}},
			})
			require.NoError(t, err)
			change := &ChangeEvent{RawData: raw}
			require.NoError(t, parseEventHeader(raw, &change.EventHeader))

			require.True(t, r.applyDDL(t.Context(), change))

			assert.Equal(t, tt.want, r.recordedAt)
			assert.True(t, cat.IsDatabaseRecorded("shop"), "rename retains the source claim")
			assert.True(t, cat.IsDatabaseRecorded("archive"))
			assert.Zero(t, cat.snapshots, "DDL must query only the affected names")
		})
	}
}

// Under mapping a=b with target b used for source a, a dropDatabase of source
// b resolves to target b as well. Replaying it before, at and after the clone
// finish timestamp must send nothing to the target, keep the claim and the
// stamps, and let replay continue.
func TestDropDatabaseOfOtherSourceSendsNothing(t *testing.T) {
	t.Parallel()

	cloneFinish := bson.Timestamp{T: 20}

	for _, resolution := range []catalog.CollisionResolution{
		catalog.CollisionFailDatabases, catalog.CollisionDropDatabases, catalog.CollisionDropCollections,
	} {
		for _, eventTS := range []bson.Timestamp{{T: 19}, cloneFinish, {T: 21}} {
			t.Run(fmt.Sprintf("%s/event=%d", resolution, eventTS.T), func(t *testing.T) {
				t.Parallel()

				var (
					sent   []string
					sentMu sync.Mutex
				)
				// No response is queued: any command fails the replay.
				opts := options.Client().SetMonitor(&event.CommandMonitor{
					Started: func(_ context.Context, e *event.CommandStartedEvent) {
						sentMu.Lock()
						defer sentMu.Unlock()

						sent = append(sent, e.CommandName+" on "+e.DatabaseName)
					},
				})
				require.NoError(t, xoptions.SetInternalClientOptions(opts, "deployment", drivertest.NewMockDeployment()))
				client, err := mongo.Connect(opts)
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })

				resolver, err := sel.NewResolver(nil, nil, map[string]string{"a": "b"})
				require.NoError(t, err)
				cat := catalog.NewCatalog(nil, client, mdb.ServerVersion{}, resolution, resolver)
				require.NoError(t, cat.Recover(&catalog.Checkpoint{TargetDatabases: map[string]string{"b": "a"}}))

				// Seeded as run does: the catalog returns source databases.
				recordedAt := make(map[string]bson.Timestamp)
				for db := range cat.RecordedDatabases() {
					recordedAt[db] = bson.Timestamp{}
				}
				require.Equal(t, map[string]bson.Timestamp{"a": {}}, recordedAt)

				r := &Repl{
					catalog: cat, resolver: resolver, recordedAt: recordedAt, cloneFinishTS: cloneFinish,
					pool: makeTestPoolLive(t, []bulkWriter{&mockBulkWriter{}}),
				}
				raw, err := bson.Marshal(bson.D{
					{"operationType", DropDatabase},
					{"clusterTime", eventTS},
					{"ns", bson.D{{"db", "b"}}},
				})
				require.NoError(t, err)
				drop := &ChangeEvent{RawData: raw}
				require.NoError(t, parseEventHeader(raw, &drop.EventHeader))

				require.True(t, r.applyDDL(t.Context(), drop), "replay must continue")

				sentMu.Lock()
				defer sentMu.Unlock()

				assert.Empty(t, sent)
				require.NoError(t, r.Status().Err)
				assert.True(t, cat.IsDatabaseRecorded("a"))
				assert.False(t, cat.IsDatabaseRecorded("b"))
				assert.Equal(t, map[string]struct{}{"a": {}}, cat.RecordedDatabases())
				assert.Equal(t, map[string]bson.Timestamp{"a": {}}, r.recordedAt)
			})
		}
	}
}

func emptyListing(db string) bson.D {
	return bson.D{
		{"ok", 1},
		{"cursor", bson.D{{"id", int64(0)}, {"ns", db + ".$cmd.listCollections"}, {"firstBatch", bson.A{}}}},
	}
}
