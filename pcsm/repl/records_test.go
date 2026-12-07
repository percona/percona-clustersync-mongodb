package repl //nolint:testpackage // Exercises dispatcher stamps with the real catalog.

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/drivertest"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/xoptions"

	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

// Count full record snapshots at the catalog boundary to guard DDL's O(1)
// reconciliation contract.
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
		Catalog: catalog.NewCatalog(nil, client, mdb.ServerVersion{}, catalog.CollisionDropCollections),
	}
	r := &Repl{
		catalog: cat, scope: sel.AllowAll(), recordedAt: make(map[string]bson.Timestamp),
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
	require.Empty(t, r.recordedAt, "release must remove the old stamp")
	require.False(t, cat.IsDatabaseRecorded("shop"))

	require.True(t, r.useDatabase(t.Context(), "shop", bson.Timestamp{T: 30}))
	require.True(t, r.useDatabase(t.Context(), "shop", bson.Timestamp{T: 40}))
	require.Equal(t, map[string]bson.Timestamp{"shop": {T: 30}}, r.recordedAt,
		"recreation gets a new stamp; later use preserves it")

	// A redelivery of the old drop cannot release the new record.
	require.True(t, r.applyDDL(t.Context(), drop))
	assert.True(t, cat.IsDatabaseRecorded("shop"))
	assert.Equal(t, map[string]bson.Timestamp{"shop": {T: 30}}, r.recordedAt)
	assert.Zero(t, cat.snapshots, "gates and DDL must never copy the full record")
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
				require.NoError(t, cat.UseDatabase(t.Context(), db))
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
			assert.True(t, cat.IsDatabaseRecorded("shop"), "rename retains the source record")
			assert.True(t, cat.IsDatabaseRecorded("archive"))
			assert.Zero(t, cat.snapshots, "DDL must query only the affected names")
		})
	}
}

func emptyListing(db string) bson.D {
	return bson.D{
		{"ok", 1},
		{"cursor", bson.D{{"id", int64(0)}, {"ns", db + ".$cmd.listCollections"}, {"firstBatch", bson.A{}}}},
	}
}
