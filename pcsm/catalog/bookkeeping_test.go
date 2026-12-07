package catalog //nolint:testpackage // Checks catalog bookkeeping after target commands through the wire mock.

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
	"github.com/percona/percona-clustersync-mongodb/sel"
)

func newWireMockCatalog(t *testing.T, responses ...bson.D) *Catalog {
	t.Helper()

	deployment := drivertest.NewMockDeployment(responses...)
	opts := options.Client()
	require.NoError(t, xoptions.SetInternalClientOptions(opts, "deployment", deployment))
	client, err := mongo.Connect(opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(t.Context())) })

	return NewCatalog(nil, client, mdb.ServerVersion{}, CollisionDropCollections, sel.Resolver{})
}

func listingOf(db string, names ...string) bson.D {
	batch := make(bson.A, 0, len(names))
	for _, name := range names {
		batch = append(batch, bson.D{{"name", name}, {"type", "collection"}})
	}

	return bson.D{
		{"ok", 1},
		{"cursor", bson.D{{"id", int64(0)}, {"ns", db + ".$cmd.listCollections"}, {"firstBatch", batch}}},
	}
}

func indexNames(c *Catalog, db, coll string) []string {
	c.lock.RLock()
	defer c.lock.RUnlock()

	indexes := c.Databases[db].Collections[coll].Indexes
	if len(indexes) == 0 {
		return nil
	}

	names := make([]string, 0, len(indexes))
	for _, index := range indexes {
		names = append(names, index.Name)
	}

	return names
}

func withIndexes(t *testing.T, c *Catalog, db, coll string, names ...string) {
	t.Helper()

	entries := make([]indexCatalogEntry, 0, len(names))
	for _, name := range names {
		entries = append(entries, indexCatalogEntry{IndexSpecification: &mdb.IndexSpecification{Name: name}})
	}

	c.lock.Lock()
	defer c.lock.Unlock()
	c.addCollectionToCatalog(t.Context(), db, coll, false)
	c.addIndexesToCatalog(t.Context(), db, coll, entries)
}

// A source dropDatabase replayed as per-collection drops keeps the database's
// catalog entries until every drop succeeded: a retry must still know them.
func TestDropDatabase_KeepsEntriesUntilEveryDropSucceeded(t *testing.T) {
	t.Parallel()

	t.Run("failed drop", func(t *testing.T) {
		t.Parallel()

		c := newWireMockCatalog(t,
			listingOf("shop", "orders"),
			bson.D{{"ok", 0}, {"code", 13}, {"codeName", "Unauthorized"}, {"errmsg", "not authorized"}},
		)
		withIndexes(t, c, "shop", "orders")

		require.Error(t, c.dropDatabaseCollections(t.Context(), c.pair("shop")))
		assert.True(t, c.CollectionExists("shop", "orders"), "a failed drop must not lose the catalog entry")
	})

	t.Run("every drop succeeded", func(t *testing.T) {
		t.Parallel()

		c := newWireMockCatalog(t, listingOf("shop", "orders"), bson.D{{"ok", 1}})
		withIndexes(t, c, "shop", "orders")

		require.NoError(t, c.dropDatabaseCollections(t.Context(), c.pair("shop")))
		assert.False(t, c.CollectionExists("shop", "orders"))
	})
}

// A replicated dropIndexes removes the index from the catalog, which
// finalize reads, and keeps every other index.
func TestDropIndex_RemovesOnlyThatIndexFromCatalog(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name    string
		indexes []string
		drop    string
		want    []string
	}{
		{"only index", []string{"x_1"}, "x_1", nil},
		{"first of three", []string{"x_1", "y_1", "z_1"}, "x_1", []string{"y_1", "z_1"}},
		{"middle of three", []string{"x_1", "y_1", "z_1"}, "y_1", []string{"x_1", "z_1"}},
		{"last of three", []string{"x_1", "y_1", "z_1"}, "z_1", []string{"x_1", "y_1"}},
		{"last of two", []string{"x_1", "y_1"}, "y_1", []string{"x_1"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			c := newWireMockCatalog(t, bson.D{{"ok", 1}})
			withIndexes(t, c, "shop", "orders", tt.indexes...)

			require.NoError(t, c.DropIndex(t.Context(), "shop", "orders", tt.drop))
			assert.Equal(t, tt.want, indexNames(c, "shop", "orders"))
		})
	}
}
