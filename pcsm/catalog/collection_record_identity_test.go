package catalog //nolint:testpackage // Drives the failColls policy through the in-memory target port.

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-clustersync-mongodb/mdb"
)

// storedCheckpoint decodes a catalog checkpoint as a restore reads it.
func storedCheckpoint(t *testing.T, doc bson.D) *Checkpoint {
	t.Helper()

	stored, err := bson.Marshal(doc)
	require.NoError(t, err)

	var cp Checkpoint
	require.NoError(t, bson.Unmarshal(stored, &cp))

	return &cp
}

// A failColls claim is the guard of every destructive command on its
// collection: the UUID it holds, or for a view the definition it holds. A
// stored claim that holds neither, or both, must not be restored: a drop of
// its name would be sent without a guard, against whatever the target holds
// there. Nothing of a refused checkpoint is installed.
func TestRecoverRefusesCollectionRecordWithoutIdentity(t *testing.T) {
	t.Parallel()

	uuid := bson.Binary{Subtype: bson.TypeBinaryUUID, Data: make([]byte, uuidLength)}
	short := bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte{1, 2, 3}}
	generic := bson.Binary{Subtype: bson.TypeBinaryGeneric, Data: make([]byte, uuidLength)}

	for name, entry := range map[string]bson.E{
		"empty claim":           {"shop.orders", bson.D{}},
		"view without a viewOn": {"shop.orders", bson.D{{"view", bson.D{}}}},
		"short UUID":            {"shop.orders", bson.D{{"uuid", short}}},
		"generic binary":        {"shop.orders", bson.D{{"uuid", generic}}},
		"UUID and view":         {"shop.orders", bson.D{{"uuid", uuid}, {"view", bson.D{{"viewOn", "a"}}}}},
		"no collection name":    {"shop.", bson.D{{"uuid", uuid}}},
		"no database name":      {".orders", bson.D{{"uuid", uuid}}},
		"no dot":                {"orders", bson.D{{"uuid", uuid}}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			cp := storedCheckpoint(t, bson.D{
				{"catalog", bson.D{{"shop", bson.D{{"collections", bson.D{}}}}}},
				{"targetDatabases", bson.D{{"shop", "shop"}}},
				{"targetCollections", bson.D{entry}},
			})

			// The target holds a collection of another writer under the name.
			port := collectionPort(shopOrders)
			foreign, _ := port.state(shopOrders)

			c := newPortCatalog(CollisionFailCollections, port)
			err := c.Recover(cp)

			if err == nil {
				// What the restored claim then allows.
				dropErr := c.DropCollection(t.Context(), "shop", "orders")
				held, exists := port.state(shopOrders)
				assert.True(t, exists && sameUUID(held.UUID, foreign.UUID),
					"the collection of another writer was dropped (drop error: %v, sent: %v)", dropErr, port.sent)
			}

			require.Error(t, err, "a claim with no single identity was restored")
			assert.Empty(t, c.Databases, "nothing of a refused checkpoint is installed")
			assert.False(t, c.IsDatabaseRecorded("shop"))
			assert.Empty(t, port.sent)
		})
	}
}

func TestRecoverRestoresIdentifiedCollectionRecords(t *testing.T) {
	t.Parallel()

	uuid := bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte("0123456789abcdef")}

	tests := map[string]struct {
		doc  bson.D
		want []string
	}{
		"collection and view": {
			doc: bson.D{{"targetCollections", bson.D{
				{"shop.orders", bson.D{{"uuid", uuid}}},
				{"shop.daily.totals", bson.D{{"view", bson.D{{"viewOn", "orders"}}}}},
			}}},
			want: []string{"shop.orders", "shop.daily.totals"},
		},
		"empty":  {doc: bson.D{{"targetCollections", bson.D{}}}},
		"absent": {doc: bson.D{{"targetDatabases", bson.D{{"shop", "shop"}}}}},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			c := newPortCatalog(CollisionFailCollections, collectionPort())
			require.NoError(t, c.Recover(storedCheckpoint(t, tt.doc)))

			for _, key := range tt.want {
				db, coll, _ := strings.Cut(key, ".")
				assert.True(t, c.CollectionRecorded(db, coll), key)
			}
		})
	}
}

// The migration's own create is followed by a read of what the target lists
// under the name. A listing with neither a UUID nor a view definition gives
// the migration nothing to guard with: it must be a collision, not a claim.
func TestFailColls_CreateRecordsNothingWithoutIdentity(t *testing.T) {
	t.Parallel()

	port := collectionPort()
	c := failCollsCatalog(t, port)

	// What the read finds right after the create: a name listed without a
	// UUID that is no view.
	port.put(shopOrders, mdb.NamespaceState{Exists: true})

	err := c.recordCreated(t.Context(), shopOrders)

	assert.False(t, c.CollectionRecorded("shop", "orders"), "a claim with no identity was made")
	requireCollision(t, err, shopOrders)
}

// A create whose read-back finds a name with no identity read the target: the
// name isn't the migration's, and a retry must not adopt whatever holds it then.
func TestFailColls_CreateMeetingNoIdentityIsNotRetriedAsOwn(t *testing.T) {
	t.Parallel()

	port := collectionPort()
	port.created = &mdb.NamespaceState{Exists: true} // replaced right after the create
	c := failCollsCatalog(t, port)

	err := c.CreateCollection(t.Context(), "shop", "orders", &CreateCollectionOptions{})
	requireCollision(t, err, shopOrders)
	assert.False(t, c.CollectionRecorded("shop", "orders"))

	// The occupant changes into a collection with a UUID before a retry.
	port.put(shopOrders, mdb.NamespaceState{Exists: true, UUID: port.newUUID()})
	requireCollision(t, c.CreateCollection(t.Context(), "shop", "orders", &CreateCollectionOptions{}), shopOrders)
	assert.False(t, c.CollectionRecorded("shop", "orders"), "a retry adopted the occupant")
}
