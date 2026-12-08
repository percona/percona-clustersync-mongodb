package catalog //nolint:testpackage // Reads the failColls records through the in-memory target port.

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-clustersync-mongodb/mdb"
)

// Under failColls a record is kept under the target namespace. With the
// mapping a=b the record of source a.orders has the key b.orders, the name
// source b.orders resolves to as well. It is source database a's alone: no
// read made with a name of source database b finds it, also before the name
// is admitted.
func TestFailColls_RecordIsItsSourceDatabasesAlone(t *testing.T) {
	t.Parallel()

	const message = `mapping collision: source databases "a" and "b" both resolve to target database "b"`

	pipeline, err := bson.Marshal(bson.D{{pipelineOption, bson.A{}}})
	require.NoError(t, err)

	definition := &mdb.ViewDefinition{ViewOn: "base", Pipeline: bson.Raw(pipeline).Lookup(pipelineOption).Value}
	index := []indexCatalogEntry{{IndexSpecification: &mdb.IndexSpecification{Name: "value_1"}}}

	// Target b holds a collection and a view, both recorded for source
	// database a; the catalog holds entries of both source databases.
	newCatalog := func(t *testing.T) (*Catalog, *memoryTarget) {
		t.Helper()

		port := collectionPort()
		port.putAt(targetNamespace{db: "b", coll: "orders"}, mdb.NamespaceState{Exists: true, UUID: port.newUUID()})
		port.putAt(targetNamespace{db: "b", coll: "v"},
			mdb.NamespaceState{Exists: true, View: true, Definition: definition})

		c := NewCatalog(nil, nil, mdb.ServerVersion{}, CollisionFailCollections,
			mappedResolver(t, map[string]string{"a": "b"}))
		c.port = port

		require.NoError(t, c.recordPairs(c.pair("a")))

		orders, _ := port.stateAt(targetNamespace{db: "b", coll: "orders"})
		c.setCollectionRecord(Namespace{Database: "a", Collection: "orders"}, CollectionRecord{UUID: orders.UUID})
		c.setCollectionRecord(Namespace{Database: "a", Collection: "v"}, CollectionRecord{View: definition})

		for _, db := range []string{"a", "b"} {
			c.Databases[db] = databaseCatalog{Collections: map[string]collectionCatalog{"orders": {Indexes: index}}}
		}

		port.sent = nil

		return c, port
	}

	t.Run("read", func(t *testing.T) {
		t.Parallel()

		c, port := newCatalog(t)

		assert.True(t, c.CollectionRecorded("a", "orders"))
		assert.False(t, c.CollectionRecorded("b", "orders"))
		assert.Empty(t, port.sent)
	})

	t.Run("claim before a write", func(t *testing.T) {
		t.Parallel()

		c, port := newCatalog(t)

		err := c.ClaimCollection(t.Context(), Namespace{Database: "b", Collection: "orders"}, true)

		require.EqualError(t, err, message)
		assert.True(t, IsTargetDatabaseError(err))
		assert.Empty(t, port.sent, "the target is not read for a mapping collision")
	})

	t.Run("replayed collMod of a view", func(t *testing.T) {
		t.Parallel()

		c, port := newCatalog(t)

		// The view of source database a holds the definition this collMod
		// makes: taken as source database b's, the collMod would count as
		// already applied.
		err := c.ModifyView(WithReplay(t.Context()), "b", "v", "base", bson.A{})

		require.EqualError(t, err, message)
		assert.Empty(t, port.sent, "the target is not read for a mapping collision")
	})

	t.Run("finalize", func(t *testing.T) {
		t.Parallel()

		c, _ := newCatalog(t)

		targets := c.finalizeTargets()

		require.Len(t, targets, 1)
		assert.Equal(t, Namespace{Database: "a", Collection: "orders"}, targets[0].ns)
	})
}

// A create whose read-back finds a name with nothing to guard with is a
// collision on the target namespace: the name the operator has to look at is
// the one in the target database, not the source namespace, which names the
// decoy. A retry does not adopt what holds the name then.
func TestFailColls_CreateMeetingNoIdentityNamesTheTargetNamespace(t *testing.T) {
	t.Parallel()

	port := collectionPort()
	port.created = &mdb.NamespaceState{Exists: true} // replaced right after the create

	c := NewCatalog(nil, nil, mdb.ServerVersion{}, CollisionFailCollections,
		mappedResolver(t, map[string]string{"a": "b"}))
	c.port = port

	occupied := Namespace{Database: "b", Collection: "orders"}

	err := c.CreateCollection(t.Context(), "a", "orders", &CreateCollectionOptions{})
	requireCollision(t, err, occupied)
	assert.False(t, c.CollectionRecorded("a", "orders"))
	assert.Equal(t, []string{"create b.orders"}, sends(port, "create"))

	// The occupant changes into a collection with a UUID before a retry.
	port.putAt(targetNamespace{db: "b", coll: "orders"}, mdb.NamespaceState{Exists: true, UUID: port.newUUID()})
	requireCollision(t, c.CreateCollection(t.Context(), "a", "orders", &CreateCollectionOptions{}), occupied)
	assert.False(t, c.CollectionRecorded("a", "orders"), "a retry adopted the occupant")

	_, decoy := port.stateAt(targetNamespace{db: "a", coll: "orders"})
	assert.False(t, decoy, "the target database named like the source database was written")
}
