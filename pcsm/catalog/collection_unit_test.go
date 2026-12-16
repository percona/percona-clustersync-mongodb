package catalog //nolint:testpackage // Drives the failColls policy through the in-memory target port.

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/mdb"
)

//nolint:gochecknoglobals // fixed test namespaces
var (
	shopOrders  = Namespace{Database: "shop", Collection: "orders"}
	shopArchive = Namespace{Database: "shop", Collection: "archive"}
	pastOrders  = Namespace{Database: "past", Collection: "orders"}
)

// failCollsCatalog builds a failColls catalog over port with the collections
// owned claimed as the migration's own, each holding its current target state.
func failCollsCatalog(t *testing.T, port *memoryTarget, owned ...Namespace) *Catalog {
	t.Helper()

	c := newPortCatalog(CollisionFailCollections, port)
	for _, ns := range owned {
		s, ok := port.state(ns)
		require.True(t, ok, "owned %s must exist on the target", ns)
		rec := CollectionRecord{UUID: s.UUID}
		if s.View {
			rec = CollectionRecord{View: s.Definition}
		}
		c.setCollectionRecord(ns, rec)
	}

	return c
}

func collectionPort(nss ...Namespace) *memoryTarget {
	port := newMemoryTarget()
	for _, ns := range nss {
		port.put(ns, mdb.NamespaceState{Exists: true, UUID: port.newUUID()})
	}

	return port
}

func requireCollision(t *testing.T, err error, ns Namespace) {
	t.Helper()

	require.True(t, IsTargetDatabaseError(err), "a collision is never skippable: %v", err)
	var collision NamespaceCollisionError
	require.ErrorAs(t, err, &collision)
	assert.Equal(t, []string{ns.String()}, collision.Namespaces)
}

func sends(port *memoryTarget, prefix string) []string {
	port.mu.Lock()
	defer port.mu.Unlock()

	var out []string
	for _, s := range port.sent {
		if len(s) >= len(prefix) && s[:len(prefix)] == prefix {
			out = append(out, s)
		}
	}

	return out
}

func TestFailColls_Create(t *testing.T) {
	t.Parallel()

	t.Run("absent name is created and claimed", func(t *testing.T) {
		t.Parallel()

		port := collectionPort()
		c := failCollsCatalog(t, port)
		require.NoError(t, c.CreateCollection(t.Context(), "shop", "orders", &CreateCollectionOptions{}))
		s, _ := port.state(shopOrders)
		rec, ok := c.collectionRecord(shopOrders)
		require.True(t, ok)
		assert.True(t, sameUUID(s.UUID, rec.UUID), "the claim holds the UUID read after the create")
		assert.True(t, c.CollectionExists("shop", "orders"))
	})

	t.Run("occupied unclaimed name collides before any create", func(t *testing.T) {
		t.Parallel()

		port := collectionPort(shopOrders)
		c := failCollsCatalog(t, port)
		err := c.CreateCollection(t.Context(), "shop", "orders", &CreateCollectionOptions{})
		requireCollision(t, err, shopOrders)
		assert.Empty(t, sends(port, "create"))
		assert.False(t, c.CollectionRecorded("shop", "orders"))
	})

	t.Run("other collections in the database never collide", func(t *testing.T) {
		t.Parallel()

		port := collectionPort(shopArchive)
		c := failCollsCatalog(t, port)
		require.NoError(t, c.CreateCollection(t.Context(), "shop", "orders", &CreateCollectionOptions{}))
		assert.Empty(t, sends(port, "dropDatabase"), "failColls never drops a database")
	})

	t.Run("claimed name the target still holds is already created", func(t *testing.T) {
		t.Parallel()

		port := collectionPort(shopOrders)
		c := failCollsCatalog(t, port, shopOrders)
		require.NoError(t, c.CreateCollection(t.Context(), "shop", "orders", &CreateCollectionOptions{}))
		assert.Empty(t, sends(port, "create"))
	})

	t.Run("claimed name replaced by another writer collides", func(t *testing.T) {
		t.Parallel()

		port := collectionPort(shopOrders)
		c := failCollsCatalog(t, port, shopOrders)
		port.put(shopOrders, mdb.NamespaceState{Exists: true, UUID: port.newUUID()})
		err := c.CreateCollection(t.Context(), "shop", "orders", &CreateCollectionOptions{})
		requireCollision(t, err, shopOrders)
	})
}

func TestFailColls_Drop(t *testing.T) {
	t.Parallel()

	t.Run("unclaimed absent name needs nothing", func(t *testing.T) {
		t.Parallel()

		port := collectionPort()
		c := failCollsCatalog(t, port)
		require.NoError(t, c.DropCollection(t.Context(), "shop", "orders"))
		assert.Empty(t, sends(port, "drop "))
	})

	t.Run("unclaimed occupied name collides", func(t *testing.T) {
		t.Parallel()

		port := collectionPort(shopOrders)
		c := failCollsCatalog(t, port)
		requireCollision(t, c.DropCollection(t.Context(), "shop", "orders"), shopOrders)
		assert.Empty(t, sends(port, "drop "), "nothing the migration did not create is dropped")
	})

	t.Run("own collection is dropped with its guard", func(t *testing.T) {
		t.Parallel()

		port := collectionPort(shopOrders)
		c := failCollsCatalog(t, port, shopOrders)
		require.NoError(t, c.DropCollection(t.Context(), "shop", "orders"))
		_, exists := port.state(shopOrders)
		assert.False(t, exists)
		assert.False(t, c.CollectionRecorded("shop", "orders"), "the claim goes with the drop")
	})

	t.Run("own collection replaced by another writer collides", func(t *testing.T) {
		t.Parallel()

		port := collectionPort(shopOrders)
		c := failCollsCatalog(t, port, shopOrders)
		replacement := port.newUUID()
		port.put(shopOrders, mdb.NamespaceState{Exists: true, UUID: replacement})
		requireCollision(t, c.DropCollection(t.Context(), "shop", "orders"), shopOrders)
		s, _ := port.state(shopOrders)
		assert.True(t, sameUUID(replacement, s.UUID), "the guard keeps the other writer's collection")
	})

	t.Run("drop applied with its acknowledgment lost", func(t *testing.T) {
		t.Parallel()

		port := collectionPort(shopOrders)
		port.ackLost = true
		c := failCollsCatalog(t, port, shopOrders)
		require.NoError(t, c.DropCollection(t.Context(), "shop", "orders"), "an absent name settles the drop")
		assert.False(t, c.CollectionRecorded("shop", "orders"))
	})

	t.Run("own view is dropped while its definition holds", func(t *testing.T) {
		t.Parallel()

		port := collectionPort()
		c := failCollsCatalog(t, port)
		require.NoError(t, c.CreateCollection(t.Context(), "shop", "orders", &CreateCollectionOptions{
			ViewOn: "src", Pipeline: bson.A{},
		}))
		rec, ok := c.collectionRecord(shopOrders)
		require.True(t, ok)
		require.NotNil(t, rec.View, "a view is claimed by its definition")
		require.NoError(t, c.DropCollection(t.Context(), "shop", "orders"))
		_, exists := port.state(shopOrders)
		assert.False(t, exists)
	})

	t.Run("own view redefined by another writer collides", func(t *testing.T) {
		t.Parallel()

		port := collectionPort()
		c := failCollsCatalog(t, port)
		require.NoError(t, c.CreateCollection(t.Context(), "shop", "orders", &CreateCollectionOptions{
			ViewOn: "src", Pipeline: bson.A{},
		}))
		s, _ := port.state(shopOrders)
		s.Definition = &mdb.ViewDefinition{ViewOn: "elsewhere", Pipeline: s.Definition.Pipeline}
		port.put(shopOrders, s)
		requireCollision(t, c.DropCollection(t.Context(), "shop", "orders"), shopOrders)
		assert.Empty(t, sends(port, "drop "))
	})
}

func TestFailColls_ClaimBeforeWrite(t *testing.T) {
	t.Parallel()

	t.Run("absent name is created, claimed and saved", func(t *testing.T) {
		t.Parallel()

		port := collectionPort()
		c := failCollsCatalog(t, port)
		saves := 0
		c.SetRecordSaver(func(context.Context) error {
			saves++
			assert.True(t, c.CollectionRecorded("shop", "orders"), "the save holds the claim")

			return nil
		})
		require.NoError(t, c.ClaimCollection(t.Context(), shopOrders, true))
		assert.Equal(t, 1, saves)
		assert.Equal(t, []string{"create shop.orders"}, sends(port, "create"))
	})

	t.Run("occupied name collides before any write", func(t *testing.T) {
		t.Parallel()

		port := collectionPort(shopOrders)
		c := failCollsCatalog(t, port)
		requireCollision(t, c.ClaimCollection(t.Context(), shopOrders, true), shopOrders)
		assert.Empty(t, sends(port, "create"))
	})

	t.Run("own name needs nothing", func(t *testing.T) {
		t.Parallel()

		port := collectionPort(shopOrders)
		c := failCollsCatalog(t, port, shopOrders)
		c.SetRecordSaver(func(context.Context) error { panic("no save for an owned name") })
		require.NoError(t, c.ClaimCollection(t.Context(), shopOrders, true))
		assert.Empty(t, port.sent, "an owned name is not even listed")
	})

	t.Run("failed save removes the claim", func(t *testing.T) {
		t.Parallel()

		errSave := errors.New("checkpoint outcome could not be confirmed")
		port := collectionPort()
		c := failCollsCatalog(t, port)
		c.SetRecordSaver(func(context.Context) error { return errSave })
		err := c.ClaimCollection(t.Context(), shopOrders, true)
		require.True(t, IsTargetDatabaseError(err))
		require.ErrorIs(t, err, errSave)
		assert.False(t, c.CollectionRecorded("shop", "orders"))
	})

	t.Run("other resolutions claim nothing", func(t *testing.T) {
		t.Parallel()

		port := collectionPort(shopOrders)
		c := newPortCatalog(CollisionFailDatabases, port)
		require.NoError(t, c.ClaimCollection(t.Context(), shopOrders, true))
		assert.Empty(t, port.sent)
	})
}

func TestFailColls_ModifyAndDropIndex(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name      string
		target    []Namespace
		owned     []Namespace
		replaced  bool
		sent      bool
		collision bool
	}{
		{name: "unclaimed absent name is no change"},
		{name: "unclaimed occupied name collides", target: []Namespace{shopOrders}, collision: true},
		{name: "own collection", target: []Namespace{shopOrders}, owned: []Namespace{shopOrders}, sent: true},
	} {
		t.Run("collMod/"+tt.name, func(t *testing.T) {
			t.Parallel()

			port := collectionPort(tt.target...)
			c := failCollsCatalog(t, port, tt.owned...)
			// runModify hands the send its target database: the handle needs
			// a client, which is sent nothing.
			c.target = newWireMockCatalog(t).target
			sent := false
			err := c.runModify(t.Context(), shopOrders, func(context.Context, *mongo.Database) error {
				sent = true

				return nil
			})
			if tt.collision {
				requireCollision(t, err, shopOrders)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tt.sent, sent)
		})

		t.Run("dropIndexes/"+tt.name, func(t *testing.T) {
			t.Parallel()

			port := collectionPort(tt.target...)
			c := failCollsCatalog(t, port, tt.owned...)
			err := c.DropIndex(t.Context(), "shop", "orders", "x_1")
			if tt.collision {
				requireCollision(t, err, shopOrders)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tt.sent, len(sends(port, "dropIndexes")) == 1)
		})
	}

	t.Run("dropIndexes on a replaced collection collides", func(t *testing.T) {
		t.Parallel()

		port := collectionPort(shopOrders)
		c := failCollsCatalog(t, port, shopOrders)
		port.put(shopOrders, mdb.NamespaceState{Exists: true, UUID: port.newUUID()})
		requireCollision(t, c.DropIndex(t.Context(), "shop", "orders", "x_1"), shopOrders)
	})
}

func TestFailColls_Rename(t *testing.T) {
	t.Parallel()

	t.Run("within a database onto an absent name keeps the UUID", func(t *testing.T) {
		t.Parallel()

		port := collectionPort(shopOrders)
		c := failCollsCatalog(t, port, shopOrders)
		owned, _ := c.collectionRecord(shopOrders)
		require.NoError(t, c.Rename(t.Context(), "shop", "orders", "shop", "archive"))
		rec, ok := c.collectionRecord(shopArchive)
		require.True(t, ok)
		assert.True(t, sameUUID(owned.UUID, rec.UUID))
		assert.False(t, c.CollectionRecorded("shop", "orders"), "the claim moves with the rename")
	})

	t.Run("within a database onto the migration's own name replaces it by UUID", func(t *testing.T) {
		t.Parallel()

		port := collectionPort(shopOrders, shopArchive)
		c := failCollsCatalog(t, port, shopOrders, shopArchive)
		require.NoError(t, c.Rename(t.Context(), "shop", "orders", "shop", "archive"))
		_, exists := port.state(shopOrders)
		assert.False(t, exists)
	})

	t.Run("onto an occupied unclaimed name collides before sending", func(t *testing.T) {
		t.Parallel()

		port := collectionPort(shopOrders, shopArchive)
		c := failCollsCatalog(t, port, shopOrders)
		requireCollision(t, c.Rename(t.Context(), "shop", "orders", "shop", "archive"), shopArchive)
		assert.Empty(t, sends(port, "renameCollection"))
	})

	t.Run("of a replaced collection collides", func(t *testing.T) {
		t.Parallel()

		port := collectionPort(shopOrders)
		c := failCollsCatalog(t, port, shopOrders)
		port.put(shopOrders, mdb.NamespaceState{Exists: true, UUID: port.newUUID()})
		requireCollision(t, c.Rename(t.Context(), "shop", "orders", "shop", "archive"), shopArchive)
		_, exists := port.state(shopArchive)
		assert.False(t, exists)
	})

	t.Run("across databases onto the migration's own name", func(t *testing.T) {
		t.Parallel()

		port := collectionPort(shopOrders, pastOrders)
		c := failCollsCatalog(t, port, shopOrders, pastOrders)
		require.NoError(t, c.Rename(t.Context(), "shop", "orders", "past", "orders"))
		s, _ := port.state(pastOrders)
		rec, ok := c.collectionRecord(pastOrders)
		require.True(t, ok)
		assert.True(t, sameUUID(s.UUID, rec.UUID), "the claim of a cross-database rename holds the UUID read back")
		assert.Equal(t, []string{"drop past.orders"}, sends(port, "drop "), "the destination's guarded drop")
	})

	t.Run("across databases when it cannot succeed drops nothing", func(t *testing.T) {
		t.Parallel()

		port := collectionPort(shopOrders, pastOrders)
		port.infeasible = errors.New("different primary shards")
		c := failCollsCatalog(t, port, shopOrders, pastOrders)
		err := c.Rename(t.Context(), "shop", "orders", "past", "orders")
		require.True(t, IsTargetDatabaseError(err))
		assert.Empty(t, sends(port, "drop "))
		assert.True(t, c.CollectionRecorded("past", "orders"))
	})
}

func TestFailColls_CheckCollections(t *testing.T) {
	t.Parallel()

	port := collectionPort(shopOrders, pastOrders)
	c := failCollsCatalog(t, port)
	err := c.CheckCollections(t.Context(), []Namespace{shopOrders, shopArchive, pastOrders})
	require.True(t, IsTargetDatabaseError(err))
	var collision NamespaceCollisionError
	require.ErrorAs(t, err, &collision)
	assert.Equal(t, []string{"past.orders", "shop.orders"}, collision.Namespaces, "one error names every name")
	assert.Empty(t, c.RecordedDatabases())
	assert.False(t, c.CollectionRecorded("shop", "archive"), "a start check never claims")

	require.NoError(t, newPortCatalog(CollisionFailDatabases, port).CheckCollections(t.Context(),
		[]Namespace{shopOrders}), "other resolutions check databases instead")
}

func TestFailColls_SourceDropDatabase(t *testing.T) {
	t.Parallel()

	for _, afterClone := range []bool{false, true} {
		t.Run(map[bool]string{false: "inside the clone window", true: "after the clone window"}[afterClone],
			func(t *testing.T) {
				t.Parallel()

				port := collectionPort(shopOrders, shopArchive)
				c := failCollsCatalog(t, port, shopOrders)
				require.NoError(t, c.recordPairs(c.pair("shop")))
				require.NoError(t, c.ApplySourceDropDatabase(t.Context(), "shop", true, afterClone, false))
				_, ordersExist := port.state(shopOrders)
				_, foreignExists := port.state(shopArchive)
				assert.False(t, ordersExist)
				assert.True(t, foreignExists, "another writer's collection survives")
				assert.Empty(t, sends(port, "dropDatabase"))
				assert.Equal(t, !afterClone, c.IsDatabaseRecorded("shop"), "only a drop after the window disowns")
			})
	}

	t.Run("hidden inside the clone window", func(t *testing.T) {
		t.Parallel()

		port := collectionPort(shopOrders)
		c := failCollsCatalog(t, port, shopOrders)
		require.NoError(t, c.ApplySourceDropDatabase(t.Context(), "shop", false, false, false))
		assert.Empty(t, port.sent)
	})
}

// Under failColls, disownment waits for every guarded drop to succeed. A
// failure keeps all claims so a replay checks the original set of names.
func TestFailColls_FailedReleaseKeepsItsRecords(t *testing.T) {
	t.Parallel()

	port := collectionPort(shopOrders, shopArchive)
	c := failCollsCatalog(t, port, shopOrders, shopArchive)
	require.NoError(t, c.recordPairs(c.pair("shop")))
	port.put(shopOrders, mdb.NamespaceState{Exists: true, UUID: port.newUUID()}) // replaced: its drop collides

	err := c.ApplySourceDropDatabase(t.Context(), "shop", true, true, false)
	requireCollision(t, err, shopOrders)
	assert.True(t, c.CollectionRecorded("shop", "archive"), "a claim goes only with the whole disownment")
	assert.True(t, c.CollectionRecorded("shop", "orders"))
	assert.True(t, c.IsDatabaseRecorded("shop"))
}

// Across databases the server guards nothing: a replaced old name collides
// before anything is dropped or moved.
func TestFailColls_RenameAcrossDatabasesChecksTheOldName(t *testing.T) {
	t.Parallel()

	port := collectionPort(shopOrders, pastOrders)
	c := failCollsCatalog(t, port, shopOrders, pastOrders)
	port.put(shopOrders, mdb.NamespaceState{Exists: true, UUID: port.newUUID()})

	requireCollision(t, c.Rename(t.Context(), "shop", "orders", "past", "orders"), shopOrders)
	assert.Empty(t, sends(port, "drop "))
	assert.Empty(t, sends(port, "renameCollection"))
}

// A retry can claim a collection the migration created before its UUID read failed.
func TestFailColls_CreateRetriedAfterAFailedRead(t *testing.T) {
	t.Parallel()

	port := collectionPort()
	c := failCollsCatalog(t, port)
	c.markUnreadCreate(shopOrders)
	port.put(shopOrders, mdb.NamespaceState{Exists: true, UUID: port.newUUID()})

	require.NoError(t, c.CreateCollection(t.Context(), "shop", "orders", &CreateCollectionOptions{}))
	assert.True(t, c.CollectionRecorded("shop", "orders"))
	requireCollision(t, newPortCatalog(CollisionFailCollections, port).CreateCollection(t.Context(),
		"shop", "orders", &CreateCollectionOptions{}), shopOrders)
}
