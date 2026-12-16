package catalog //nolint:testpackage // Drives the failColls policy through the in-memory target port.

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/log"
	"github.com/percona/percona-clustersync-mongodb/mdb"
)

// mappedFailCollsCatalog builds a failColls catalog over port for a migration
// that maps source database a to target database b.
func mappedFailCollsCatalog(t *testing.T, port *memoryTarget) *Catalog {
	t.Helper()

	c := NewCatalog(nil, nil, mdb.ServerVersion{}, CollisionFailCollections,
		mappedResolver(t, map[string]string{"a": "b"}))
	c.port = port

	return c
}

// The claim is kept under the target namespace, and that is the name its
// failed save reports: the source namespace names the decoy database.
func TestFailColls_FailedRecordSaveNamesTheTargetNamespace(t *testing.T) {
	t.Parallel()

	errSave := errors.New("checkpoint outcome could not be confirmed")
	c := mappedFailCollsCatalog(t, collectionPort())
	saves := 0
	c.SetRecordSaver(func(context.Context) error {
		saves++

		assert.True(t, c.CollectionRecorded("a", "orders"), "the save holds the claim")

		return errSave
	})

	err := c.ClaimCollection(t.Context(), Namespace{Database: "a", Collection: "orders"}, true)

	require.ErrorIs(t, err, errSave)
	assert.Equal(t, 1, saves)
	assert.True(t, IsTargetDatabaseError(err))
	assert.Contains(t, err.Error(), `save claim on target collection "b.orders"`)
	assert.False(t, c.CollectionRecorded("a", "orders"))
}

// readBackFails is a target whose listings fail from a successful create on,
// as when the read of a new collection's UUID is lost.
type readBackFails struct {
	*memoryTarget

	err error
}

func (p *readBackFails) createCollection(ctx context.Context, ns targetNamespace, options bson.D) error {
	err := p.memoryTarget.createCollection(ctx, ns, options)
	if err == nil {
		p.mu.Lock()
		p.listErr = p.err
		p.mu.Unlock()
	}

	return err
}

// A create whose read-back failed leaves a note that the name is the
// migration's, so a retry claims the collection instead of meeting it as
// occupied. The note is kept under the target namespace. It goes with the
// disownment of its target database, or the next source database of the
// migration takes a collection another writer put under the name for its
// own. The note of another target database stays, also of one whose name
// begins with the disowned one's.
func TestFailColls_UnreadCreateDoesNotOutliveARelease(t *testing.T) {
	t.Parallel()

	errRead := errors.New("read of the new collection was lost")

	// newCatalog maps source database a to target database b. unread
	// creates db.orders with its read-back lost, then lets listings work
	// again.
	newCatalog := func(t *testing.T) (*Catalog, *memoryTarget, func(db string)) {
		t.Helper()

		port := collectionPort()
		c := mappedFailCollsCatalog(t, port)
		c.port = &readBackFails{memoryTarget: port, err: errRead}

		return c, port, func(db string) {
			t.Helper()

			err := c.CreateCollection(t.Context(), db, "orders", &CreateCollectionOptions{})
			require.ErrorIs(t, err, errRead)
			require.False(t, c.CollectionRecorded(db, "orders"))

			port.mu.Lock()
			port.listErr = nil
			port.mu.Unlock()
		}
	}

	t.Run("the same source database retries", func(t *testing.T) {
		t.Parallel()

		c, port, unread := newCatalog(t)
		unread("a")

		require.NoError(t, c.CreateCollection(t.Context(), "a", "orders", &CreateCollectionOptions{}))
		assert.True(t, c.CollectionRecorded("a", "orders"))
		assert.Equal(t, []string{"create b.orders"}, sends(port, "create"), "the retry created nothing")
	})

	t.Run("another source database after the disownment", func(t *testing.T) {
		t.Parallel()

		c, port, unread := newCatalog(t)
		unread("a")
		unread("b2")

		// Source database a is dropped after the clone: target database b
		// is disowned.
		require.NoError(t, c.ApplySourceDropDatabase(t.Context(), "a", true, true, false))
		require.False(t, c.IsDatabaseRecorded("a"))

		// Another writer puts a collection of its own under the name.
		occupied := Namespace{Database: "b", Collection: "orders"}
		port.putAt(targetNamespace{db: "b", coll: "orders"}, mdb.NamespaceState{Exists: true, UUID: port.newUUID()})

		err := c.CreateCollection(t.Context(), "b", "orders", &CreateCollectionOptions{})

		assert.False(t, c.CollectionRecorded("b", "orders"),
			"a collection the migration did not create was claimed as its own")
		requireCollision(t, err, occupied)

		// The disownment of target database b is none of target database b2.
		require.NoError(t, c.CreateCollection(t.Context(), "b2", "orders", &CreateCollectionOptions{}),
			"the disownment forgot the create in another target database")
		assert.True(t, c.CollectionRecorded("b2", "orders"))
	})
}

// A log line of a catalog operation names its source and its target namespace
// once each. Change replication and the clone call the catalog with a logger that
// already carries the namespaces of the event or the task, so the catalog
// adds neither again.
func TestCatalogLogLineNamesTargetNamespaceOnce(t *testing.T) {
	t.Parallel()

	var output bytes.Buffer

	base := zerolog.New(&output)
	ctx := base.WithContext(t.Context())
	ctx = log.Ctx(ctx).With(log.NS("a", "orders"), log.TargetNS("b", "orders")).WithContext(ctx)

	c := mappedFailCollsCatalog(t, collectionPort())
	require.NoError(t, c.CreateCollection(ctx, "a", "orders", &CreateCollectionOptions{}))

	var created []string

	for line := range strings.Lines(output.String()) {
		if strings.Contains(line, "Created collection") {
			created = append(created, line)
		}
	}

	require.Len(t, created, 1, output.String())

	line := created[0]
	assert.Equal(t, 1, strings.Count(line, `"targetNs"`), line)
	assert.Equal(t, 1, strings.Count(line, `"ns"`), line)
	assert.Contains(t, line, `"ns":"a.orders"`)
	assert.Contains(t, line, `"targetNs":"b.orders"`)
}

// Finalize starts inside the catalog with a bare logger: its lines, the one
// of a helper it calls included, set ns and targetNs together, once each.
func TestFinalizeLogLineNamesTheNamespaceOnce(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name     string
		mapping  map[string]string
		targetNs string
	}{
		{name: "mapped", mapping: map[string]string{"a": "b"}, targetNs: "b.orders"},
		{name: "unmapped"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// The collMod of the TTL finds no collection: the helper warns.
			cat, sent := newMockTargetCatalog(t, CollisionDropCollections, mappedResolver(t, tt.mapping),
				bson.D{{"ok", 0}, {"code", 26}, {"codeName", "NamespaceNotFound"}, {"errmsg", "ns does not exist"}})
			ttl := int64(60)
			key, err := bson.Marshal(bson.D{{"ttl", 1}})
			require.NoError(t, err)
			cat.Databases["a"] = databaseCatalog{Collections: map[string]collectionCatalog{"orders": {
				Indexes: []indexCatalogEntry{{IndexSpecification: &mdb.IndexSpecification{
					Name: "ttl_1", KeysDocument: key, ExpireAfterSeconds: &ttl,
				}}},
			}}}

			var output bytes.Buffer
			ctx := zerolog.New(&output).WithContext(t.Context())

			report, err := cat.Finalize(ctx)
			require.NoError(t, err)
			require.Empty(t, report)
			require.Equal(t, []string{"collMod"}, sent.names())

			var lines []string

			for line := range strings.Lines(output.String()) {
				if strings.Contains(line, "ttl_1") || strings.Contains(line, "ns does not exist") {
					lines = append(lines, line)
				}
			}

			require.Len(t, lines, 2, output.String())

			for _, line := range lines {
				assert.Equal(t, 1, strings.Count(line, `"ns":"a.orders"`), line)
				assert.Equal(t, 1, strings.Count(line, `"ns"`), line)

				if tt.targetNs == "" {
					assert.NotContains(t, line, `"targetNs"`)

					continue
				}

				assert.Equal(t, 1, strings.Count(line, `"targetNs":"`+tt.targetNs+`"`), line)
				assert.Equal(t, 1, strings.Count(line, `"targetNs"`), line)
			}
		})
	}
}
