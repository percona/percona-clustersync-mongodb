package catalog //nolint:testpackage // Seeds unexported catalog entries.

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

// ModifyIndex changes a stored index specification while the checkpoint
// writer, another goroutine, marshals the catalog under LockWrite. Run with
// -race: the change must be made under the catalog lock.
func TestModifyIndexDoesNotRaceCheckpointCapture(t *testing.T) {
	t.Parallel()

	keys, err := bson.Marshal(bson.D{{Key: "x", Value: 1}})
	require.NoError(t, err)

	cat := NewCatalog(nil, nil, mdb.ServerVersion{}, CollisionDropCollections, sel.Resolver{})
	cat.Databases["db"] = databaseCatalog{Collections: map[string]collectionCatalog{"coll": {
		Indexes: []indexCatalogEntry{{
			IndexSpecification: &mdb.IndexSpecification{Name: "idx", KeysDocument: keys, Version: 2},
		}},
	}}}

	const rounds = 2000

	var wg sync.WaitGroup

	wg.Go(func() {
		for i := range rounds {
			hidden := i%2 == 0
			// Without expireAfterSeconds no target command is sent: only the
			// stored specification changes.
			err := cat.ModifyIndex(t.Context(), "db", "coll", &ModifyIndexOption{Name: "idx", Hidden: &hidden})
			assert.NoError(t, err)
		}
	})

	wg.Go(func() {
		for range rounds {
			cat.LockWrite()
			_, err := bson.Marshal(cat.Checkpoint())
			cat.UnlockWrite()

			assert.NoError(t, err)
		}
	})

	wg.Wait()
}
