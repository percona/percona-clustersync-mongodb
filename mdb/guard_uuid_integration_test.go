//go:build integration

package mdb //nolint:testpackage // Shares the package's container helpers.

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/percona/percona-clustersync-mongodb/util"
)

// TestGuardUUID pins the driver option GuardUUID relies on, which is marked
// internal: without the guard every read below succeeds.
func TestGuardUUID(t *testing.T) {
	t.Parallel()

	require.NoError(t, util.CtxWithTimeout(t.Context(), time.Minute, func(ctx context.Context) error {
		client, err := mongo.Connect(options.Client().ApplyURI(integrationURI))
		require.NoError(t, err)

		defer func() { _ = client.Disconnect(ctx) }()

		db := client.Database("pcsm_guard_uuid")
		defer func() { _ = db.Drop(ctx) }()

		_, err = db.Collection("a").InsertOne(ctx, bson.D{{"_id", 1}})
		require.NoError(t, err)
		spec, err := GetCollectionSpec(ctx, client, db.Name(), "a")
		require.NoError(t, err)

		read := func(name string) ([]bson.D, error) {
			var docs []bson.D
			cur, readErr := db.Collection(name).Aggregate(ctx, mongo.Pipeline{}, GuardUUID(spec.UUID))
			if readErr == nil {
				readErr = cur.All(ctx, &docs)
			}

			return docs, readErr //nolint:wrapcheck // The test classifies it.
		}

		docs, err := read("a")
		require.NoError(t, err)
		assert.Len(t, docs, 1)

		require.NoError(t, db.CreateCollection(ctx, "other"))
		require.NoError(t, db.CreateView(ctx, "view", "a", mongo.Pipeline{}))

		for _, name := range []string{"missing", "other", "view"} {
			_, err = read(name)
			assert.True(t, IsCollectionUUIDMismatch(err), "%s: %v", name, err)
		}

		return nil
	}))
}
