//go:build integration

package catalog //nolint:testpackage // Integration tests inspect unexported catalog claims.

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

// TestFailColls_ServerContract runs the failColls guards against a real
// server: the outcomes the policy relies on come from the server, not the
// in-memory port.
func TestFailColls_ServerContract(t *testing.T) {
	t.Parallel()

	client, monitor := collisionClient(t, targetMongoURI)
	db := collisionDatabase(t, client)
	other := collisionDatabase(t, client)
	cat := NewCatalog(nil, client, mdb.ServerVersion{}, CollisionFailCollections, sel.Resolver{})
	ctx := t.Context()
	ns := func(db, coll string) Namespace { return Namespace{Database: db, Collection: coll} }

	// A create claims the name with the UUID the target gives it.
	require.NoError(t, cat.CreateCollection(ctx, db, "owned", &CreateCollectionOptions{}))
	rec, ok := cat.collectionClaim(ns(db, "owned"))
	require.True(t, ok)
	spec, err := mdb.GetCollectionSpec(ctx, client, db, "owned")
	require.NoError(t, err)
	assert.Equal(t, spec.UUID.Data, rec.UUID.Data)

	// Another writer's collection under the same name never collides with a
	// name the migration creates elsewhere in the database, and is never dropped.
	_, err = client.Database(db).Collection("foreign").InsertOne(ctx, bson.D{{"_id", 1}})
	require.NoError(t, err)
	requireCollision(t, cat.CreateCollection(ctx, db, "foreign", &CreateCollectionOptions{}), ns(db, "foreign"))
	requireCollision(t, cat.DropCollection(ctx, db, "foreign"), ns(db, "foreign"))
	requireCollision(t, cat.Rename(ctx, db, "owned", db, "foreign"), ns(db, "foreign"))
	count, err := client.Database(db).Collection("foreign").CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	assert.EqualValues(t, 1, count)

	// The UUID guard keeps a collection another writer put under the migration's
	// name: the drop, the index drop and the rename onto it all collide.
	require.NoError(t, cat.CreateCollection(ctx, db, "replaced", &CreateCollectionOptions{}))
	require.NoError(t, client.Database(db).Collection("replaced").Drop(ctx))
	_, err = client.Database(db).Collection("replaced").InsertOne(ctx, bson.D{{"_id", "foreign"}})
	require.NoError(t, err)
	requireCollision(t, cat.DropIndex(ctx, db, "replaced", "x_1"), ns(db, "replaced"))
	requireCollision(t, cat.Rename(ctx, db, "owned", db, "replaced"), ns(db, "replaced"))
	requireCollision(t, cat.DropCollection(ctx, db, "replaced"), ns(db, "replaced"))
	count, err = client.Database(db).Collection("replaced").CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	assert.EqualValues(t, 1, count)

	// Within a database a rename onto the migration's own name replaces it by UUID.
	require.NoError(t, cat.CreateCollection(ctx, db, "dest", &CreateCollectionOptions{}))
	require.NoError(t, cat.Rename(ctx, db, "owned", db, "dest"))
	moved, ok := cat.collectionClaim(ns(db, "dest"))
	require.True(t, ok)
	assert.Equal(t, rec.UUID.Data, moved.UUID.Data, "a rename within a database keeps the UUID")

	// Across databases no UUID guard is accepted: the migration's own destination
	// is dropped by its guard first, then the rename replaces nothing.
	require.NoError(t, cat.CreateCollection(ctx, other, "dest", &CreateCollectionOptions{}))
	require.NoError(t, cat.Rename(ctx, db, "dest", other, "dest"))
	crossed, ok := cat.collectionClaim(ns(other, "dest"))
	require.True(t, ok)
	spec, err = mdb.GetCollectionSpec(ctx, client, other, "dest")
	require.NoError(t, err)
	assert.Equal(t, spec.UUID.Data, crossed.UUID.Data, "the destination's new UUID is read back")

	// A view is claimed by the definition the server normalized it to.
	require.NoError(t, cat.CreateCollection(ctx, db, "v", &CreateCollectionOptions{
		ViewOn: "foreign", Pipeline: bson.A{bson.D{{"$match", bson.D{{"_id", 1}}}}},
	}))
	view, ok := cat.collectionClaim(ns(db, "v"))
	require.True(t, ok)
	require.NotNil(t, view.View)
	assert.Equal(t, "foreign", view.View.ViewOn)
	require.NoError(t, cat.ModifyView(ctx, db, "v", "foreign", bson.A{}))
	refreshed, _ := cat.collectionClaim(ns(db, "v"))
	assert.False(t, view.View.Equal(refreshed.View), "a collMod refreshes the claim's definition")

	// A restore from before the collMod's own save holds the old definition
	// while the target already has the new one. On a first delivery that is
	// another definition, a collision; replayed, the collMod is reflected and
	// sends nothing.
	cat.setCollectionClaim(ns(db, "v"), view)
	requireCollision(t, cat.ModifyView(ctx, db, "v", "foreign", bson.A{}), ns(db, "v"))
	monitor.take()
	require.NoError(t, cat.ModifyView(WithReplay(ctx), db, "v", "foreign", bson.A{}))
	assert.NotContains(t, collisionCommandNames(t, monitor.take()), "collMod")
	reflected, _ := cat.collectionClaim(ns(db, "v"))
	assert.True(t, refreshed.View.Equal(reflected.View), "the claim follows the reflected collMod")
	require.NoError(t, cat.DropCollection(ctx, db, "v"))

	// The guarded drop of the migration's own collection.
	require.NoError(t, cat.DropCollection(ctx, other, "dest"))
	names, err := client.Database(other).ListCollectionNames(ctx, bson.D{})
	require.NoError(t, err)
	assert.Empty(t, names)

	// The start check names every occupied inventory name at once.
	err = cat.CheckCollections(ctx, []Namespace{ns(db, "foreign"), ns(db, "replaced"), ns(db, "absent")})
	var collision NamespaceCollisionError
	require.ErrorAs(t, err, &collision)
	assert.Equal(t, []string{db + ".foreign", db + ".replaced"}, collision.Namespaces)
}
