//go:build integration

package catalog //nolint:testpackage // Inspects the failColls claims of the checkpoint.

import (
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-clustersync-mongodb/mdb"
)

// failCollsSent returns the commands the catalog sent since the last call. It
// fails when one addresses target database forbidden, by $db or by a
// namespace it names, and when the decoy changed.
func failCollsSent(t *testing.T, a *addressing, forbidden, step string) []bson.Raw {
	t.Helper()

	commands := a.target.monitor.take()
	for _, command := range commands {
		require.NotEqual(t, forbidden, command.Lookup("$db").StringValue(), "%s: %s", step, command)

		elements, err := command.Elements()
		require.NoError(t, err)

		for _, element := range elements {
			name, ok := element.Value().StringValueOK()
			require.False(t, ok && strings.HasPrefix(name, forbidden+"."), "%s: %s", step, command)
		}
	}

	a.assertUntouched(t, step)

	return commands
}

// commandNamed returns the one command of commands named name.
func commandNamed(t *testing.T, commands []bson.Raw, name string) bson.Raw {
	t.Helper()

	var found []bson.Raw

	for _, command := range commands {
		elements, err := command.Elements()
		require.NoError(t, err)

		if elements[0].Key() == name {
			found = append(found, command)
		}
	}

	require.Len(t, found, 1, "%s in %v", name, commands)

	return found[0]
}

// commandNames returns the name of every command, in order.
func commandNames(t *testing.T, commands []bson.Raw) []string {
	t.Helper()

	return collisionCommandNames(t, commands)
}

// requireGuard requires command to carry uuid as its collectionUUID.
func requireGuard(t *testing.T, command bson.Raw, uuid *bson.Binary) {
	t.Helper()

	subtype, data, ok := command.Lookup(collectionUUIDOption).BinaryOK()
	require.True(t, ok, "unguarded: %s", command)
	assert.Equal(t, uuid.Subtype, subtype)
	assert.Equal(t, uuid.Data, data)
}

// Under failColls with mapping src=dst, the claim on a source collection is
// kept under its target namespace with the target collection's UUID. The
// start check, the guarded commands and finalize address dst, and nothing
// reaches the target database named like the source database, which holds a
// collection of the same name. A source dropDatabase of src drops only the
// migration's names in dst; one of unmapped source database dst, while src
// owns target dst, drops nothing.
func TestFailColls_MappedCommandsAddressResolvedTarget(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	a := newAddressing(t)
	src, dst := a.target.database(t), a.target.database(t)

	a.seedDecoy(t, src)
	_, err := a.target.admin.Database(src).Collection("orders").InsertOne(ctx, bson.D{{"_id", "decoy"}})
	require.NoError(t, err)
	a.decoyState = a.databaseState(t, src)
	a.target.monitor.take()

	cat := NewCatalog(a.source, a.target.client, mdb.ServerVersion{}, CollisionFailCollections,
		mappedResolver(t, map[string]string{src: dst}))
	orders := Namespace{Database: src, Collection: "orders"}

	records := func() map[string]CollectionRecord {
		t.Helper()

		cp := collisionCheckpoint(t, cat)
		if cp == nil {
			return nil
		}

		return cp.TargetCollections
	}

	// The start check lists dst: the occupied src.orders of the target is
	// another database's.
	require.NoError(t, cat.CheckCollections(ctx, []Namespace{orders}))
	listing := commandNamed(t, failCollsSent(t, a, src, "start check"), "listCollections")
	assert.Equal(t, dst, listing.Lookup("$db").StringValue())

	_, err = a.target.admin.Database(dst).Collection("orders").InsertOne(ctx, bson.D{{"_id", "foreign"}})
	require.NoError(t, err)
	err = cat.CheckCollections(ctx, []Namespace{orders})
	requireCollision(t, err, Namespace{Database: dst, Collection: "orders"})
	failCollsSent(t, a, src, "start check of an occupied name")
	require.NoError(t, a.target.admin.Database(dst).Collection("orders").Drop(ctx))

	// The migration's create is claimed under the target namespace, with the UUID
	// of the collection it created there.
	require.NoError(t, cat.CreateCollection(ctx, src, "orders", &CreateCollectionOptions{}))
	assert.Equal(t, dst, commandNamed(t, failCollsSent(t, a, src, "create"), "create").Lookup("$db").StringValue())
	uuid := a.collectionSpec(t, dst, "orders").UUID
	require.NotNil(t, uuid)
	assert.Equal(t, map[string]CollectionRecord{dst + ".orders": {UUID: uuid}}, records())

	// An index drop is guarded by the claim's UUID.
	require.NoError(t, cat.CreateIndexes(ctx, src, "orders",
		[]*mdb.IndexSpecification{addressingIndex(t, "plain_1", "", nil)}))
	failCollsSent(t, a, src, "create index")
	require.NoError(t, cat.DropIndex(ctx, src, "orders", "plain_1"))
	dropIndexes := commandNamed(t, failCollsSent(t, a, src, "drop index"), "dropIndexes")
	assert.Equal(t, dst, dropIndexes.Lookup("$db").StringValue())
	requireGuard(t, dropIndexes, uuid)

	// A rename inside the source database names dst at both ends, is guarded
	// by the UUID and moves the claim to the new target key.
	require.NoError(t, cat.Rename(ctx, src, "orders", src, "renamed"))
	rename := commandNamed(t, failCollsSent(t, a, src, "rename"), "renameCollection")
	assert.Equal(t, dst+".orders", rename.Lookup("renameCollection").StringValue())
	assert.Equal(t, dst+".renamed", rename.Lookup("to").StringValue())
	requireGuard(t, rename, uuid)
	assert.Equal(t, map[string]CollectionRecord{dst + ".renamed": {UUID: uuid}}, records())

	// Finalize restores the TTL of an index in dst.
	ttl := int64(3600)
	require.NoError(t, cat.CreateIndexes(ctx, src, "renamed",
		[]*mdb.IndexSpecification{addressingIndex(t, "ttl_1", src+".renamed", &ttl)}))
	failCollsSent(t, a, src, "create TTL index")
	report, err := cat.Finalize(ctx)
	require.NoError(t, err)
	require.Empty(t, report)
	collMod := commandNamed(t, failCollsSent(t, a, src, "finalize"), "collMod")
	assert.Equal(t, dst, collMod.Lookup("$db").StringValue())
	assert.Equal(t, "renamed", collMod.Lookup("collMod").StringValue())

	// A drop is guarded by the UUID and removes the claim.
	require.NoError(t, cat.DropCollection(ctx, src, "renamed"))
	drop := commandNamed(t, failCollsSent(t, a, src, "drop"), "drop")
	assert.Equal(t, dst, drop.Lookup("$db").StringValue())
	requireGuard(t, drop, uuid)
	assert.Empty(t, records())

	// The source drops of a database: dst holds a name of the migration and one of
	// another writer.
	require.NoError(t, cat.CreateCollection(ctx, src, "mine", &CreateCollectionOptions{}))
	_, err = a.target.admin.Database(dst).Collection("foreign").InsertOne(ctx, bson.D{{"_id", "foreign"}})
	require.NoError(t, err)
	failCollsSent(t, a, src, "create before the source drops")
	mine := a.collectionSpec(t, dst, "mine").UUID

	require.NoError(t, cat.ApplySourceDropDatabase(ctx, dst, true, true, false))
	assert.Empty(t, failCollsSent(t, a, src, "drop of unmapped source dst"),
		"a source drop of dst sent a command to the target database src owns")
	assert.True(t, cat.IsDatabaseRecorded(src))

	require.NoError(t, cat.ApplySourceDropDatabase(ctx, src, true, true, false))
	commands := failCollsSent(t, a, src, "drop of source src")
	assert.False(t, slices.Contains(commandNames(t, commands), "dropDatabase"))
	requireGuard(t, commandNamed(t, commands, "drop"), mine)
	assert.Equal(t, []string{"foreign"}, a.collections(t, dst))
	assert.False(t, cat.IsDatabaseRecorded(src))
	assert.Empty(t, records())
}
