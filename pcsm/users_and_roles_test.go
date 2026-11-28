package pcsm //nolint:testpackage // Verifies checkpoint and reconstructed component state.

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"

	"github.com/percona/percona-clustersync-mongodb/mdb"
)

// A restore keeps the users and roles sync of the run, with the ids it keeps
// in sync, so a user dropped from the source during a failover is still
// dropped from the target.
func TestRecoverUsersAndRoles(t *testing.T) {
	t.Parallel()

	userID := bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte("0123456789abcdef")}
	data, err := bson.Marshal(bson.D{
		{"state", StateFailed},
		{"error", "boom"},
		{"options", bson.D{
			{"clone", bson.D{}},
			{"repl", bson.D{}},
			{"usersAndRoles", bson.D{{"interval", int64(5 * time.Second)}}},
		}},
		{"usersAndRoles", bson.D{
			{"users", bson.A{
				bson.D{{"_id", "admin.ops"}, {"userId", userID}},
				bson.D{{"_id", "app.alice"}},
			}},
			{"roles", bson.A{"app.reader"}},
		}},
	})
	require.NoError(t, err)

	p := New(t.Context(), nil, nil, mdb.ServerVersion{}, false, false)
	require.NoError(t, p.Recover(t.Context(), data))

	require.NotNil(t, p.usersAndRoles)
	require.NotNil(t, p.usersAndRolesOptions)
	assert.Equal(t, 5*time.Second, p.usersAndRolesOptions.Interval)

	// A failed run's status is complete before the source is queried.
	status := p.Status(t.Context())
	require.NotNil(t, status.UsersAndRoles)
	assert.Equal(t, 2, status.UsersAndRoles.Users)
	assert.Equal(t, 1, status.UsersAndRoles.Roles)

	// The next checkpoint carries both on.
	data, err = p.Checkpoint(t.Context())
	require.NoError(t, err)

	cp := bson.Raw(data)
	assert.Equal(t, int64(5*time.Second), cp.Lookup("options", "usersAndRoles", "interval").Int64())

	users, err := cp.Lookup("usersAndRoles", "users").Array().Values()
	require.NoError(t, err)
	require.Len(t, users, 2)
	assert.Equal(t, "admin.ops", users[0].Document().Lookup("_id").StringValue())
	subtype, data := users[0].Document().Lookup("userId").Binary()
	restoredID := bson.Binary{Subtype: subtype, Data: data}
	assert.Equal(t, userID, restoredID, "the userId survives")
	assert.Equal(t, "app.alice", users[1].Document().Lookup("_id").StringValue())
	_, err = users[1].Document().LookupErr("userId")
	require.ErrorIs(t, err, bsoncore.ErrElementNotFound)
	roles, err := cp.Lookup("usersAndRoles", "roles").Array().Values()
	require.NoError(t, err)
	require.Len(t, roles, 1)
	assert.Equal(t, "app.reader", roles[0].StringValue())
}

// A run without the users and roles sync, including one checkpointed before
// the sync existed, restores without it and keeps it out of the checkpoint
// and status.
func TestRecoverWithoutUsersAndRoles(t *testing.T) {
	t.Parallel()

	data, err := bson.Marshal(bson.D{{"state", StateFailed}, {"error", "boom"}})
	require.NoError(t, err)

	p := New(t.Context(), nil, nil, mdb.ServerVersion{}, false, false)
	require.NoError(t, p.Recover(t.Context(), data))

	assert.Nil(t, p.usersAndRoles)
	assert.Nil(t, p.Status(t.Context()).UsersAndRoles)

	data, err = p.Checkpoint(t.Context())
	require.NoError(t, err)

	cp := bson.Raw(data)
	_, err = cp.LookupErr("usersAndRoles")
	require.ErrorIs(t, err, bsoncore.ErrElementNotFound)
	_, err = cp.LookupErr("options", "usersAndRoles")
	require.ErrorIs(t, err, bsoncore.ErrElementNotFound)
}
