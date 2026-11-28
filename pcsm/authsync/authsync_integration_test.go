//go:build integration

package authsync //nolint:testpackage // Checks plans and the managed set against live clusters.

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Both clusters enforce authentication. The tests prepare data as root and
// sync with the least privileges the feature documents: backup on the
// source, restore on the target. MONGO_IMAGE selects the image repository,
// as for hack/rs and hack/sh (percona/percona-server-mongodb by default; mongo
// for MongoDB Community), and MONGO_VERSION its tag.
const (
	rootUser     = "root"
	rootPassword = "rootPw"

	sourceSyncUser     = "pcsm-source"
	targetSyncUser     = "pcsm-target"
	syncUserPassword   = "pcsmPw"
	targetUserOnSource = "pcsm-target-on-source"
)

//nolint:gochecknoglobals // test fixtures set by TestMain
var (
	sourceAddr string
	targetAddr string
)

func TestMain(m *testing.M) {
	ctx := context.Background()

	repository := os.Getenv("MONGO_IMAGE")
	if repository == "" {
		repository = "percona/percona-server-mongodb"
	}

	version := os.Getenv("MONGO_VERSION")
	if version == "" {
		version = "8.0.29-13"
	}

	image := repository + ":" + version

	source, sAddr, err := startMongod(ctx, image)
	if err != nil {
		fmt.Fprintf(os.Stderr, "start source: %v\n", err)
		os.Exit(1)
	}

	target, tAddr, err := startMongod(ctx, image)
	if err != nil {
		_ = source.Terminate(ctx)
		fmt.Fprintf(os.Stderr, "start target: %v\n", err)
		os.Exit(1)
	}

	sourceAddr, targetAddr = sAddr, tAddr

	code := m.Run()

	_ = target.Terminate(ctx)
	_ = source.Terminate(ctx)
	os.Exit(code)
}

var errCreateRoot = errors.New("create root user")

// startMongod starts an auth-enforcing standalone and creates the root user
// through the localhost exception.
//
//nolint:ireturn // testcontainers exposes containers as an interface.
func startMongod(ctx context.Context, image string) (testcontainers.Container, string, error) {
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		Image:        image,
		ExposedPorts: []string{"27017/tcp"},
		Cmd: []string{
			"mongod", "--quiet", "--bind_ip_all", "--dbpath", "/data/db",
			"--wiredTigerCacheSizeGB", "0.25", "--port", "27017", "--auth",
		},
		WaitingFor: wait.ForLog("Waiting for connections").WithStartupTimeout(60 * time.Second),
		Started:    true,
	})
	if err != nil {
		return nil, "", fmt.Errorf("start container: %w", err)
	}

	exitCode, _, err := c.Exec(ctx, []string{
		"mongosh", "--quiet", "--eval",
		fmt.Sprintf("db.getSiblingDB('admin').createUser({user:%q, pwd:%q, roles:['root']})",
			rootUser, rootPassword),
	})
	if err != nil || exitCode != 0 {
		_ = c.Terminate(ctx)

		return nil, "", fmt.Errorf("%w: exit=%d: %w", errCreateRoot, exitCode, err)
	}

	host, err := c.Host(ctx)
	if err != nil {
		_ = c.Terminate(ctx)

		return nil, "", fmt.Errorf("container host: %w", err)
	}

	port, err := c.MappedPort(ctx, "27017/tcp")
	if err != nil {
		_ = c.Terminate(ctx)

		return nil, "", fmt.Errorf("container port: %w", err)
	}

	return c, fmt.Sprintf("%s:%s", host, port.Port()), nil
}

func connectAs(t *testing.T, addr, db, user, password string) (*mongo.Client, error) {
	t.Helper()

	uri := fmt.Sprintf("mongodb://%s:%s@%s/?authSource=%s&directConnection=true",
		url.QueryEscape(user), url.QueryEscape(password), addr, url.QueryEscape(db))

	client, err := mongo.Connect(options.Client().ApplyURI(uri).
		SetServerSelectionTimeout(5 * time.Second))
	if err != nil {
		return nil, fmt.Errorf("connect: %w", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	err = client.Ping(ctx, nil)
	if err != nil {
		_ = client.Disconnect(context.Background())

		return nil, fmt.Errorf("ping: %w", err)
	}

	return client, nil
}

func mustConnectAs(t *testing.T, addr, db, user, password string) *mongo.Client {
	t.Helper()

	client, err := connectAs(t, addr, db, user, password)
	require.NoError(t, err, "connect to %s as %s.%s", addr, db, user)
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })

	return client
}

// canLogin reports whether user authenticates on addr with password.
func canLogin(t *testing.T, addr, db, user, password string) bool {
	t.Helper()

	client, err := connectAs(t, addr, db, user, password)
	if err != nil {
		return false
	}

	_ = client.Disconnect(context.Background())

	return true
}

func run(t *testing.T, client *mongo.Client, db string, cmd bson.D) {
	t.Helper()

	err := client.Database(db).RunCommand(t.Context(), cmd).Err()
	require.NoError(t, err, "%v", cmd)
}

// env is one test's view of both clusters.
type env struct {
	srcRoot *mongo.Client
	tgtRoot *mongo.Client
	srcSync *mongo.Client
	tgtSync *mongo.Client
}

// newEnv resets both clusters to their root and PCSM users and returns the
// clients of a test.
func newEnv(t *testing.T) *env {
	t.Helper()

	e := &env{
		srcRoot: mustConnectAs(t, sourceAddr, "admin", rootUser, rootPassword),
		tgtRoot: mustConnectAs(t, targetAddr, "admin", rootUser, rootPassword),
	}

	resetCluster(t, e.srcRoot)
	resetCluster(t, e.tgtRoot)

	run(t, e.srcRoot, "admin", bson.D{
		{"createUser", sourceSyncUser}, {"pwd", syncUserPassword}, {"roles", bson.A{"backup"}},
	})
	run(t, e.tgtRoot, "admin", bson.D{
		{"createUser", targetSyncUser}, {"pwd", syncUserPassword}, {"roles", bson.A{"restore"}},
	})

	e.srcSync = mustConnectAs(t, sourceAddr, "admin", sourceSyncUser, syncUserPassword)
	e.tgtSync = mustConnectAs(t, targetAddr, "admin", targetSyncUser, syncUserPassword)

	return e
}

// resetCluster drops every user but root, and every user-defined role.
func resetCluster(t *testing.T, root *mongo.Client) {
	t.Helper()

	users, err := findUsers(t.Context(), root, bson.D{})
	require.NoError(t, err)

	for _, u := range users {
		if u.id == "admin."+rootUser {
			continue
		}

		run(t, root, u.db, bson.D{{"dropUser", u.name}})
	}

	roles, err := findRoles(t.Context(), root)
	require.NoError(t, err)

	for _, r := range roles {
		run(t, root, r.db, bson.D{{"dropRole", r.name}})
	}
}

func managedUsersOf(cp *Checkpoint) []string {
	ids := make([]string, 0, len(cp.Users))
	for _, u := range cp.Users {
		ids = append(ids, u.ID)
	}

	return ids
}

func managedUsers(s *Syncer) []string {
	return managedUsersOf(s.Checkpoint())
}

func (e *env) syncer() *Syncer {
	return New(e.srcSync, e.tgtSync, false, Options{})
}

func mustSync(t *testing.T, s *Syncer) {
	t.Helper()

	require.NoError(t, s.Sync(t.Context()))
	require.NoError(t, s.Status().Err)
}

// requireInSync checks that a new pass would change nothing.
func requireInSync(t *testing.T, e *env, s *Syncer) {
	t.Helper()

	p := planOf(t, e, s)
	assert.True(t, p.empty(),
		"plan not empty: roles=%v users=%v dropUsers=%v dropRoles=%v",
		roleIDs(p.roles), userIDs(p.users), p.dropUsers, p.dropRoles)
}

func planOf(t *testing.T, e *env, s *Syncer) *plan {
	t.Helper()

	managed := s.copyManaged()

	src, err := readSource(t.Context(), e.srcSync)
	require.NoError(t, err)

	userIDs := newIDSet(managed.userIDs()...)
	for id := range src.users {
		userIDs[id] = struct{}{}
	}

	roleIDs := newIDSet(managed.roles.sorted()...)
	for id := range src.roles {
		roleIDs[id] = struct{}{}
	}

	tgt, _, err := readTarget(t.Context(), e.tgtSync, userIDs.sorted(), roleIDs.sorted())
	require.NoError(t, err)

	prot, err := readProtected(t.Context(), e.tgtSync)
	require.NoError(t, err)

	return makePlan(src, tgt, managed, prot)
}

func storedUser(t *testing.T, client *mongo.Client, id string) bson.Raw {
	t.Helper()

	raw, err := client.Database(adminDB).Collection(usersCollection).
		FindOne(t.Context(), bson.D{{"_id", id}}).Raw()
	if err != nil {
		require.ErrorIs(t, err, mongo.ErrNoDocuments)

		return nil
	}

	return raw
}

func roleDef(t *testing.T, client *mongo.Client, id string) *role {
	t.Helper()

	roles, _, err := rolesInfo(t.Context(), client, []string{id})
	require.NoError(t, err)

	return roles[id]
}

// requireSameRole checks that the target role has the source definition.
func requireSameRole(t *testing.T, e *env, id string) {
	t.Helper()

	src := roleDef(t, e.srcRoot, id)
	require.NotNil(t, src, "source role %s", id)

	tgt := roleDef(t, e.tgtRoot, id)
	require.NotNil(t, tgt, "target role %s", id)

	assert.Equal(t, src.canon, tgt.canon, "role %s", id)
}

func requireSameUser(t *testing.T, e *env, id string) {
	t.Helper()

	src := storedUser(t, e.srcRoot, id)
	require.NotNil(t, src, "source user %s", id)

	tgt := storedUser(t, e.tgtRoot, id)
	require.NotNil(t, tgt, "target user %s", id)

	assert.Equal(t, src, tgt, "user %s: the target keeps the source document, credentials and userId", id)
}

// canInsert reports whether the app user may insert into app.orders on the
// target.
func canInsert(t *testing.T, addr, user, password string) bool {
	t.Helper()

	client := mustConnectAs(t, addr, "app", user, password)

	_, err := client.Database("app").Collection("orders").InsertOne(t.Context(), bson.D{{"x", 1}})
	if err != nil {
		var cmdErr mongo.ServerError
		require.ErrorAs(t, err, &cmdErr)
		require.True(t, cmdErr.HasErrorCode(13), "only Unauthorized is expected: %v", err)

		return false
	}

	return true
}

// A first pass copies every kind of user and role the server supports: the
// target authenticates source users with their source passwords and grants
// them the source privileges.
//
//nolint:paralleltest // Tests share the two clusters and reset them.
func TestSyncCopiesUsersAndRoles(t *testing.T) {
	e := newEnv(t)

	// Roles across databases, inheriting each other and built-in roles.
	run(t, e.srcRoot, "app", bson.D{
		{"createRole", "reader"},
		{"privileges", bson.A{privilege("app", "", "find")}},
		{"roles", bson.A{}},
	})
	run(t, e.srcRoot, "app", bson.D{
		{"createRole", "writer"},
		{"privileges", bson.A{privilege("app", "orders", "insert", "update")}},
		{"roles", bson.A{ref("reader", "app")}},
	})
	run(t, e.srcRoot, "admin", bson.D{
		{"createRole", "opsAdmin"},
		{"privileges", bson.A{bson.D{
			{"resource", bson.D{{"cluster", true}}},
			{"actions", bson.A{"serverStatus", "top"}},
		}}},
		{"roles", bson.A{ref("writer", "app"), ref("read", "reporting")}},
		{"authenticationRestrictions", bson.A{bson.D{{"clientSource", bson.A{"0.0.0.0/0"}}}}},
	})

	// Users of every credential shape.
	run(t, e.srcRoot, "app", bson.D{
		{"createUser", "alice"},
		{"pwd", "alicePw"},
		{"roles", bson.A{ref("writer", "app")}},
		{"customData", bson.D{{"team", "orders"}}},
	})
	run(t, e.srcRoot, "app", bson.D{
		{"createUser", "legacy"},
		{"pwd", "legacyPw"},
		{"roles", bson.A{ref("reader", "app")}},
		{"mechanisms", bson.A{"SCRAM-SHA-1"}},
	})
	run(t, e.srcRoot, "admin", bson.D{
		{"createUser", "ops"},
		{"pwd", "opsPw"},
		{"roles", bson.A{ref("opsAdmin", "admin")}},
		{"authenticationRestrictions", bson.A{bson.D{{"clientSource", bson.A{"0.0.0.0/0"}}}}},
	})
	run(t, e.srcRoot, "$external", bson.D{
		{"createUser", "CN=client,OU=apps,O=example"},
		{"roles", bson.A{ref("reader", "app")}},
	})

	s := e.syncer()
	mustSync(t, s)

	for _, id := range []string{"app.reader", "app.writer", "admin.opsAdmin"} {
		requireSameRole(t, e, id)
	}

	for _, id := range []string{"app.alice", "app.legacy", "admin.ops", "$external.CN=client,OU=apps,O=example"} {
		requireSameUser(t, e, id)
	}

	assert.True(t, canLogin(t, targetAddr, "app", "alice", "alicePw"))
	assert.True(t, canLogin(t, targetAddr, "app", "legacy", "legacyPw"), "SCRAM-SHA-1 only user")
	assert.True(t, canLogin(t, targetAddr, "admin", "ops", "opsPw"))
	assert.False(t, canLogin(t, targetAddr, "app", "alice", "wrong"))

	assert.True(t, canInsert(t, targetAddr, "alice", "alicePw"),
		"alice inherits insert from the synced writer role")
	assert.False(t, canInsert(t, targetAddr, "legacy", "legacyPw"),
		"legacy only reads")

	status := s.Status()
	assert.False(t, status.LastSyncTime.IsZero())
	assert.Equal(t, 3, status.Roles)
	assert.Subset(t, managedUsers(s), []string{
		"app.alice", "app.legacy", "admin.ops", "$external.CN=client,OU=apps,O=example",
	})

	// The target root user was created on the target: another userId. It
	// is a conflict and keeps its document, so its sessions stay valid.
	assert.Equal(t, []string{"admin." + rootUser}, status.UserConflicts)
	assert.NotContains(t, managedUsers(s), "admin."+rootUser)
	require.NoError(t, e.tgtRoot.Ping(t.Context(), nil))
	_, _, err := rolesInfo(t.Context(), e.tgtRoot, []string{"app.reader"})
	require.NoError(t, err, "the target root session is still authenticated")

	requireInSync(t, e, s)
}

// A password changed on the source replaces the target credentials: the new
// password logs in, the old one no longer does.
//
//nolint:paralleltest // Tests share the two clusters and reset them.
func TestSyncPasswordChange(t *testing.T) {
	e := newEnv(t)

	run(t, e.srcRoot, "app", bson.D{{"createUser", "alice"}, {"pwd", "oldPw"}, {"roles", bson.A{"read"}}})

	s := e.syncer()
	mustSync(t, s)
	require.True(t, canLogin(t, targetAddr, "app", "alice", "oldPw"))

	run(t, e.srcRoot, "app", bson.D{{"updateUser", "alice"}, {"pwd", "newPw"}})
	mustSync(t, s)

	assert.True(t, canLogin(t, targetAddr, "app", "alice", "newPw"))
	assert.False(t, canLogin(t, targetAddr, "app", "alice", "oldPw"))
	requireSameUser(t, e, "app.alice")
	requireInSync(t, e, s)
}

// A user removed from the source is removed from the target.
//
//nolint:paralleltest // Tests share the two clusters and reset them.
func TestSyncUserDropped(t *testing.T) {
	e := newEnv(t)

	run(t, e.srcRoot, "app", bson.D{{"createUser", "alice"}, {"pwd", "pw"}, {"roles", bson.A{"read"}}})
	run(t, e.srcRoot, "app", bson.D{{"createUser", "bob"}, {"pwd", "pw"}, {"roles", bson.A{"read"}}})

	s := e.syncer()
	mustSync(t, s)
	require.True(t, canLogin(t, targetAddr, "app", "alice", "pw"))

	run(t, e.srcRoot, "app", bson.D{{"dropUser", "alice"}})
	mustSync(t, s)

	assert.Nil(t, storedUser(t, e.tgtRoot, "app.alice"))
	assert.False(t, canLogin(t, targetAddr, "app", "alice", "pw"))
	assert.True(t, canLogin(t, targetAddr, "app", "bob", "pw"), "other users stay")
	assert.Contains(t, managedUsers(s), "app.bob")
	assert.NotContains(t, managedUsers(s), "app.alice")
	requireInSync(t, e, s)
}

// A user dropped and created again with the same name is a new user: the
// target gets its new credentials and userId.
//
//nolint:paralleltest // Tests share the two clusters and reset them.
func TestSyncUserRecreated(t *testing.T) {
	e := newEnv(t)

	run(t, e.srcRoot, "app", bson.D{{"createUser", "alice"}, {"pwd", "pw1"}, {"roles", bson.A{"read"}}})

	s := e.syncer()
	mustSync(t, s)

	run(t, e.srcRoot, "app", bson.D{{"dropUser", "alice"}})
	run(t, e.srcRoot, "app", bson.D{{"createUser", "alice"}, {"pwd", "pw2"}, {"roles", bson.A{"readWrite"}}})
	mustSync(t, s)

	requireSameUser(t, e, "app.alice")
	assert.True(t, canLogin(t, targetAddr, "app", "alice", "pw2"))
	assert.False(t, canLogin(t, targetAddr, "app", "alice", "pw1"))
}

// Roles granted to or revoked from a user on the source change what the
// user may do on the target.
//
//nolint:paralleltest // Tests share the two clusters and reset them.
func TestSyncUserRolesChanged(t *testing.T) {
	e := newEnv(t)

	run(t, e.srcRoot, "app", bson.D{{"createUser", "alice"}, {"pwd", "pw"}, {"roles", bson.A{"read"}}})

	s := e.syncer()
	mustSync(t, s)
	require.False(t, canInsert(t, targetAddr, "alice", "pw"))

	run(t, e.srcRoot, "app", bson.D{{"grantRolesToUser", "alice"}, {"roles", bson.A{"readWrite"}}})
	mustSync(t, s)
	requireSameUser(t, e, "app.alice")
	assert.True(t, canInsert(t, targetAddr, "alice", "pw"))

	run(t, e.srcRoot, "app", bson.D{{"revokeRolesFromUser", "alice"}, {"roles", bson.A{"readWrite"}}})
	mustSync(t, s)
	requireSameUser(t, e, "app.alice")
	assert.False(t, canInsert(t, targetAddr, "alice", "pw"))
	requireInSync(t, e, s)
}

// Privileges, inherited roles, and restrictions changed on a source role are
// applied to the target role.
//
//nolint:paralleltest // Tests share the two clusters and reset them.
func TestSyncRoleChanged(t *testing.T) {
	e := newEnv(t)

	run(t, e.srcRoot, "app", bson.D{
		{"createRole", "base"}, {"privileges", bson.A{privilege("app", "", "find")}}, {"roles", bson.A{}},
	})
	run(t, e.srcRoot, "app", bson.D{
		{"createRole", "appRole"}, {"privileges", bson.A{privilege("app", "a", "find")}}, {"roles", bson.A{}},
	})
	run(t, e.srcRoot, "app", bson.D{
		{"createUser", "alice"}, {"pwd", "pw"}, {"roles", bson.A{ref("appRole", "app")}},
	})

	s := e.syncer()
	mustSync(t, s)
	require.False(t, canInsert(t, targetAddr, "alice", "pw"))

	run(t, e.srcRoot, "app", bson.D{
		{"grantPrivilegesToRole", "appRole"},
		{"privileges", bson.A{privilege("app", "orders", "insert")}},
	})
	mustSync(t, s)
	requireSameRole(t, e, "app.appRole")
	assert.True(t, canInsert(t, targetAddr, "alice", "pw"))

	run(t, e.srcRoot, "app", bson.D{
		{"revokePrivilegesFromRole", "appRole"},
		{"privileges", bson.A{privilege("app", "orders", "insert")}},
	})
	run(t, e.srcRoot, "app", bson.D{{"grantRolesToRole", "appRole"}, {"roles", bson.A{ref("base", "app")}}})
	run(t, e.srcRoot, "app", bson.D{
		{"updateRole", "base"},
		{"authenticationRestrictions", bson.A{bson.D{{"clientSource", bson.A{"0.0.0.0/0"}}}}},
	})
	mustSync(t, s)
	requireSameRole(t, e, "app.appRole")
	requireSameRole(t, e, "app.base")
	assert.False(t, canInsert(t, targetAddr, "alice", "pw"))
	requireInSync(t, e, s)
}

// A role dropped on the source is dropped on the target, and the users that
// held it no longer reference it.
//
//nolint:paralleltest // Tests share the two clusters and reset them.
func TestSyncRoleDropped(t *testing.T) {
	e := newEnv(t)

	run(t, e.srcRoot, "app", bson.D{
		{"createRole", "writer"}, {"privileges", bson.A{privilege("app", "orders", "insert")}}, {"roles", bson.A{}},
	})
	run(t, e.srcRoot, "app", bson.D{
		{"createUser", "alice"}, {"pwd", "pw"}, {"roles", bson.A{ref("writer", "app"), "read"}},
	})

	s := e.syncer()
	mustSync(t, s)
	require.True(t, canInsert(t, targetAddr, "alice", "pw"))

	// The server also removes the role from every user that holds it.
	run(t, e.srcRoot, "app", bson.D{{"dropRole", "writer"}})
	mustSync(t, s)

	assert.Nil(t, roleDef(t, e.tgtRoot, "app.writer"))
	requireSameUser(t, e, "app.alice")
	assert.False(t, canInsert(t, targetAddr, "alice", "pw"))
	assert.Empty(t, s.Checkpoint().Roles)
	requireInSync(t, e, s)
}

// Users and roles that exist only on the target are none of PCSM's business.
//
//nolint:paralleltest // Tests share the two clusters and reset them.
func TestSyncKeepsTargetOnlyUsersAndRoles(t *testing.T) {
	e := newEnv(t)

	run(t, e.tgtRoot, "app", bson.D{
		{"createRole", "localRole"}, {"privileges", bson.A{}}, {"roles", bson.A{"read"}},
	})
	run(t, e.tgtRoot, "app", bson.D{
		{"createUser", "local"}, {"pwd", "localPw"}, {"roles", bson.A{ref("localRole", "app")}},
	})
	run(t, e.srcRoot, "app", bson.D{{"createUser", "alice"}, {"pwd", "pw"}, {"roles", bson.A{"read"}}})

	s := e.syncer()
	mustSync(t, s)
	run(t, e.srcRoot, "app", bson.D{{"dropUser", "alice"}})
	mustSync(t, s)

	assert.True(t, canLogin(t, targetAddr, "app", "local", "localPw"))
	assert.NotNil(t, roleDef(t, e.tgtRoot, "app.localRole"))
	assert.Nil(t, storedUser(t, e.tgtRoot, "app.alice"))
}

// The user PCSM is authenticated to the target as, and its roles, are never
// overwritten, even when the source has a user or role of the same name.
//
//nolint:paralleltest // Tests share the two clusters and reset them.
func TestSyncNeverChangesTargetConnectionUser(t *testing.T) {
	e := newEnv(t)

	// Give the target connection user a custom role, so its roles are
	// protected too.
	run(t, e.tgtRoot, "admin", bson.D{
		{"createRole", "pcsmExtra"}, {"privileges", bson.A{}}, {"roles", bson.A{"read"}},
	})
	run(t, e.tgtRoot, "admin", bson.D{
		{"grantRolesToUser", targetSyncUser}, {"roles", bson.A{ref("pcsmExtra", "admin")}},
	})
	tgtSync := mustConnectAs(t, targetAddr, "admin", targetSyncUser, syncUserPassword)

	run(t, e.srcRoot, "admin", bson.D{
		{"createRole", "pcsmExtra"}, {"privileges", bson.A{}}, {"roles", bson.A{"readAnyDatabase"}},
	})
	run(t, e.srcRoot, "admin", bson.D{
		{"createUser", targetSyncUser}, {"pwd", targetUserOnSource}, {"roles", bson.A{"read"}},
	})
	run(t, e.srcRoot, "app", bson.D{{"createUser", "alice"}, {"pwd", "pw"}, {"roles", bson.A{"read"}}})

	before := storedUser(t, e.tgtRoot, "admin."+targetSyncUser)
	roleBefore := roleDef(t, e.tgtRoot, "admin.pcsmExtra")

	s := New(e.srcSync, tgtSync, false, Options{})
	mustSync(t, s)

	assert.Equal(t, before, storedUser(t, e.tgtRoot, "admin."+targetSyncUser))
	assert.Equal(t, roleBefore.canon, roleDef(t, e.tgtRoot, "admin.pcsmExtra").canon)
	assert.True(t, canLogin(t, targetAddr, "admin", targetSyncUser, syncUserPassword))
	assert.False(t, canLogin(t, targetAddr, "admin", targetSyncUser, targetUserOnSource))
	requireSameUser(t, e, "app.alice")

	cp := s.Checkpoint()
	assert.Contains(t, managedUsersOf(cp), "app.alice")
	assert.NotContains(t, managedUsersOf(cp), "admin."+targetSyncUser)
	assert.Empty(t, cp.Roles)
}

// A user or role that the target already has with another definition is not
// overwritten but reported. Dropping it from the target resolves the
// conflict: the next pass copies the source one.
//
//nolint:paralleltest // Tests share the two clusters and reset them.
func TestSyncReportsConflicts(t *testing.T) {
	e := newEnv(t)

	run(t, e.tgtRoot, "app", bson.D{
		{"createRole", "reader"}, {"privileges", bson.A{privilege("app", "", "find", "insert")}}, {"roles", bson.A{}},
	})
	run(t, e.tgtRoot, "app", bson.D{{"createUser", "alice"}, {"pwd", "targetPw"}, {"roles", bson.A{"read"}}})

	run(t, e.srcRoot, "app", bson.D{
		{"createRole", "reader"}, {"privileges", bson.A{privilege("app", "", "find")}}, {"roles", bson.A{}},
	})
	run(t, e.srcRoot, "app", bson.D{
		{"createUser", "alice"}, {"pwd", "sourcePw"}, {"roles", bson.A{ref("reader", "app")}},
	})

	s := e.syncer()
	mustSync(t, s)

	status := s.Status()
	assert.Contains(t, status.UserConflicts, "app.alice")
	assert.Equal(t, []string{"app.reader"}, status.RoleConflicts)
	assert.True(t, canLogin(t, targetAddr, "app", "alice", "targetPw"), "the target user is kept")
	assert.False(t, canLogin(t, targetAddr, "app", "alice", "sourcePw"))
	assert.NotContains(t, managedUsers(s), "app.alice")
	assert.NotContains(t, s.Checkpoint().Roles, "app.reader")

	run(t, e.tgtRoot, "app", bson.D{{"dropUser", "alice"}})
	run(t, e.tgtRoot, "app", bson.D{{"dropRole", "reader"}})
	mustSync(t, s)

	status = s.Status()
	assert.NotContains(t, status.UserConflicts, "app.alice")
	assert.Empty(t, status.RoleConflicts)
	requireSameUser(t, e, "app.alice")
	requireSameRole(t, e, "app.reader")
	assert.True(t, canLogin(t, targetAddr, "app", "alice", "sourcePw"))
}

// A synced user that someone drops and creates again on the target is no
// longer PCSM's: another userId. It is neither overwritten nor dropped, even
// by a Syncer restored from a checkpoint that still lists it.
//
//nolint:paralleltest // Tests share the two clusters and reset them.
func TestSyncLeavesUserRecreatedOnTarget(t *testing.T) {
	e := newEnv(t)

	run(t, e.srcRoot, "app", bson.D{{"createUser", "alice"}, {"pwd", "pw"}, {"roles", bson.A{"read"}}})
	run(t, e.srcRoot, "app", bson.D{{"createUser", "bob"}, {"pwd", "pw"}, {"roles", bson.A{"read"}}})

	first := e.syncer()
	mustSync(t, first)
	cp := first.Checkpoint()
	require.Subset(t, managedUsersOf(cp), []string{"app.alice", "app.bob"})

	run(t, e.tgtRoot, "app", bson.D{{"dropUser", "alice"}})
	run(t, e.tgtRoot, "app", bson.D{{"createUser", "alice"}, {"pwd", "targetPw"}, {"roles", bson.A{"read"}}})
	run(t, e.tgtRoot, "app", bson.D{{"dropUser", "bob"}})
	run(t, e.tgtRoot, "app", bson.D{{"createUser", "bob"}, {"pwd", "targetPw"}, {"roles", bson.A{"read"}}})

	// The source changes alice and drops bob.
	run(t, e.srcRoot, "app", bson.D{{"updateUser", "alice"}, {"pwd", "pw2"}})
	run(t, e.srcRoot, "app", bson.D{{"dropUser", "bob"}})

	restarted := e.syncer()
	restarted.Recover(cp)
	mustSync(t, restarted)

	assert.True(t, canLogin(t, targetAddr, "app", "alice", "targetPw"), "alice of the target is kept")
	assert.True(t, canLogin(t, targetAddr, "app", "bob", "targetPw"), "bob of the target is not dropped")
	assert.Contains(t, restarted.Status().UserConflicts, "app.alice")
	assert.NotContains(t, managedUsers(restarted), "app.alice")
	assert.NotContains(t, managedUsers(restarted), "app.bob")
}

// Changes made on the target to a synced user or role are reverted: the
// source is the authority for everything PCSM keeps in sync.
//
//nolint:paralleltest // Tests share the two clusters and reset them.
func TestSyncRevertsTargetDrift(t *testing.T) {
	e := newEnv(t)

	run(t, e.srcRoot, "app", bson.D{
		{"createRole", "reader"}, {"privileges", bson.A{privilege("app", "", "find")}}, {"roles", bson.A{}},
	})
	run(t, e.srcRoot, "app", bson.D{{"createUser", "alice"}, {"pwd", "pw"}, {"roles", bson.A{"read"}}})
	run(t, e.srcRoot, "app", bson.D{{"createUser", "bob"}, {"pwd", "pw"}, {"roles", bson.A{"read"}}})

	s := e.syncer()
	mustSync(t, s)

	run(t, e.tgtRoot, "app", bson.D{{"updateUser", "alice"}, {"pwd", "changedOnTarget"}})
	run(t, e.tgtRoot, "app", bson.D{{"dropUser", "bob"}})
	run(t, e.tgtRoot, "app", bson.D{
		{"grantPrivilegesToRole", "reader"},
		{"privileges", bson.A{privilege("app", "", "insert")}},
	})
	mustSync(t, s)

	requireSameUser(t, e, "app.alice")
	requireSameUser(t, e, "app.bob")
	requireSameRole(t, e, "app.reader")
	assert.True(t, canLogin(t, targetAddr, "app", "alice", "pw"))
	requireInSync(t, e, s)
}

// The ids kept in sync survive a restart through the checkpoint, so a user
// dropped from the source while PCSM was down is still dropped.
//
//nolint:paralleltest // Tests share the two clusters and reset them.
func TestSyncRecoveredDropsAfterRestart(t *testing.T) {
	e := newEnv(t)

	run(t, e.srcRoot, "app", bson.D{
		{"createRole", "reader"}, {"privileges", bson.A{privilege("app", "", "find")}}, {"roles", bson.A{}},
	})
	run(t, e.srcRoot, "app", bson.D{
		{"createUser", "alice"}, {"pwd", "pw"}, {"roles", bson.A{ref("reader", "app")}},
	})

	first := e.syncer()
	mustSync(t, first)

	data, err := bson.Marshal(first.Checkpoint())
	require.NoError(t, err)

	run(t, e.srcRoot, "app", bson.D{{"dropUser", "alice"}})
	run(t, e.srcRoot, "app", bson.D{{"dropRole", "reader"}})

	var cp Checkpoint
	require.NoError(t, bson.Unmarshal(data, &cp))

	restarted := e.syncer()
	restarted.Recover(&cp)
	mustSync(t, restarted)

	assert.Nil(t, storedUser(t, e.tgtRoot, "app.alice"))
	assert.Nil(t, roleDef(t, e.tgtRoot, "app.reader"))

	// Without the checkpoint, the target-only leftovers would be kept.
	run(t, e.srcRoot, "app", bson.D{{"createUser", "bob"}, {"pwd", "pw"}, {"roles", bson.A{"read"}}})
	unaware := e.syncer()
	mustSync(t, unaware)
	run(t, e.srcRoot, "app", bson.D{{"dropUser", "bob"}})
	fresh := e.syncer()
	mustSync(t, fresh)
	assert.NotNil(t, storedUser(t, e.tgtRoot, "app.bob"), "a Syncer that never synced bob does not drop it")
}

// A pass that cannot read the source reports the error and changes nothing.
//
//nolint:paralleltest // Tests share the two clusters and reset them.
func TestSyncReportsMissingPrivileges(t *testing.T) {
	e := newEnv(t)

	run(t, e.srcRoot, "admin", bson.D{{"createUser", "weak"}, {"pwd", "pw"}, {"roles", bson.A{"readAnyDatabase"}}})
	run(t, e.srcRoot, "app", bson.D{{"createUser", "alice"}, {"pwd", "pw"}, {"roles", bson.A{"read"}}})
	weak := mustConnectAs(t, sourceAddr, "admin", "weak", "pw")

	s := New(weak, e.tgtSync, false, Options{})
	err := s.Sync(t.Context())
	require.Error(t, err)
	assert.True(t, isCode(err, 13), "Unauthorized: %v", err)

	status := s.Status()
	require.Error(t, status.Err)
	assert.True(t, status.LastSyncTime.IsZero())
	assert.Nil(t, storedUser(t, e.tgtRoot, "app.alice"))
}

// Run keeps passing until its context ends.
//
//nolint:paralleltest // Tests share the two clusters and reset them.
func TestRunPicksUpChanges(t *testing.T) {
	e := newEnv(t)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	s := New(e.srcSync, e.tgtSync, false, Options{Interval: 200 * time.Millisecond})
	done := make(chan struct{})

	go func() {
		defer close(done)
		s.Run(ctx, true)
	}()

	run(t, e.srcRoot, "app", bson.D{{"createUser", "alice"}, {"pwd", "pw"}, {"roles", bson.A{"read"}}})
	require.Eventually(t, func() bool {
		return canLogin(t, targetAddr, "app", "alice", "pw")
	}, 10*time.Second, 100*time.Millisecond)

	run(t, e.srcRoot, "app", bson.D{{"updateUser", "alice"}, {"pwd", "pw2"}})
	require.Eventually(t, func() bool {
		return canLogin(t, targetAddr, "app", "alice", "pw2")
	}, 10*time.Second, 100*time.Millisecond)

	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not stop after its context was canceled")
	}
}
