package authsync //nolint:testpackage // Exercises the unexported plan and model.

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func mustMarshal(t *testing.T, doc any) bson.Raw {
	t.Helper()

	raw, err := bson.Marshal(doc)
	require.NoError(t, err)

	return raw
}

// userRaw builds an admin.system.users document. password stands in for the
// SCRAM credential hashes: a different password means different hashes.
func userRaw(t *testing.T, db, name, password string, roles ...bson.D) bson.Raw {
	t.Helper()

	return userRawWithID(t, db, name, password, 0, roles...)
}

// userRawWithID builds the document of a user the server created with the
// given userId seed; zero means no userId.
func userRawWithID(t *testing.T, db, name, password string, seed byte, roles ...bson.D) bson.Raw {
	t.Helper()

	rolesArr := make(bson.A, 0, len(roles))
	for _, r := range roles {
		rolesArr = append(rolesArr, r)
	}

	doc := bson.D{{"_id", db + "." + name}}
	if seed != 0 {
		uuid := make([]byte, 16)
		for i := range uuid {
			uuid[i] = seed
		}

		doc = append(doc, bson.E{Key: "userId", Value: bson.Binary{Subtype: bson.TypeBinaryUUID, Data: uuid}})
	}

	return mustMarshal(t, append(doc, bson.D{
		{"user", name},
		{"db", db},
		{"credentials", bson.D{{"SCRAM-SHA-256", bson.D{
			{"iterationCount", 15000},
			{"salt", "salt-" + password},
			{"storedKey", "stored-" + password},
			{"serverKey", "server-" + password},
		}}}},
		{"roles", rolesArr},
	}...))
}

func newUser(t *testing.T, db, name, password string, roles ...bson.D) *user {
	t.Helper()

	u, err := parseUser(userRaw(t, db, name, password, roles...))
	require.NoError(t, err)

	return u
}

func newUserWithID(t *testing.T, db, name, password string, seed byte, roles ...bson.D) *user {
	t.Helper()

	u, err := parseUser(userRawWithID(t, db, name, password, seed, roles...))
	require.NoError(t, err)

	return u
}

func ref(role, db string) bson.D {
	return bson.D{{"role", role}, {"db", db}}
}

func privilege(db, coll string, actions ...string) bson.D {
	acts := make(bson.A, 0, len(actions))
	for _, a := range actions {
		acts = append(acts, a)
	}

	return bson.D{{"resource", bson.D{{"db", db}, {"collection", coll}}}, {"actions", acts}}
}

func newRole(t *testing.T, db, name string, privileges []bson.D, roles ...bson.D) *role {
	t.Helper()

	privs := make(bson.A, 0, len(privileges))
	for _, p := range privileges {
		privs = append(privs, p)
	}

	inherited := make(bson.A, 0, len(roles))
	for _, r := range roles {
		inherited = append(inherited, r)
	}

	r, err := parseRole(mustMarshal(t, bson.D{
		{"_id", db + "." + name},
		{"role", name},
		{"db", db},
		{"privileges", privs},
		{"roles", inherited},
	}))
	require.NoError(t, err)

	return r
}

func snap(users []*user, roles []*role) *snapshot {
	s := &snapshot{users: map[string]*user{}, roles: map[string]*role{}}
	for _, u := range users {
		s.users[u.id] = u
	}

	for _, r := range roles {
		s.roles[r.id] = r
	}

	return s
}

func noManaged() *managedSet {
	return newManagedSet()
}

// managing returns a managed set holding the given target user copies and
// role ids.
func managing(users []*user, roles ...string) *managedSet {
	m := newManagedSet()
	for _, u := range users {
		m.users[u.id] = u.identity
	}

	for _, id := range roles {
		m.roles[id] = struct{}{}
	}

	return m
}

func idsOf(users []*user) []string {
	ids := make([]string, 0, len(users))
	for _, u := range users {
		ids = append(ids, u.id)
	}

	return ids
}

func uuid(seed byte) *bson.Binary {
	data := make([]byte, 16)
	for i := range data {
		data[i] = seed
	}

	return &bson.Binary{Subtype: bson.TypeBinaryUUID, Data: data}
}

func noProtected() *protectedSet {
	return &protectedSet{users: newIDSet(), roles: newIDSet()}
}

func roleIDs(changes []roleChange) []string {
	ids := make([]string, 0, len(changes))
	for _, c := range changes {
		ids = append(ids, c.role.id)
	}

	return ids
}

func userIDs(changes []userChange) []string {
	ids := make([]string, 0, len(changes))
	for _, c := range changes {
		ids = append(ids, c.user.id)
	}

	return ids
}

func TestParseUser(t *testing.T) {
	t.Parallel()

	u := newUser(t, "app", "alice.smith", "pw", ref("read", "app"))
	assert.Equal(t, "app.alice.smith", u.id)
	assert.Equal(t, "app", u.db)
	assert.Equal(t, "alice.smith", u.name)
	assert.Equal(t, []roleRef{{Role: "read", DB: "app"}}, u.roles)

	_, err := parseUser(mustMarshal(t, bson.D{{"_id", 1}, {"user", "x"}, {"db", "y"}}))
	require.Error(t, err, "a non-string _id is not a user document")
}

func TestSameIdentity(t *testing.T) {
	t.Parallel()

	a := newUserWithID(t, "app", "alice", "pw1", 1)
	assert.True(t, sameIdentity(a, newUserWithID(t, "app", "alice", "pw2", 1)))
	assert.False(t, sameIdentity(a, newUserWithID(t, "app", "alice", "pw1", 2)))
	assert.False(t, sameIdentity(newUser(t, "admin", "ops", "pw1"), newUser(t, "admin", "ops", "pw1")),
		"without a userId there is no identity to match")
}

func TestSplitID(t *testing.T) {
	t.Parallel()

	db, name := splitID("app.alice.smith")
	assert.Equal(t, "app", db)
	assert.Equal(t, "alice.smith", name, "user and role names may contain dots")

	db, name = splitID("$external.CN=client,OU=org")
	assert.Equal(t, "$external", db)
	assert.Equal(t, "CN=client,OU=org", name)
}

// The definition of a role compares equal however the server orders its
// privileges, actions, and inherited roles.
func TestCanonicalRoleIgnoresOrder(t *testing.T) {
	t.Parallel()

	a := newRole(t, "app", "r",
		[]bson.D{privilege("app", "a", "find", "insert"), privilege("app", "b", "update")},
		ref("read", "app"), ref("base", "app"))
	b := newRole(t, "app", "r",
		[]bson.D{privilege("app", "b", "update"), privilege("app", "a", "insert", "find")},
		ref("base", "app"), ref("read", "app"))

	assert.Equal(t, a.canon, b.canon)

	c := newRole(t, "app", "r",
		[]bson.D{privilege("app", "a", "find"), privilege("app", "b", "update")},
		ref("read", "app"), ref("base", "app"))
	assert.NotEqual(t, a.canon, c.canon, "a revoked action is a change")

	d := newRole(t, "app", "r",
		[]bson.D{privilege("app", "a", "find", "insert"), privilege("app", "b", "update")},
		ref("read", "app"))
	assert.NotEqual(t, a.canon, d.canon, "a revoked inherited role is a change")

	e := newRole(t, "admin", "r",
		[]bson.D{privilege("app", "a", "find", "insert"), privilege("reporting", "b", "update")},
		ref("read", "app"), ref("base", "app"))
	assert.NotEqual(t, a.canon, e.canon, "a privilege on another resource is a change")
}

// Privileges on the same resource are one privilege to the server.
func TestCanonicalRoleMergesResources(t *testing.T) {
	t.Parallel()

	split := newRole(t, "app", "r", []bson.D{privilege("app", "a", "find"), privilege("app", "a", "insert")})
	merged := newRole(t, "app", "r", []bson.D{privilege("app", "a", "find", "insert")})

	assert.Equal(t, merged.canon, split.canon)
}

// rolesInfo wraps authenticationRestrictions in another array, and reports
// inherited fields admin.system.roles does not have. Both shapes of the same
// role must compare equal, or every pass would rewrite it.
func TestParseRoleRolesInfoShape(t *testing.T) {
	t.Parallel()

	restriction := bson.D{{"clientSource", bson.A{"10.0.0.0/8"}}, {"serverAddress", bson.A{"127.0.0.1"}}}
	privs := bson.A{
		bson.D{{"resource", bson.D{{"db", "t"}, {"collection", "b"}}}, {"actions", bson.A{"find", "insert"}}},
		bson.D{{"resource", bson.D{{"cluster", true}}}, {"actions", bson.A{"serverStatus"}}},
	}

	stored, err := parseRole(mustMarshal(t, bson.D{
		{"_id", "admin.rr"},
		{"role", "rr"},
		{"db", "admin"},
		{"privileges", privs},
		{"roles", bson.A{ref("read", "t")}},
		{"authenticationRestrictions", bson.A{restriction}},
	}))
	require.NoError(t, err)

	reported, err := parseRole(mustMarshal(t, bson.D{
		{"_id", "admin.rr"},
		{"role", "rr"},
		{"db", "admin"},
		{"privileges", privs},
		{"roles", bson.A{ref("read", "t")}},
		{"authenticationRestrictions", bson.A{bson.A{restriction}}},
		{"inheritedRoles", bson.A{ref("read", "t")}},
		{"inheritedPrivileges", privs},
		{"inheritedAuthenticationRestrictions", bson.A{bson.A{restriction}}},
		{"isBuiltin", false},
	}))
	require.NoError(t, err)

	assert.Equal(t, stored.canon, reported.canon)
	require.Len(t, reported.restrictions, 1)
	assert.Equal(t, bson.TypeEmbeddedDocument, reported.restrictions[0].Type)
}

func TestCanonicalValueSortsKeys(t *testing.T) {
	t.Parallel()

	a := docValue(mustMarshal(t, bson.D{{"a", 1}, {"b", bson.D{{"x", 1}, {"y", 2}}}, {"c", bson.A{1, 2}}}))
	b := docValue(mustMarshal(t, bson.D{{"c", bson.A{1, 2}}, {"b", bson.D{{"y", 2}, {"x", 1}}}, {"a", 1}}))
	c := docValue(mustMarshal(t, bson.D{{"a", 1}, {"b", bson.D{{"x", 1}, {"y", 2}}}, {"c", bson.A{2, 1}}}))

	assert.Equal(t, canonicalValue(a), canonicalValue(b))
	assert.NotEqual(t, canonicalValue(a), canonicalValue(c), "array order is kept")
}

func TestSameUserIgnoresFieldOrder(t *testing.T) {
	t.Parallel()

	src := newUser(t, "app", "alice", "pw", ref("read", "app"))

	reordered, err := parseUser(mustMarshal(t, bson.D{
		{"_id", "app.alice"},
		{"db", "app"},
		{"user", "alice"},
		{"roles", bson.A{ref("read", "app")}},
		{"credentials", bson.D{{"SCRAM-SHA-256", bson.D{
			{"iterationCount", 15000},
			{"salt", "salt-pw"},
			{"storedKey", "stored-pw"},
			{"serverKey", "server-pw"},
		}}}},
	}))
	require.NoError(t, err)

	assert.True(t, sameUser(src, reordered))
	assert.False(t, sameUser(src, newUser(t, "app", "alice", "other", ref("read", "app"))))
}

func TestMakePlan(t *testing.T) { //nolint:maintidx // One table of plan cases.
	t.Parallel()

	reader := newRole(t, "app", "reader", []bson.D{privilege("app", "", "find")})
	writer := newRole(t, "app", "writer", []bson.D{privilege("app", "orders", "insert")}, ref("reader", "app"))
	writerMore := newRole(t, "app", "writer",
		[]bson.D{privilege("app", "orders", "insert", "update")}, ref("reader", "app"))

	// The seed stands for the userId: changing a password or roles keeps it,
	// dropping and creating the user again does not.
	alice := newUserWithID(t, "app", "alice", "pw1", 1, ref("writer", "app"))
	aliceNewPassword := newUserWithID(t, "app", "alice", "pw2", 1, ref("writer", "app"))
	aliceNewRoles := newUserWithID(t, "app", "alice", "pw1", 1, ref("reader", "app"))
	aliceRecreated := newUserWithID(t, "app", "alice", "pw3", 3, ref("writer", "app"))
	aliceOfTarget := newUserWithID(t, "app", "alice", "targetPw", 9, ref("read", "app"))
	bob := newUserWithID(t, "admin", "bob", "pw", 2, ref("readAnyDatabase", "admin"))
	pcsm := newUserWithID(t, "admin", "pcsm", "source-pw", 5, ref("root", "admin"))
	pcsmOfTarget := newUserWithID(t, "admin", "pcsm", "target-pw", 6, ref("root", "admin"))

	tests := []struct {
		name    string
		src     *snapshot
		tgt     *snapshot
		managed *managedSet
		prot    *protectedSet

		roles         []string
		createdRoles  []string
		users         []string
		createdUsers  []string
		dropUsers     []string
		dropRoles     []string
		inSyncUsers   []string
		inSyncRoles   []string
		forgetUsers   []string
		forgetRoles   []string
		skippedUsers  []string
		skippedRoles  []string
		conflictUsers []string
		conflictRoles []string
	}{
		{
			name:         "new users and roles are created, inherited roles first",
			src:          snap([]*user{alice, bob}, []*role{writer, reader}),
			tgt:          snap(nil, nil),
			managed:      noManaged(),
			prot:         noProtected(),
			roles:        []string{"app.reader", "app.writer"},
			createdRoles: []string{"app.reader", "app.writer"},
			users:        []string{"admin.bob", "app.alice"},
			createdUsers: []string{"admin.bob", "app.alice"},
		},
		{
			name:        "identical users and roles are in sync",
			src:         snap([]*user{alice}, []*role{reader, writer}),
			tgt:         snap([]*user{alice}, []*role{reader, writer}),
			managed:     noManaged(),
			prot:        noProtected(),
			inSyncUsers: []string{"app.alice"},
			inSyncRoles: []string{"app.reader", "app.writer"},
		},
		{
			name:    "a changed password replaces the user",
			src:     snap([]*user{aliceNewPassword}, nil),
			tgt:     snap([]*user{alice}, nil),
			managed: managing([]*user{alice}),
			prot:    noProtected(),
			users:   []string{"app.alice"},
		},
		{
			name:    "a copy of the source user is updated even when not managed",
			src:     snap([]*user{aliceNewPassword}, nil),
			tgt:     snap([]*user{alice}, nil),
			managed: noManaged(),
			prot:    noProtected(),
			users:   []string{"app.alice"},
		},
		{
			name:    "changed user roles replace the user",
			src:     snap([]*user{aliceNewRoles}, nil),
			tgt:     snap([]*user{alice}, nil),
			managed: managing([]*user{alice}),
			prot:    noProtected(),
			users:   []string{"app.alice"},
		},
		{
			name:    "a user recreated on the source replaces the managed copy",
			src:     snap([]*user{aliceRecreated}, nil),
			tgt:     snap([]*user{alice}, nil),
			managed: managing([]*user{alice}),
			prot:    noProtected(),
			users:   []string{"app.alice"},
		},
		{
			name:          "a user recreated on the source does not replace an unmanaged one",
			src:           snap([]*user{aliceRecreated}, nil),
			tgt:           snap([]*user{alice}, nil),
			managed:       noManaged(),
			prot:          noProtected(),
			conflictUsers: []string{"app.alice"},
		},
		{
			name:          "a different user created on the target is a conflict, not overwritten",
			src:           snap([]*user{alice}, nil),
			tgt:           snap([]*user{aliceOfTarget}, nil),
			managed:       noManaged(),
			prot:          noProtected(),
			conflictUsers: []string{"app.alice"},
		},
		{
			name:          "a managed user replaced on the target is no longer PCSM's",
			src:           snap([]*user{aliceNewPassword}, nil),
			tgt:           snap([]*user{aliceOfTarget}, nil),
			managed:       managing([]*user{alice}),
			prot:          noProtected(),
			conflictUsers: []string{"app.alice"},
			forgetUsers:   []string{"app.alice"},
		},
		{
			name:      "a managed user and role removed from the source are dropped",
			src:       snap(nil, []*role{reader}),
			tgt:       snap([]*user{alice}, []*role{reader, writer}),
			managed:   managing([]*user{alice}, "app.reader", "app.writer"),
			prot:      noProtected(),
			dropUsers: []string{"app.alice"},
			dropRoles: []string{"app.writer"},

			inSyncRoles: []string{"app.reader"},
		},
		{
			name:        "a managed user replaced on the target is not dropped",
			src:         snap(nil, nil),
			tgt:         snap([]*user{aliceOfTarget}, nil),
			managed:     managing([]*user{alice}),
			prot:        noProtected(),
			forgetUsers: []string{"app.alice"},
		},
		{
			name:    "a target-only user and role are never dropped",
			src:     snap(nil, nil),
			tgt:     snap([]*user{alice}, []*role{reader}),
			managed: noManaged(),
			prot:    noProtected(),
		},
		{
			name:        "a managed user gone from both clusters is forgotten",
			src:         snap(nil, nil),
			tgt:         snap(nil, nil),
			managed:     managing([]*user{alice}, "app.reader"),
			prot:        noProtected(),
			forgetUsers: []string{"app.alice"},
			forgetRoles: []string{"app.reader"},
		},
		{
			name:         "the target connection user is never overwritten",
			src:          snap([]*user{pcsm, alice}, nil),
			tgt:          snap([]*user{pcsmOfTarget}, nil),
			managed:      noManaged(),
			prot:         &protectedSet{users: newIDSet("admin.pcsm"), roles: newIDSet("admin.root")},
			users:        []string{"app.alice"},
			createdUsers: []string{"app.alice"},
			skippedUsers: []string{"admin.pcsm"},
		},
		{
			name:        "a protected user is forgotten, not dropped",
			src:         snap(nil, nil),
			tgt:         snap([]*user{pcsmOfTarget}, nil),
			managed:     managing([]*user{pcsmOfTarget}),
			prot:        &protectedSet{users: newIDSet("admin.pcsm"), roles: newIDSet()},
			forgetUsers: []string{"admin.pcsm"},
		},
		{
			name:         "a role held by the target connection user is not updated",
			src:          snap(nil, []*role{reader, writerMore}),
			tgt:          snap(nil, []*role{reader, writer}),
			managed:      managing(nil, "app.writer"),
			prot:         &protectedSet{users: newIDSet("admin.pcsm"), roles: newIDSet("app.writer")},
			inSyncRoles:  []string{"app.reader"},
			forgetRoles:  []string{"app.writer"},
			skippedRoles: []string{"app.writer"},
		},
		{
			name:        "changed role privileges update the managed role",
			src:         snap(nil, []*role{reader, writerMore}),
			tgt:         snap(nil, []*role{reader, writer}),
			managed:     managing(nil, "app.reader", "app.writer"),
			prot:        noProtected(),
			roles:       []string{"app.writer"},
			inSyncRoles: []string{"app.reader"},
		},
		{
			name:          "a different role defined on the target is a conflict, not overwritten",
			src:           snap(nil, []*role{reader, writerMore}),
			tgt:           snap(nil, []*role{reader, writer}),
			managed:       noManaged(),
			prot:          noProtected(),
			inSyncRoles:   []string{"app.reader"},
			conflictRoles: []string{"app.writer"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			p := makePlan(tt.src, tt.tgt, tt.managed, tt.prot)

			assert.Equal(t, orEmpty(tt.roles), orEmpty(roleIDs(p.roles)), "roles")
			assert.Equal(t, orEmpty(tt.users), orEmpty(userIDs(p.users)), "users")
			assert.Equal(t, orEmpty(tt.dropUsers), orEmpty(p.dropUsers), "dropUsers")
			assert.Equal(t, orEmpty(tt.dropRoles), orEmpty(p.dropRoles), "dropRoles")
			assert.Equal(t, orEmpty(tt.inSyncUsers), orEmpty(idsOf(p.inSyncUsers)), "inSyncUsers")
			assert.Equal(t, orEmpty(tt.inSyncRoles), orEmpty(p.inSyncRoles), "inSyncRoles")
			assert.Equal(t, orEmpty(tt.forgetUsers), orEmpty(p.forgetUsers), "forgetUsers")
			assert.Equal(t, orEmpty(tt.forgetRoles), orEmpty(p.forgetRoles), "forgetRoles")
			assert.Equal(t, orEmpty(tt.skippedUsers), orEmpty(p.skippedUsers), "skippedUsers")
			assert.Equal(t, orEmpty(tt.skippedRoles), orEmpty(p.skippedRoles), "skippedRoles")
			assert.Equal(t, orEmpty(tt.conflictUsers), orEmpty(p.conflictUsers), "conflictUsers")
			assert.Equal(t, orEmpty(tt.conflictRoles), orEmpty(p.conflictRoles), "conflictRoles")

			var created []string
			for _, c := range p.roles {
				if c.create {
					created = append(created, c.role.id)
				}
			}

			assert.Equal(t, orEmpty(tt.createdRoles), orEmpty(created), "created roles")

			created = nil
			for _, c := range p.users {
				if c.create {
					created = append(created, c.user.id)
				}
			}

			assert.Equal(t, orEmpty(tt.createdUsers), orEmpty(created), "created users")
		})
	}
}

func orEmpty(s []string) []string {
	if s == nil {
		return []string{}
	}

	return s
}

func TestOrderRoles(t *testing.T) {
	t.Parallel()

	roleSet := func(rs ...*role) map[string]*role {
		m := map[string]*role{}
		for _, r := range rs {
			m[r.id] = r
		}

		return m
	}

	t.Run("chain", func(t *testing.T) {
		t.Parallel()

		got := orderRoles(roleSet(
			newRole(t, "a", "top", nil, ref("mid", "b")),
			newRole(t, "b", "mid", nil, ref("base", "c")),
			newRole(t, "c", "base", nil, ref("read", "c")),
		))
		assert.Equal(t, []string{"c.base", "b.mid", "a.top"}, got)
	})

	t.Run("diamond", func(t *testing.T) {
		t.Parallel()

		got := orderRoles(roleSet(
			newRole(t, "x", "d", nil, ref("b", "x"), ref("c", "x")),
			newRole(t, "x", "c", nil, ref("a", "x")),
			newRole(t, "x", "b", nil, ref("a", "x")),
			newRole(t, "x", "a", nil),
		))
		assert.Equal(t, []string{"x.a", "x.b", "x.c", "x.d"}, got)
	})

	t.Run("duplicate and self references", func(t *testing.T) {
		t.Parallel()

		got := orderRoles(roleSet(
			newRole(t, "x", "b", nil, ref("a", "x"), ref("a", "x"), ref("b", "x")),
			newRole(t, "x", "a", nil),
		))
		assert.Equal(t, []string{"x.a", "x.b"}, got)
	})

	t.Run("a cycle keeps every role", func(t *testing.T) {
		t.Parallel()

		got := orderRoles(roleSet(
			newRole(t, "x", "a", nil, ref("b", "x")),
			newRole(t, "x", "b", nil, ref("a", "x")),
			newRole(t, "x", "c", nil),
		))
		assert.Equal(t, []string{"x.c", "x.a", "x.b"}, got)
	})
}

// The managed set grows by what was written or found in sync and shrinks by
// what was dropped or forgotten; a failed change leaves its entry as it was.
// A user is recorded with the userId of its target copy.
func TestUpdateManaged(t *testing.T) {
	t.Parallel()

	s := New(nil, nil, false, Options{})
	s.Recover(&Checkpoint{
		Users: []ManagedUser{
			{ID: "app.dropped", UserID: uuid(1)},
			{ID: "app.dropFailed", UserID: uuid(2)},
			{ID: "app.gone", UserID: uuid(3)},
			{ID: "app.kept", UserID: uuid(4)},
			{ID: "app.recreated", UserID: uuid(5)},
		},
		Roles: []string{"app.oldRole"},
	})

	p := &plan{
		inSyncUsers: []*user{newUserWithID(t, "app", "kept", "pw", 4)},
		forgetUsers: []string{"app.gone"},
		dropUsers:   []string{"app.dropped", "app.dropFailed"},
		inSyncRoles: []string{"app.inSync"},
		dropRoles:   []string{"app.oldRole"},
	}
	out := &outcome{
		createdUsers: []*user{newUserWithID(t, "app", "new", "pw", 6)},
		updatedUsers: []*user{newUserWithID(t, "app", "recreated", "pw", 7)},
		droppedUsers: []string{"app.dropped"},
		createdRoles: []string{"app.newRole"},
		droppedRoles: []string{"app.oldRole"},
	}

	s.updateManaged(p, out)

	cp := s.Checkpoint()
	assert.Equal(t, []ManagedUser{
		{ID: "app.dropFailed", UserID: uuid(2)},
		{ID: "app.kept", UserID: uuid(4)},
		{ID: "app.new", UserID: uuid(6)},
		{ID: "app.recreated", UserID: uuid(7)},
	}, cp.Users)
	assert.Equal(t, []string{"app.inSync", "app.newRole"}, cp.Roles)

	status := s.Status()
	assert.Equal(t, 4, status.Users)
	assert.Equal(t, 2, status.Roles)
}

func TestCheckpointRoundTrip(t *testing.T) {
	t.Parallel()

	s := New(nil, nil, false, Options{})
	s.Recover(&Checkpoint{
		Users: []ManagedUser{{ID: "b.u", UserID: uuid(1)}, {ID: "a.u"}},
		Roles: []string{"a.r"},
	})

	data, err := bson.Marshal(s.Checkpoint())
	require.NoError(t, err)

	var cp Checkpoint
	require.NoError(t, bson.Unmarshal(data, &cp))
	assert.Equal(t, []ManagedUser{{ID: "a.u"}, {ID: "b.u", UserID: uuid(1)}}, cp.Users,
		"sorted by id; a user without a userId keeps none")
	assert.Equal(t, []string{"a.r"}, cp.Roles)

	restored := New(nil, nil, false, Options{})
	restored.Recover(&cp)
	assert.Equal(t, s.Checkpoint(), restored.Checkpoint())

	empty := New(nil, nil, false, Options{})
	empty.Recover(nil)
	assert.Empty(t, empty.Checkpoint().Users)
	assert.Empty(t, empty.Checkpoint().Roles)
}

// A managed user without a userId owns nothing: PCSM cannot prove the target
// user is its copy.
func TestOwnsUserNeedsIdentity(t *testing.T) {
	t.Parallel()

	withID := newUserWithID(t, "app", "alice", "pw", 1)
	withoutID := newUser(t, "app", "alice", "pw")

	assert.True(t, managing([]*user{withID}).ownsUser(withID))
	assert.False(t, managing([]*user{withID}).ownsUser(newUserWithID(t, "app", "alice", "pw", 2)))
	assert.False(t, managing([]*user{withoutID}).ownsUser(withoutID))
	assert.False(t, noManaged().ownsUser(withID))
}
