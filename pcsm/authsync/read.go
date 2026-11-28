package authsync

import (
	"context"
	"slices"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/percona/percona-clustersync-mongodb/config"
	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/log"
	"github.com/percona/percona-clustersync-mongodb/util"
)

const (
	adminDB         = "admin"
	usersCollection = "system.users"
	rolesCollection = "system.roles"

	// rolesInfoBatch bounds the roles one rolesInfo call asks for. The reply
	// lists inherited privileges too and must fit in one 16 MiB document.
	rolesInfoBatch = 100
)

// readSource reads every user and user-defined role of the source. The
// documents come from admin.system.users and admin.system.roles, which need
// the find privilege on both (the built-in backup role grants it).
func readSource(ctx context.Context, source *mongo.Client) (*snapshot, error) {
	users, err := findUsers(ctx, source, bson.D{})
	if err != nil {
		return nil, errors.Wrap(err, "read source users")
	}

	roles, err := findRoles(ctx, source)
	if err != nil {
		return nil, errors.Wrap(err, "read source roles")
	}

	return &snapshot{users: users, roles: roles}, nil
}

// readTarget reads the target users and roles named by userIDs and roleIDs.
// Roles come from rolesInfo, not admin.system.roles: the built-in restore
// role, enough to write users, may not read that collection. A built-in
// role is reported in builtin so the plan leaves it alone.
func readTarget(
	ctx context.Context,
	target *mongo.Client,
	userIDs, roleIDs []string,
) (*snapshot, idSet, error) {
	users := map[string]*user{}

	if len(userIDs) != 0 {
		var err error

		users, err = findUsers(ctx, target, bson.D{{"_id", bson.D{{"$in", userIDs}}}})
		if err != nil {
			return nil, nil, errors.Wrap(err, "read target users")
		}
	}

	roles, builtin, err := rolesInfo(ctx, target, roleIDs)
	if err != nil {
		return nil, nil, errors.Wrap(err, "read target roles")
	}

	return &snapshot{users: users, roles: roles}, builtin, nil
}

func findUsers(ctx context.Context, client *mongo.Client, filter bson.D) (map[string]*user, error) {
	cur, err := client.Database(adminDB).Collection(usersCollection).
		Find(ctx, filter, options.Find().SetSort(bson.D{{"_id", 1}}))
	if err != nil {
		return nil, errors.Wrap(err, "find")
	}

	defer closeCursor(ctx, cur)

	users := make(map[string]*user)

	for cur.Next(ctx) {
		u, err := parseUser(slices.Clone(cur.Current))
		if err != nil {
			return nil, err
		}

		users[u.id] = u
	}

	return users, errors.Wrap(cur.Err(), "cursor")
}

func findRoles(ctx context.Context, client *mongo.Client) (map[string]*role, error) {
	cur, err := client.Database(adminDB).Collection(rolesCollection).
		Find(ctx, bson.D{}, options.Find().SetSort(bson.D{{"_id", 1}}))
	if err != nil {
		return nil, errors.Wrap(err, "find")
	}

	defer closeCursor(ctx, cur)

	roles := make(map[string]*role)

	for cur.Next(ctx) {
		r, err := parseRole(cur.Current)
		if err != nil {
			return nil, err
		}

		roles[r.id] = r
	}

	return roles, errors.Wrap(cur.Err(), "cursor")
}

func closeCursor(ctx context.Context, cur *mongo.Cursor) {
	//nolint:contextcheck // Closing must outlive the cancellation of the read it ends.
	err := util.CtxWithTimeout(context.WithoutCancel(ctx), config.CloseCursorTimeout, cur.Close)
	if err != nil {
		log.Ctx(ctx).Error(err, "Close cursor")
	}
}

type rolesInfoReply struct {
	Roles []bson.Raw `bson:"roles"`
}

type rolesInfoEntry struct {
	Role           string    `bson:"role"`
	DB             string    `bson:"db"`
	IsBuiltin      bool      `bson:"isBuiltin"`
	InheritedRoles []roleRef `bson:"inheritedRoles"`
}

// rolesInfo returns the definitions of the named roles that exist on the
// target, and the ids of those that are built in.
func rolesInfo(ctx context.Context, target *mongo.Client, ids []string) (map[string]*role, idSet, error) {
	roles := make(map[string]*role)
	builtin := make(idSet)

	for batch := range slices.Chunk(ids, rolesInfoBatch) {
		var reply rolesInfoReply

		err := target.Database(adminDB).RunCommand(ctx, bson.D{
			{"rolesInfo", roleRefs(batch)},
			{"showPrivileges", true},
			{"showAuthenticationRestrictions", true},
		}).Decode(&reply)
		if err != nil {
			return nil, nil, errors.Wrap(err, "rolesInfo")
		}

		for _, raw := range reply.Roles {
			var entry rolesInfoEntry

			err = bson.Unmarshal(raw, &entry)
			if err != nil {
				return nil, nil, errors.Wrap(err, "decode rolesInfo")
			}

			if entry.IsBuiltin {
				builtin[roleRef{Role: entry.Role, DB: entry.DB}.id()] = struct{}{}

				continue
			}

			r, err := parseRole(raw)
			if err != nil {
				return nil, nil, err
			}

			roles[r.id] = r
		}
	}

	return roles, builtin, nil
}

type connectionStatusReply struct {
	AuthInfo struct {
		AuthenticatedUsers []struct {
			User string `bson:"user"`
			DB   string `bson:"db"`
		} `bson:"authenticatedUsers"`
		AuthenticatedUserRoles []roleRef `bson:"authenticatedUserRoles"`
	} `bson:"authInfo"`
}

// readProtected returns the users the target connection is authenticated as
// and every role they hold, directly or by inheritance. Without
// authentication both sets are empty.
func readProtected(ctx context.Context, target *mongo.Client) (*protectedSet, error) {
	var status connectionStatusReply

	err := target.Database(adminDB).RunCommand(ctx, bson.D{{"connectionStatus", 1}}).Decode(&status)
	if err != nil {
		return nil, errors.Wrap(err, "connectionStatus")
	}

	prot := &protectedSet{users: make(idSet), roles: make(idSet)}

	for _, u := range status.AuthInfo.AuthenticatedUsers {
		prot.users[u.DB+"."+u.User] = struct{}{}
	}

	direct := make([]string, 0, len(status.AuthInfo.AuthenticatedUserRoles))
	for _, r := range status.AuthInfo.AuthenticatedUserRoles {
		direct = append(direct, r.id())
		prot.roles[r.id()] = struct{}{}
	}

	for batch := range slices.Chunk(direct, rolesInfoBatch) {
		var reply rolesInfoReply

		err := target.Database(adminDB).RunCommand(ctx, bson.D{
			{"rolesInfo", roleRefs(batch)},
		}).Decode(&reply)
		if err != nil {
			return nil, errors.Wrap(err, "rolesInfo of the target connection roles")
		}

		for _, raw := range reply.Roles {
			var entry rolesInfoEntry

			err = bson.Unmarshal(raw, &entry)
			if err != nil {
				return nil, errors.Wrap(err, "decode rolesInfo")
			}

			for _, r := range entry.InheritedRoles {
				prot.roles[r.id()] = struct{}{}
			}
		}
	}

	return prot, nil
}

func roleRefs(ids []string) bson.A {
	refs := make(bson.A, 0, len(ids))
	for _, id := range ids {
		db, name := splitID(id)
		refs = append(refs, bson.D{{"role", name}, {"db", db}})
	}

	return refs
}

// splitID splits "<db>.<name>". Database names cannot contain a dot; user
// and role names can.
func splitID(id string) (string, string) {
	db, name, _ := strings.Cut(id, ".")

	return db, name
}
