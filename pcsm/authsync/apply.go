package authsync

import (
	"context"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/log"
)

const (
	// errCodeRoleNotFound is returned for a missing role, including a
	// missing role that the role being written inherits.
	errCodeRoleNotFound = 31
	// errCodeRoleExists is returned by createRole for an existing role.
	errCodeRoleExists = 51002
)

// outcome lists the changes of a pass that the target acknowledged.
type outcome struct {
	createdRoles []string
	updatedRoles []string
	createdUsers []*user
	updatedUsers []*user
	droppedUsers []string
	droppedRoles []string
}

func (o *outcome) changed() bool {
	return len(o.createdRoles)+len(o.updatedRoles)+len(o.createdUsers)+
		len(o.updatedUsers)+len(o.droppedUsers)+len(o.droppedRoles) != 0
}

// applier writes a plan to the target. Roles go through the role management
// commands. Users are written to admin.system.users directly: no user
// management command accepts stored credentials, and copying the document
// keeps the SCRAM hashes, so passwords stay valid without being known.
type applier struct {
	target          *mongo.Client
	targetIsSharded bool
	lg              log.Logger
}

// apply writes every change of p it can and returns the joined errors of
// those it could not. A failed change does not stop the others.
func (a *applier) apply(ctx context.Context, p *plan) (*outcome, error) {
	out := &outcome{}

	var errs []error

	for _, c := range p.roles {
		created, err := a.upsertRole(ctx, c)
		if err != nil {
			errs = append(errs, errors.Wrapf(err, "role %s", c.role.id))

			continue
		}

		if created {
			out.createdRoles = append(out.createdRoles, c.role.id)
			a.lg.Infof("Created role %s", c.role.id)
		} else {
			out.updatedRoles = append(out.updatedRoles, c.role.id)
			a.lg.Infof("Updated role %s", c.role.id)
		}
	}

	users := a.target.Database(adminDB).Collection(usersCollection,
		options.Collection().SetWriteConcern(writeconcern.Majority()))

	for _, c := range p.users {
		res, err := users.ReplaceOne(ctx,
			bson.D{{"_id", c.user.id}}, c.user.raw, options.Replace().SetUpsert(true))
		if err != nil {
			errs = append(errs, errors.Wrapf(err, "user %s", c.user.id))

			continue
		}

		if res.UpsertedCount != 0 {
			out.createdUsers = append(out.createdUsers, c.user)
			a.lg.Infof("Created user %s", c.user.id)
		} else {
			out.updatedUsers = append(out.updatedUsers, c.user)
			a.lg.Infof("Updated user %s", c.user.id)
		}
	}

	for _, id := range p.dropUsers {
		_, err := users.DeleteOne(ctx, bson.D{{"_id", id}})
		if err != nil {
			errs = append(errs, errors.Wrapf(err, "drop user %s", id))

			continue
		}

		out.droppedUsers = append(out.droppedUsers, id)
		a.lg.Infof("Dropped user %s", id)
	}

	for _, id := range p.dropRoles {
		err := a.dropRole(ctx, id)
		if err != nil {
			errs = append(errs, errors.Wrapf(err, "drop role %s", id))

			continue
		}

		out.droppedRoles = append(out.droppedRoles, id)
		a.lg.Infof("Dropped role %s", id)
	}

	if a.targetIsSharded && len(out.createdUsers)+len(out.updatedUsers)+len(out.droppedUsers) != 0 {
		a.invalidateUserCache(ctx)
	}

	return out, errors.Join(errs...)
}

// upsertRole creates or updates the role, following the plan's guess first
// and the other command when the target changed since it was read. It
// reports whether the role was created.
func (a *applier) upsertRole(ctx context.Context, c roleChange) (bool, error) {
	if c.create {
		err := a.roleCommand(ctx, "createRole", c.role)
		if !isCode(err, errCodeRoleExists) {
			return err == nil, err
		}

		return false, a.roleCommand(ctx, "updateRole", c.role)
	}

	updateErr := a.roleCommand(ctx, "updateRole", c.role)
	if !isCode(updateErr, errCodeRoleNotFound) {
		return false, updateErr
	}

	// RoleNotFound also names a missing inherited role. Only a missing role
	// itself is fixed by creating it.
	err := a.roleCommand(ctx, "createRole", c.role)
	if isCode(err, errCodeRoleExists) {
		return false, updateErr
	}

	return err == nil, err
}

func (a *applier) roleCommand(ctx context.Context, verb string, r *role) error {
	privileges := make(bson.A, 0, len(r.privileges))
	for _, v := range r.privileges {
		privileges = append(privileges, v)
	}

	inherited := make(bson.A, 0, len(r.roles))
	for _, ref := range r.roles {
		inherited = append(inherited, bson.D{{"role", ref.Role}, {"db", ref.DB}})
	}

	restrictions := make(bson.A, 0, len(r.restrictions))
	for _, v := range r.restrictions {
		restrictions = append(restrictions, v)
	}

	err := a.target.Database(r.db).RunCommand(ctx, bson.D{
		{verb, r.name},
		{"privileges", privileges},
		{"roles", inherited},
		{"authenticationRestrictions", restrictions},
		{"writeConcern", bson.D{{"w", "majority"}}},
	}).Err()

	return errors.Wrap(err, verb)
}

func (a *applier) dropRole(ctx context.Context, id string) error {
	db, name := splitID(id)

	err := a.target.Database(db).RunCommand(ctx, bson.D{
		{"dropRole", name},
		{"writeConcern", bson.D{{"w", "majority"}}},
	}).Err()
	if isCode(err, errCodeRoleNotFound) {
		return nil
	}

	return errors.Wrap(err, "dropRole")
}

// invalidateUserCache makes the mongos PCSM is connected to see the user
// documents it just wrote: a mongos caches users and, unlike for a user
// management command, is not told about direct writes. Every mongos also
// refreshes on its own within userCacheInvalidationIntervalSecs (30s by
// default), so a failure here only delays the change.
func (a *applier) invalidateUserCache(ctx context.Context) {
	err := a.target.Database(adminDB).RunCommand(ctx, bson.D{{"invalidateUserCache", 1}}).Err()
	if err != nil {
		a.lg.Debugf("invalidateUserCache: %v; mongos picks up user changes "+
			"within userCacheInvalidationIntervalSecs", err)
	}
}

func isCode(err error, code int32) bool {
	if err == nil {
		return false
	}

	var cmdErr mongo.CommandError
	if errors.As(err, &cmdErr) {
		return cmdErr.Code == code
	}

	var srvErr mongo.ServerError
	if errors.As(err, &srvErr) {
		return srvErr.HasErrorCode(int(code))
	}

	return false
}
