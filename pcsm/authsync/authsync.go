/*
Package authsync keeps the users and user-defined roles of the target cluster
in sync with the source cluster.

Change streams do not report writes to admin.system.users or
admin.system.roles, so a Syncer polls both on the source and reconciles the
target in passes: roles through the role management commands, in inheritance
order; users by copying their admin.system.users documents, which keeps the
SCRAM credential hashes (passwords are never known to PCSM) and the userId.
Only MongoDB core features are used, so it works the same on MongoDB
Community, Enterprise, and Percona Server for MongoDB, on replica sets and on
sharded clusters through mongos.

A Syncer changes on the target only what it reconciled there before, or what
is missing there: it never overwrites a user or role the target already had
with another definition, and reports it as a conflict instead (a user whose
userId matches the source user is a copy, and is updated). It drops only
what it reconciled before and the source no longer has; the ids are kept in
the checkpoint. It never changes the users its target connection is
authenticated as, nor the roles they hold.
*/
package authsync

import (
	"context"
	"maps"
	"slices"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/percona/percona-clustersync-mongodb/config"
	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/log"
)

// Options configures a Syncer.
type Options struct {
	// Interval is the time between passes. Zero means
	// [config.UsersAndRolesSyncInterval].
	Interval time.Duration
}

// Status describes the users and roles sync.
type Status struct {
	// LastSyncTime is when the last pass without errors completed: the
	// target matched the source as read by that pass. Zero before the first.
	LastSyncTime time.Time
	// Users is the number of users kept in sync.
	Users int
	// Roles is the number of user-defined roles kept in sync.
	Roles int
	// UserConflicts and RoleConflicts list the source users and roles that
	// are not synced because the target has another one of the same name
	// that PCSM does not manage. Dropping it from the target, or making it
	// identical, resolves the conflict on the next pass.
	UserConflicts []string
	RoleConflicts []string
	// Err is the error of the last pass; nil when it succeeded.
	Err error
}

// Checkpoint is the persisted state of a Syncer: the users and roles it
// keeps in sync. It holds no credentials.
type Checkpoint struct {
	Users []ManagedUser `bson:"users,omitempty"`
	Roles []string      `bson:"roles,omitempty"`
}

// ManagedUser is a user kept in sync, with the userId of its copy on the
// target.
type ManagedUser struct {
	ID     string       `bson:"_id"`
	UserID *bson.Binary `bson:"userId,omitempty"`
}

// Syncer reconciles the target users and roles with the source.
type Syncer struct {
	source          *mongo.Client
	target          *mongo.Client
	targetIsSharded bool
	interval        time.Duration

	// passMu serializes passes: the run's loop and finalization both run them.
	passMu sync.Mutex
	// warned lists the protected ids already reported. Guarded by passMu.
	warned idSet
	// lastErr is the error text of the previous pass. Guarded by passMu.
	lastErr string

	mu      sync.Mutex
	managed *managedSet
	status  Status
}

// New creates a Syncer. It does not touch either cluster.
func New(source, target *mongo.Client, targetIsSharded bool, opts Options) *Syncer {
	interval := opts.Interval
	if interval <= 0 {
		interval = config.UsersAndRolesSyncInterval
	}

	return &Syncer{
		source:          source,
		target:          target,
		targetIsSharded: targetIsSharded,
		interval:        interval,
		warned:          make(idSet),
		managed:         newManagedSet(),
	}
}

// Status returns the current status.
func (s *Syncer) Status() Status {
	s.mu.Lock()
	defer s.mu.Unlock()

	status := s.status
	status.UserConflicts = slices.Clone(s.status.UserConflicts)
	status.RoleConflicts = slices.Clone(s.status.RoleConflicts)

	return status
}

// Checkpoint returns the users and roles the Syncer keeps in sync.
func (s *Syncer) Checkpoint() *Checkpoint {
	s.mu.Lock()
	defer s.mu.Unlock()

	cp := &Checkpoint{Roles: s.managed.roles.sorted()}
	for _, id := range s.managed.userIDs() {
		cp.Users = append(cp.Users, ManagedUser{ID: id, UserID: s.managed.users[id].binary()})
	}

	return cp
}

// Recover restores the ids kept in sync from a checkpoint. Call it before
// the first pass.
func (s *Syncer) Recover(cp *Checkpoint) {
	if cp == nil {
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.managed = newManagedSet()
	for _, u := range cp.Users {
		s.managed.users[u.ID] = identityOfBinary(u.UserID)
	}

	for _, id := range cp.Roles {
		s.managed.roles[id] = struct{}{}
	}

	s.status.Users = len(s.managed.users)
	s.status.Roles = len(s.managed.roles)
}

// Run runs a pass every interval until ctx is done, the first one at once
// when immediate is set. Errors are recorded in the status and logged; the
// next pass retries.
func (s *Syncer) Run(ctx context.Context, immediate bool) {
	if immediate {
		_ = s.Sync(ctx)
	}

	t := time.NewTicker(s.interval)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}

		_ = s.Sync(ctx)
	}
}

// Sync runs one pass: it reads both clusters, writes the differences to the
// target, and records the result in the status. It returns the error of the
// pass, which joins the errors of every change that failed.
func (s *Syncer) Sync(ctx context.Context) error {
	s.passMu.Lock()
	defer s.passMu.Unlock()

	lg := log.New("users-roles")

	err := s.sync(ctx, lg)
	if ctx.Err() != nil {
		// A canceled pass says nothing about the clusters.
		return errors.Wrap(ctx.Err(), "sync users and roles")
	}

	s.mu.Lock()
	s.status.Err = err
	if err == nil {
		s.status.LastSyncTime = time.Now()
	}
	s.mu.Unlock()

	switch {
	case err == nil && s.lastErr != "":
		lg.Info("Users and roles are in sync again")
	case err != nil && err.Error() != s.lastErr:
		lg.Error(err, "Sync users and roles")
	}

	s.lastErr = ""
	if err != nil {
		s.lastErr = err.Error()
	}

	return err
}

func (s *Syncer) sync(ctx context.Context, lg log.Logger) error {
	managed := s.copyManaged()

	src, err := readSource(ctx, s.source)
	if err != nil {
		return err
	}

	userIDs := newIDSet(managed.userIDs()...)
	for id := range src.users {
		userIDs[id] = struct{}{}
	}

	roleIDs := newIDSet(managed.roles.sorted()...)
	for id := range src.roles {
		roleIDs[id] = struct{}{}
	}

	tgt, builtin, err := readTarget(ctx, s.target, userIDs.sorted(), roleIDs.sorted())
	if err != nil {
		return err
	}

	prot, err := readProtected(ctx, s.target)
	if err != nil {
		return errors.Wrap(err, "read target connection user")
	}

	// A source role that is built in on the target (a newer server version
	// can add built-in roles) cannot be written; leave it to the target.
	for id := range builtin {
		prot.roles[id] = struct{}{}
	}

	p := makePlan(src, tgt, managed, prot)
	s.warnSkipped(lg, p, builtin)

	s.mu.Lock()
	s.status.UserConflicts = p.conflictUsers
	s.status.RoleConflicts = slices.Sorted(slices.Values(p.conflictRoles))
	s.mu.Unlock()

	var out *outcome
	var applyErr error

	if p.empty() {
		out = &outcome{}
	} else {
		a := &applier{target: s.target, targetIsSharded: s.targetIsSharded, lg: lg}
		out, applyErr = a.apply(ctx, p)
	}

	s.updateManaged(p, out)

	if out.changed() {
		lg.Infof("Users and roles synced: roles created %d, updated %d, dropped %d; "+
			"users created %d, updated %d, dropped %d",
			len(out.createdRoles), len(out.updatedRoles), len(out.droppedRoles),
			len(out.createdUsers), len(out.updatedUsers), len(out.droppedUsers))
	} else {
		lg.Trace("Users and roles are in sync")
	}

	return applyErr
}

func (s *Syncer) copyManaged() *managedSet {
	s.mu.Lock()
	defer s.mu.Unlock()

	return &managedSet{
		users: maps.Clone(s.managed.users),
		roles: maps.Clone(s.managed.roles),
	}
}

// updateManaged records what the target now holds on PCSM's behalf: the ids
// found in sync or written, less those dropped or forgotten. A change that
// failed leaves its id as it was, so a failed drop is retried.
func (s *Syncer) updateManaged(p *plan, out *outcome) {
	s.mu.Lock()
	defer s.mu.Unlock()

	// The target now holds the source document, with the source userId.
	for _, users := range [][]*user{p.inSyncUsers, out.createdUsers, out.updatedUsers} {
		for _, u := range users {
			s.managed.users[u.id] = u.identity
		}
	}

	for _, ids := range [][]string{p.forgetUsers, out.droppedUsers} {
		for _, id := range ids {
			delete(s.managed.users, id)
		}
	}

	for _, ids := range [][]string{p.inSyncRoles, out.createdRoles, out.updatedRoles} {
		for _, id := range ids {
			s.managed.roles[id] = struct{}{}
		}
	}

	for _, ids := range [][]string{p.forgetRoles, out.droppedRoles} {
		for _, id := range ids {
			delete(s.managed.roles, id)
		}
	}

	s.status.Users = len(s.managed.users)
	s.status.Roles = len(s.managed.roles)
}

// warnSkipped reports each source user and role left out of the sync once
// per Syncer.
func (s *Syncer) warnSkipped(lg log.Logger, p *plan, builtin idSet) {
	warn := func(key, msg string, args ...any) {
		if s.warned.has(key) {
			return
		}

		s.warned[key] = struct{}{}
		lg.Warnf(msg, args...)
	}

	for _, id := range p.skippedUsers {
		warn("protected-user:"+id,
			"User %s is not synced: PCSM is authenticated to the target as this user", id)
	}

	for _, id := range slices.Sorted(slices.Values(p.skippedRoles)) {
		if builtin.has(id) {
			warn("builtin-role:"+id, "Role %s is not synced: it is a built-in role on the target", id)
		} else {
			warn("protected-role:"+id, "Role %s is not synced: the PCSM target user holds this role", id)
		}
	}

	for _, id := range p.conflictUsers {
		warn("conflict-user:"+id, "User %s is not synced: the target has another user of this name. "+
			"Drop it from the target to have it replaced by the source user", id)
	}

	for _, id := range slices.Sorted(slices.Values(p.conflictRoles)) {
		warn("conflict-role:"+id, "Role %s is not synced: the target has another definition of it. "+
			"Drop it from the target, or make it identical, to have it synced", id)
	}
}
