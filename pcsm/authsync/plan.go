package authsync

import (
	"maps"
	"slices"
)

// idSet is a set of user or role ids ("<db>.<name>").
type idSet map[string]struct{}

func newIDSet(ids ...string) idSet {
	s := make(idSet, len(ids))
	for _, id := range ids {
		s[id] = struct{}{}
	}

	return s
}

func (s idSet) has(id string) bool {
	_, ok := s[id]

	return ok
}

func (s idSet) sorted() []string {
	return slices.Sorted(maps.Keys(s))
}

// snapshot is the users and user-defined roles of one cluster, by id.
type snapshot struct {
	users map[string]*user
	roles map[string]*role
}

// managedSet is what PCSM reconciled on the target: every user and role it
// created or updated there, or found already identical. Only these are
// updated over a target change and dropped from the target when they
// disappear from the source; users and roles that exist only on the target
// are never touched.
//
// A user is recorded with the userId of the copy on the target, so a user
// that was dropped and created again on the target, by someone else, is no
// longer PCSM's: it has another userId. Roles have no such identity and are
// recorded by id only.
type managedSet struct {
	users map[string]userIdentity
	roles idSet
}

func newManagedSet() *managedSet {
	return &managedSet{users: make(map[string]userIdentity), roles: make(idSet)}
}

// ownsUser reports whether the target user is the copy PCSM manages.
func (m *managedSet) ownsUser(tgt *user) bool {
	identity, ok := m.users[tgt.id]

	return ok && identity != "" && identity == tgt.identity
}

func (m *managedSet) userIDs() []string {
	return slices.Sorted(maps.Keys(m.users))
}

// protectedSet is what PCSM never changes on the target: the users its
// target connection is authenticated as, and every role they hold, directly
// or by inheritance. Changing them could lock PCSM out of the target.
type protectedSet struct {
	users idSet
	roles idSet
}

type roleChange struct {
	role *role
	// create is set when the role does not exist on the target.
	create bool
}

type userChange struct {
	user *user
	// create is set when the user does not exist on the target.
	create bool
}

// plan is one reconciliation pass. Roles are written before users, so a
// user never references a role still missing on the target; drops come
// last, users first.
type plan struct {
	// roles to create or update, every role after the source roles it inherits.
	roles []roleChange
	// users to create or replace, by id.
	users []userChange
	// dropUsers and dropRoles are managed and gone from the source.
	dropUsers []string
	dropRoles []string

	// inSyncUsers and inSyncRoles already match the source.
	inSyncUsers []*user
	inSyncRoles []string
	// forgetUsers and forgetRoles leave the managed set without a write:
	// gone from both clusters, or now protected.
	forgetUsers []string
	forgetRoles []string
	// skippedUsers and skippedRoles exist on the source but are protected
	// on the target.
	skippedUsers []string
	skippedRoles []string
	// conflictUsers and conflictRoles exist on the source and, with another
	// definition, on the target, which PCSM did not write: a user created
	// on the target separately, with another userId, or a role PCSM does not
	// manage. They are left alone until they match or are dropped from the
	// target.
	conflictUsers []string
	conflictRoles []string
}

func (p *plan) empty() bool {
	return len(p.roles) == 0 && len(p.users) == 0 && len(p.dropUsers) == 0 && len(p.dropRoles) == 0
}

// makePlan reconciles the target with the source.
func makePlan(src, tgt *snapshot, managed *managedSet, prot *protectedSet) *plan {
	p := &plan{}

	for _, id := range orderRoles(src.roles) {
		if prot.roles.has(id) {
			p.skippedRoles = append(p.skippedRoles, id)
			if managed.roles.has(id) {
				p.forgetRoles = append(p.forgetRoles, id)
			}

			continue
		}

		srcRole := src.roles[id]

		tgtRole, ok := tgt.roles[id]
		switch {
		case !ok:
			p.roles = append(p.roles, roleChange{role: srcRole, create: true})
		case tgtRole.canon == srcRole.canon:
			p.inSyncRoles = append(p.inSyncRoles, id)
		case managed.roles.has(id):
			p.roles = append(p.roles, roleChange{role: srcRole})
		default:
			p.conflictRoles = append(p.conflictRoles, id)
		}
	}

	for _, id := range slices.Sorted(maps.Keys(src.users)) {
		_, isManaged := managed.users[id]

		if prot.users.has(id) {
			p.skippedUsers = append(p.skippedUsers, id)
			if isManaged {
				p.forgetUsers = append(p.forgetUsers, id)
			}

			continue
		}

		srcUser := src.users[id]

		tgtUser, ok := tgt.users[id]
		switch {
		case !ok:
			p.users = append(p.users, userChange{user: srcUser, create: true})
		case sameUser(srcUser, tgtUser):
			p.inSyncUsers = append(p.inSyncUsers, srcUser)
		case managed.ownsUser(tgtUser) || sameIdentity(srcUser, tgtUser):
			// Replacing a user with another userId ends the sessions
			// authenticated as it, so only a user that is PCSM's to
			// replace is: its own copy, or a copy of the source user.
			p.users = append(p.users, userChange{user: srcUser})
		default:
			p.conflictUsers = append(p.conflictUsers, id)
			if isManaged {
				p.forgetUsers = append(p.forgetUsers, id)
			}
		}
	}

	for _, id := range managed.userIDs() {
		if _, ok := src.users[id]; ok {
			continue
		}

		tgtUser, onTarget := tgt.users[id]
		if onTarget && !prot.users.has(id) && managed.ownsUser(tgtUser) {
			p.dropUsers = append(p.dropUsers, id)
		} else {
			// Gone from the target too, protected, or replaced on the
			// target by a user PCSM did not write.
			p.forgetUsers = append(p.forgetUsers, id)
		}
	}

	for _, id := range managed.roles.sorted() {
		if _, ok := src.roles[id]; ok {
			continue
		}

		_, onTarget := tgt.roles[id]
		if onTarget && !prot.roles.has(id) {
			p.dropRoles = append(p.dropRoles, id)
		} else {
			p.forgetRoles = append(p.forgetRoles, id)
		}
	}

	return p
}

// orderRoles returns the role ids so that each role follows every role of
// the same set that it inherits: createRole and updateRole reject a role
// that inherits a role missing on the target. Ties break by id, so the order
// is deterministic. The server rejects inheritance cycles; should the input
// contain one anyway, its roles are appended in id order.
func orderRoles(roles map[string]*role) []string {
	ids := slices.Sorted(maps.Keys(roles))

	pending := make(map[string]int, len(ids))
	dependents := make(map[string][]string, len(ids))

	for _, id := range ids {
		for _, parent := range uniqueParents(roles[id]) {
			if _, ok := roles[parent]; !ok || parent == id {
				continue
			}

			pending[id]++
			dependents[parent] = append(dependents[parent], id)
		}
	}

	ready := make([]string, 0, len(ids))
	for _, id := range ids {
		if pending[id] == 0 {
			ready = append(ready, id)
		}
	}

	ordered := make([]string, 0, len(ids))
	done := make(idSet, len(ids))

	for len(ready) != 0 {
		slices.Sort(ready)
		id := ready[0]
		ready = ready[1:]

		ordered = append(ordered, id)
		done[id] = struct{}{}

		for _, child := range dependents[id] {
			pending[child]--
			if pending[child] == 0 {
				ready = append(ready, child)
			}
		}
	}

	for _, id := range ids {
		if !done.has(id) {
			ordered = append(ordered, id)
		}
	}

	return ordered
}

func uniqueParents(r *role) []string {
	parents := make([]string, 0, len(r.roles))
	for _, ref := range r.roles {
		parents = append(parents, ref.id())
	}

	slices.Sort(parents)

	return slices.Compact(parents)
}
