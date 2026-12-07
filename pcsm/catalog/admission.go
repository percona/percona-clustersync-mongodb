package catalog

import (
	"context"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/log"
)

// Intent is what a target command does to the namespace it names.
type Intent int

const (
	// IntentCreate creates the namespace when it is absent.
	IntentCreate Intent = iota + 1
	// IntentWrite writes into the collection the run has under the name, or
	// creates its indexes or shards it: an absent name is created first.
	IntentWrite
	// IntentModify changes the options or indexes of the collection or view
	// the run has under the name; an absent name needs nothing.
	IntentModify
	// IntentDrop drops the namespace.
	IntentDrop
	// IntentRenameFrom renames the namespace away.
	IntentRenameFrom
	// IntentRenameTo renames another collection onto the name.
	IntentRenameTo
)

func (i Intent) String() string {
	switch i {
	case IntentCreate:
		return "create if absent"
	case IntentWrite:
		return "write"
	case IntentModify:
		return "modify"
	case IntentDrop:
		return "drop"
	case IntentRenameFrom:
		return "rename from"
	case IntentRenameTo:
		return "rename to"
	}

	return "unknown intent"
}

// admission is one namespace a target command acts on, with what it does.
type admission struct {
	intent Intent
	ns     Namespace
}

// collisionPolicy is what one collision resolution does to the target before
// the run acts on it. Every resolution implements every case.
type collisionPolicy interface {
	// prepare judges dbs, the target databases the clone is about to copy
	// into, and records them. Earlier records are already discarded.
	prepare(ctx context.Context, c *Catalog, dbs []string) error
	// admit lets the run act on ns with intent, or returns the
	// *TargetDatabaseError that stops it.
	admit(ctx context.Context, c *Catalog, intent Intent, ns Namespace) error
	// sourceDropDatabase applies a source dropDatabase of db that is not
	// older than the database's current use.
	sourceDropDatabase(ctx context.Context, c *Catalog, db string, selected, afterClone bool) error
	// readsTarget reports whether admitting a first use can read or change
	// the target; replication drains its workers before such a use.
	readsTarget() bool
	// overwritesOnRename reports whether a rename onto to may replace what
	// the target holds there. It is asked before the rename is admitted.
	overwritesOnRename(c *Catalog, to Namespace) bool
}

// policyFor returns the policy of r. An unknown value, which parsing rejects
// at start and at recovery, gets a policy that admits nothing.
//
//nolint:ireturn // The policy is the resolution's behavior; callers only use the interface.
func policyFor(r CollisionResolution) collisionPolicy {
	switch r {
	case CollisionFailDatabases:
		return databaseUnitPolicy{dropOccupied: false}
	case CollisionDropDatabases:
		return databaseUnitPolicy{dropOccupied: true}
	case CollisionFailCollections:
		return collectionUnitPolicy{}
	case CollisionDropCollections:
		return dropCollectionsPolicy{}
	}

	return unknownPolicy{resolution: r}
}

// Admit lets the run act on ns with intent, or returns the error that stops
// it, a *TargetDatabaseError that is never treated as skippable.
func (c *Catalog) Admit(ctx context.Context, intent Intent, ns Namespace) error {
	return c.policy.admit(ctx, c, intent, ns)
}

// runAdmitted admits every namespace a target command acts on, once, then
// sends the command with retries.
func (c *Catalog) runAdmitted(ctx context.Context, admissions []admission, send func(context.Context) error) error {
	for _, a := range admissions {
		err := c.policy.admit(ctx, c, a.intent, a.ns)
		if err != nil {
			return err
		}
	}

	return c.send(ctx, send)
}

// databaseUnitPolicy judges whole target databases: failDbs fails on an
// occupied one, dropDbs drops it. A recorded database lets the run create,
// drop and overwrite anything in it without another check.
type databaseUnitPolicy struct {
	dropOccupied bool
}

func (p databaseUnitPolicy) prepare(ctx context.Context, c *Catalog, dbs []string) error {
	listed, err := c.port.listDatabases(ctx, dbs)
	if err != nil {
		return &TargetDatabaseError{Err: err}
	}

	var occupied []string

	for _, db := range dbs {
		if listed[db] {
			occupied = append(occupied, db)
		}
	}

	if !p.dropOccupied && len(occupied) != 0 {
		return &TargetDatabaseError{Err: NamespaceCollisionError{Databases: occupied}}
	}

	for _, db := range occupied {
		err = c.dropOccupiedDatabase(ctx, db)
		if err != nil {
			return err
		}

		c.recordDatabases(db)
	}

	c.recordDatabases(dbs...)

	return nil
}

func (p databaseUnitPolicy) admit(ctx context.Context, c *Catalog, _ Intent, ns Namespace) error {
	db := ns.Database
	if c.IsDatabaseRecorded(db) {
		return nil
	}

	listed, err := c.port.listDatabases(ctx, []string{db})
	if err != nil {
		return &TargetDatabaseError{Err: errors.Wrapf(err, "check target database %q", db)}
	}

	if listed[db] {
		if !p.dropOccupied {
			return &TargetDatabaseError{Err: NamespaceCollisionError{Databases: []string{db}}}
		}

		err = c.dropOccupiedDatabase(ctx, db)
		if err != nil {
			return err
		}
	}

	c.recordDatabases(db)

	return c.saveRecord(ctx, db)
}

func (databaseUnitPolicy) sourceDropDatabase(
	ctx context.Context, c *Catalog, db string, selected, afterClone bool,
) error {
	lg := log.Ctx(ctx)

	switch {
	case !c.IsDatabaseRecorded(db):
		lg.Debugf("Database %q is not in use on the target; skipped", db)

		return nil
	case afterClone:
		return c.releaseDatabase(ctx, db)
	case selected:
		err := c.DropDatabase(ctx, db)
		if err != nil {
			return err
		}

		lg.Infof("Database %q has been dropped", db)

		return nil
	default:
		lg.Debugf("Database %q dropped inside the clone window and excluded; skipped", db)

		return nil
	}
}

func (databaseUnitPolicy) readsTarget() bool { return true }

// overwritesOnRename: under failDbs a rename replaces its destination only in
// a database the run already uses, the database being the collision unit; a
// catalog entry is no evidence the run created the destination. dropDbs
// replaces it as before.
func (p databaseUnitPolicy) overwritesOnRename(c *Catalog, to Namespace) bool {
	return p.dropOccupied || c.IsDatabaseRecorded(to.Database)
}

// dropCollectionsPolicy checks nothing: each collection is dropped right
// before the run creates it, as PCSM did before collision resolutions.
type dropCollectionsPolicy struct{}

func (dropCollectionsPolicy) prepare(_ context.Context, c *Catalog, dbs []string) error {
	c.recordDatabases(dbs...)

	return nil
}

func (dropCollectionsPolicy) admit(_ context.Context, c *Catalog, _ Intent, ns Namespace) error {
	if !c.IsDatabaseRecorded(ns.Database) {
		c.recordDatabases(ns.Database)
	}

	return nil
}

func (dropCollectionsPolicy) sourceDropDatabase(
	ctx context.Context, c *Catalog, db string, selected, afterClone bool,
) error {
	recorded := c.IsDatabaseRecorded(db)

	if selected {
		err := c.DropDatabase(ctx, db)
		if err != nil {
			return err
		}

		log.Ctx(ctx).Infof("Database %q has been dropped", db)
	}

	if recorded && afterClone {
		c.releaseDatabaseRecord(ctx, db)
	}

	return nil
}

func (dropCollectionsPolicy) readsTarget() bool { return false }

func (dropCollectionsPolicy) overwritesOnRename(*Catalog, Namespace) bool { return true }

// unknownPolicy admits nothing: an unknown resolution must never fall into a
// dropping path.
type unknownPolicy struct {
	resolution CollisionResolution
}

func (p unknownPolicy) err() error {
	return &TargetDatabaseError{Err: errors.Errorf("unknown namespace collision resolution %q", p.resolution)}
}

func (p unknownPolicy) prepare(context.Context, *Catalog, []string) error { return p.err() }

func (p unknownPolicy) admit(context.Context, *Catalog, Intent, Namespace) error { return p.err() }

func (p unknownPolicy) sourceDropDatabase(context.Context, *Catalog, string, bool, bool) error {
	return p.err()
}

func (unknownPolicy) readsTarget() bool { return true }

func (unknownPolicy) overwritesOnRename(*Catalog, Namespace) bool { return false }
