package catalog

import (
	"context"

	"go.mongodb.org/mongo-driver/v2/mongo"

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

// admission is one source namespace a target command acts on, with what it
// does. The command addresses the target database the namespace's database
// resolves to.
type admission struct {
	intent Intent
	ns     Namespace
}

// collisionPolicy is what one collision resolution does to the target before
// the run acts on it. Every resolution implements every case.
//
// A policy takes a source database as the pair it resolves to: it reads,
// drops and records the pair's target database and keys catalog entries by
// its source database. It never decides a mapping collision: its callers do
// before they call it (see [Catalog.PrepareDatabases], [Catalog.admit] and
// [Catalog.ApplySourceDropDatabase]), so the target database of a pair it
// gets is never recorded for another source database.
type collisionPolicy interface {
	// prepare judges the target databases of pairs, which the clone is about
	// to copy into, and records them. Earlier records are already discarded.
	prepare(ctx context.Context, c *Catalog, pairs []databasePair) error
	// admit lets the run act with intent on the target database of p, or
	// returns the *TargetDatabaseError that stops it.
	admit(ctx context.Context, c *Catalog, intent Intent, p databasePair) error
	// sourceDropDatabase applies a source dropDatabase of the source
	// database of p that is not older than the database's current use.
	sourceDropDatabase(ctx context.Context, c *Catalog, p databasePair, selected, afterClone bool) error
	// readsTarget reports whether admitting a first use can read or change
	// the target; replication drains its workers before such a use.
	readsTarget() bool
	// overwritesOnRename reports whether a rename onto source namespace to
	// may replace what the target holds there. It is asked before the rename
	// is admitted.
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

// Admit lets the run act on source namespace ns with intent, or returns the
// error that stops it, a *TargetDatabaseError that is never treated as
// skippable.
func (c *Catalog) Admit(ctx context.Context, intent Intent, ns Namespace) error {
	_, err := c.admit(ctx, admission{intent, ns})

	return err
}

// admit admits every source namespace one target command acts on and returns
// the pair of each, in their order. Their databases are resolved once and
// classified together first: a mapping collision between them, or with the
// record, is returned before the policy lists, drops or records anything for
// any of them.
func (c *Catalog) admit(ctx context.Context, admissions ...admission) ([]databasePair, error) {
	dbs := make([]string, len(admissions))
	for i, a := range admissions {
		dbs[i] = a.ns.Database
	}

	pairs := c.pairs(dbs)

	err := c.mappingCollision(pairs)
	if err != nil {
		return nil, err
	}

	for i, a := range admissions {
		err := c.policy.admit(ctx, c, a.intent, pairs[i])
		if err != nil {
			return nil, err
		}
	}

	return pairs, nil
}

// CheckMappingCollision returns the mapping collision among source databases
// dbs, which one operation uses together, or with the record, as a
// *TargetDatabaseError, or nil. A caller that checks or records the databases
// one at a time asks it first: the check of one database can drop it under
// [CollisionDropDatabases] before the next is found to collide.
func (c *Catalog) CheckMappingCollision(dbs ...string) error {
	return c.mappingCollision(c.pairs(dbs))
}

// mappingCollision returns the mapping collision among pairs or with the
// record, as a *TargetDatabaseError, or nil. It reads the record only: it
// lists, drops, records and saves nothing.
func (c *Catalog) mappingCollision(pairs []databasePair) error {
	c.lock.RLock()
	conflict, collides := c.targetDBs.acquisitionConflict(pairs)
	c.lock.RUnlock()

	if collides {
		return &TargetDatabaseError{Err: conflict}
	}

	return nil
}

// runAdmitted admits every source namespace a target command acts on, once,
// then sends the command with retries.
//
// send receives the target database of each admission, in their order: the
// databases a send addresses are the ones this call admitted. send never
// names a target database itself; a command sent to admin takes the names
// for its payload from these handles.
func (c *Catalog) runAdmitted(
	ctx context.Context,
	admissions []admission,
	send func(ctx context.Context, targets []*mongo.Database) error,
) error {
	pairs, err := c.admit(ctx, admissions...)
	if err != nil {
		return err
	}

	targets := make([]*mongo.Database, len(pairs))
	for i, p := range pairs {
		targets[i] = c.targetHandle(p)
	}

	return c.send(ctx, func(ctx context.Context) error { return send(ctx, targets) })
}

// databaseUnitPolicy judges whole target databases: failDbs fails on an
// occupied one, dropDbs drops it. A recorded database lets the run create,
// drop and overwrite anything in it without another check.
type databaseUnitPolicy struct {
	dropOccupied bool
}

func (p databaseUnitPolicy) prepare(ctx context.Context, c *Catalog, pairs []databasePair) error {
	targets := make([]string, len(pairs))
	for i, pair := range pairs {
		targets[i] = pair.target
	}

	listed, err := c.port.listDatabases(ctx, targets)
	if err != nil {
		return &TargetDatabaseError{Err: err}
	}

	var occupied []databasePair

	for _, pair := range pairs {
		if listed[pair.target] {
			occupied = append(occupied, pair)
		}
	}

	if !p.dropOccupied && len(occupied) != 0 {
		names := make([]string, len(occupied))
		for i, pair := range occupied {
			names[i] = pair.target
		}

		return &TargetDatabaseError{Err: NamespaceCollisionError{Databases: names}}
	}

	for _, pair := range occupied {
		err = c.dropOccupiedDatabase(ctx, pair)
		if err != nil {
			return err
		}

		err = c.recordPairs(pair)
		if err != nil {
			return err
		}
	}

	return c.recordPairs(pairs...)
}

func (p databaseUnitPolicy) admit(ctx context.Context, c *Catalog, _ Intent, pair databasePair) error {
	if c.isPairRecorded(pair) {
		return nil
	}

	listed, err := c.port.listDatabases(ctx, []string{pair.target})
	if err != nil {
		return &TargetDatabaseError{Err: errors.Wrapf(err, "check target database %q", pair.target)}
	}

	if listed[pair.target] {
		if !p.dropOccupied {
			return &TargetDatabaseError{Err: NamespaceCollisionError{Databases: []string{pair.target}}}
		}

		err = c.dropOccupiedDatabase(ctx, pair)
		if err != nil {
			return err
		}
	}

	err = c.recordPairs(pair)
	if err != nil {
		return err
	}

	return c.saveRecord(ctx, pair)
}

func (databaseUnitPolicy) sourceDropDatabase(
	ctx context.Context, c *Catalog, pair databasePair, selected, afterClone bool,
) error {
	lg := log.Ctx(ctx)

	switch {
	case !c.isPairRecorded(pair):
		lg.Debugf("Database %q is not in use on the target; skipped", pair.source)

		return nil
	case afterClone:
		return c.releaseDatabase(ctx, pair)
	case selected:
		err := c.dropDatabaseCollections(ctx, pair)
		if err != nil {
			return err
		}

		lg.Infof("Database %q has been dropped", pair.source)

		return nil
	default:
		lg.Debugf("Database %q dropped inside the clone window and excluded; skipped", pair.source)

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

func (dropCollectionsPolicy) prepare(_ context.Context, c *Catalog, pairs []databasePair) error {
	return c.recordPairs(pairs...)
}

func (dropCollectionsPolicy) admit(_ context.Context, c *Catalog, _ Intent, pair databasePair) error {
	if c.isPairRecorded(pair) {
		return nil
	}

	return c.recordPairs(pair)
}

func (dropCollectionsPolicy) sourceDropDatabase(
	ctx context.Context, c *Catalog, pair databasePair, selected, afterClone bool,
) error {
	recorded := c.isPairRecorded(pair)

	if selected {
		err := c.dropDatabaseCollections(ctx, pair)
		if err != nil {
			return err
		}

		log.Ctx(ctx).Infof("Database %q has been dropped", pair.source)
	}

	if recorded && afterClone {
		c.releaseDatabaseRecord(ctx, pair)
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

func (p unknownPolicy) prepare(context.Context, *Catalog, []databasePair) error { return p.err() }

func (p unknownPolicy) admit(context.Context, *Catalog, Intent, databasePair) error { return p.err() }

func (p unknownPolicy) sourceDropDatabase(context.Context, *Catalog, databasePair, bool, bool) error {
	return p.err()
}

func (unknownPolicy) readsTarget() bool { return true }

func (unknownPolicy) overwritesOnRename(*Catalog, Namespace) bool { return false }
