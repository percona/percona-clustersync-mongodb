package catalog

import (
	"context"
	"strings"

	"github.com/percona/percona-clustersync-mongodb/config"
	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/log"
)

// CollisionResolution is what a run does when it is about to write into an
// occupied target database: one the target lists and the run has no record of
// using.
type CollisionResolution string

const (
	// CollisionFailDatabases fails the run before it writes into an occupied
	// target database.
	CollisionFailDatabases CollisionResolution = "failDbs"
	// CollisionFailCollections fails the run before it writes into, overwrites
	// or drops a target collection or view it did not create. Other
	// collections in the same database never collide.
	CollisionFailCollections CollisionResolution = "failColls"
	// CollisionDropDatabases drops the occupied database with dropDatabase.
	CollisionDropDatabases CollisionResolution = "dropDbs"
	// CollisionDropCollections checks nothing: each collection is dropped right
	// before the run creates it.
	CollisionDropCollections CollisionResolution = "dropColls"
)

// Fails reports whether r fails the run on a namespace collision instead of
// dropping what it meets.
func (r CollisionResolution) Fails() bool {
	return r == CollisionFailDatabases || r == CollisionFailCollections
}

// OwnsCollections reports whether r judges target collections one by one: the
// run records each collection and view it creates, claims a collection before
// its first write and never drops a name before creating it.
func (r CollisionResolution) OwnsCollections() bool {
	return r == CollisionFailCollections
}

// ChecksFirstUse reports whether the first use of a target database can read
// or change the target under r; replication drains its workers before it.
func (r CollisionResolution) ChecksFirstUse() bool {
	return policyFor(r).readsTarget()
}

// ParseCollisionResolution parses a collision resolution. Empty means
// [CollisionFailDatabases].
func ParseCollisionResolution(s string) (CollisionResolution, error) {
	switch r := CollisionResolution(s); r {
	case "":
		return CollisionFailDatabases, nil
	case CollisionFailDatabases, CollisionFailCollections, CollisionDropDatabases, CollisionDropCollections:
		return r, nil
	default:
		return "", errors.Errorf("invalid namespace collision resolution %q: valid values are %q, %q, %q and %q",
			s, CollisionFailDatabases, CollisionFailCollections, CollisionDropDatabases, CollisionDropCollections)
	}
}

// NamespaceCollisionError reports occupied target databases, or occupied
// target collections, the run was about to write into.
type NamespaceCollisionError struct {
	Databases []string
	// Namespaces are occupied target collections, as db.coll.
	Namespaces []string
}

func (e NamespaceCollisionError) Error() string {
	kind, names := "database", e.Databases
	if len(e.Namespaces) != 0 {
		kind, names = "collection", e.Namespaces
	}

	quoted := make([]string, len(names))
	for i, name := range names {
		quoted[i] = `"` + name + `"`
	}

	if len(quoted) == 1 {
		return "namespace collision: target " + kind + " " + quoted[0] + " already exists"
	}

	return "namespace collision: target " + kind + "s " + strings.Join(quoted, ", ") + " already exist"
}

// TargetDatabaseError is returned when the run may not go on writing into a
// target database: the database is occupied, or listing the target databases,
// dropping an occupied database or dropping a released one failed. The run
// fails on it unless its cause is transient, which replication retries; it is
// never treated as a skippable DDL error, so the event stays at or after the
// resume position.
type TargetDatabaseError struct {
	Err error
}

func (e *TargetDatabaseError) Error() string { return e.Err.Error() }
func (e *TargetDatabaseError) Unwrap() error { return e.Err }

// IsTargetDatabaseError reports whether err is or wraps a [TargetDatabaseError].
func IsTargetDatabaseError(err error) bool {
	var dbErr *TargetDatabaseError

	return errors.As(err, &dbErr)
}

// IsCollisionError reports whether err is or wraps a [MappingCollisionError]
// or a [NamespaceCollisionError]. A collision is decided by its type and is
// final: it is never retried, whatever the databases its text names.
func IsCollisionError(err error) bool {
	var mapping MappingCollisionError
	if errors.As(err, &mapping) {
		return true
	}

	var namespace NamespaceCollisionError

	return errors.As(err, &namespace)
}

func isProtectedDatabase(db string) bool {
	switch db {
	case "admin", "config", "local", config.PCSMDatabase:
		return true
	}

	return false
}

// CollisionResolution returns the run's collision resolution.
func (c *Catalog) CollisionResolution() CollisionResolution {
	return c.resolution
}

// PrepareDatabases checks the target databases the initial clone is about to
// copy into and records them. dbs are the distinct source databases of the
// clone's inventory; each is resolved once.
//
// Two of them resolving to one target database is a mapping collision: it
// fails with a [MappingCollisionError] under every collision resolution,
// before anything else happens. Otherwise every earlier record is discarded
// first: one can only come from an earlier preparation of the same run,
// restored after a PCSM failover, and belongs to that preparation's source anchor.
//
// Under [CollisionFailDatabases] it fails with a [NamespaceCollisionError]
// naming every occupied target database and records nothing. Under
// [CollisionDropDatabases] it drops each occupied target database before
// recording it.
func (c *Catalog) PrepareDatabases(ctx context.Context, dbs []string) error {
	pairs := c.pairs(dbs)

	conflict, collides := targetClaims(nil).preparationConflict(pairs)
	if collides {
		return &TargetDatabaseError{Err: conflict}
	}

	c.lock.Lock()
	clear(c.targetDBs)
	c.lock.Unlock()

	return c.policy.prepare(ctx, c, pairs)
}

// UseDatabases is the check before replication's first use of source
// databases dbs: every database one operation uses, passed together. Each is
// resolved once to the target database it is replicated into.
//
// The databases are classified together first. Two of them that resolve to
// one target database, or one whose target database is recorded for another
// source database, are a mapping collision: it fails with a
// [MappingCollisionError] under every collision resolution, before anything
// is listed, dropped, recorded or saved for any of them.
//
// Then each database is admitted, in the order of dbs. One whose target
// database is already recorded for it needs nothing: no listing, drop, record
// or save. For any other:
//
//   - [CollisionFailDatabases] lists the target database. An occupied one
//     fails with a [NamespaceCollisionError], with nothing recorded. An
//     absent one is recorded, and the record saved before the next database
//     (see [Catalog.SetRecordSaver]).
//   - [CollisionDropDatabases] does the same, but drops an occupied target
//     database before recording it and saving the record. An occupied
//     database PCSM never drops (admin, config, local, its own) fails as
//     under [CollisionFailDatabases].
//   - [CollisionFailCollections] only checks and updates the database record
//     in memory: nothing is listed, dropped or saved. Collections are claimed
//     separately, by the create that makes each one
//     ([Catalog.ClaimCollection] and the create commands).
//   - [CollisionDropCollections] only records the database, in memory:
//     nothing is listed, dropped or saved.
//
// The classification is joint, the acquisition is not transactional: the
// first failure ends the call, and a database admitted before it stays
// recorded, and saved where the resolution saves. A failed save removes the
// record it was for. Every error is a *TargetDatabaseError.
func (c *Catalog) UseDatabases(ctx context.Context, dbs ...string) error {
	_, err := c.admitDatabases(ctx, dbs)

	return err
}

// SetRecordSaver installs save, which saves a checkpoint of the run. Under
// [CollisionFailDatabases] and [CollisionDropDatabases], [Catalog.UseDatabases]
// calls it after recording a target database, before it checks the next one
// or returns, so the
// run's first write into the database follows a checkpoint that holds the
// record. A run restored after that write, by a crash, a restart or a
// PCSM failover, then knows the database as its own instead of meeting it as
// occupied.
func (c *Catalog) SetRecordSaver(save func(ctx context.Context) error) {
	c.lock.Lock()
	defer c.lock.Unlock()

	c.recordSaver = save
}

// saveRecord saves the record of p just made. On error it removes the record
// again, so a retried check checks and saves anew.
func (c *Catalog) saveRecord(ctx context.Context, p databasePair) error {
	c.lock.RLock()
	save := c.recordSaver
	c.lock.RUnlock()

	if save == nil {
		return nil
	}

	err := save(ctx)
	if err != nil {
		c.lock.Lock()
		delete(c.targetDBs, p.target)
		c.lock.Unlock()

		return &TargetDatabaseError{Err: errors.Wrapf(err, "save record of target database %q", p.target)}
	}

	return nil
}

// dropOccupiedDatabase drops the occupied target database of p under
// [CollisionDropDatabases].
func (c *Catalog) dropOccupiedDatabase(ctx context.Context, p databasePair) error {
	if isProtectedDatabase(p.target) {
		return &TargetDatabaseError{Err: NamespaceCollisionError{Databases: []string{p.target}}}
	}

	err := c.port.dropDatabase(ctx, p.target)
	if err != nil {
		return &TargetDatabaseError{Err: errors.Wrapf(err, "drop occupied target database %q", p.target)}
	}

	log.Ctx(ctx).Infof("Dropped occupied target database %q", p.target)

	return nil
}

// releaseDatabase ends the run's use of the target database of p after its
// source database was dropped: it drops the target database, then removes the
// source database's collection entries and the record together. On error both
// stay. Its caller has decided that the target database is recorded for the
// source database of p.
func (c *Catalog) releaseDatabase(ctx context.Context, p databasePair) error {
	err := c.port.dropDatabase(ctx, p.target)
	if err != nil {
		return &TargetDatabaseError{Err: errors.Wrapf(err, "release target database %q", p.target)}
	}

	c.lock.Lock()
	delete(c.Databases, p.source)
	delete(c.targetDBs, p.target)
	c.lock.Unlock()

	log.Ctx(ctx).Infof("Target database %q dropped and released", p.target)

	return nil
}

// releaseDatabaseRecord removes the record of the target database of p when
// it is recorded for the source database of p and the catalog holds no
// collection of that source database, and reports whether it did. Otherwise
// the record and the entry stay. It sends nothing to the target.
func (c *Catalog) releaseDatabaseRecord(ctx context.Context, p databasePair) bool {
	c.lock.Lock()
	defer c.lock.Unlock()

	if c.targetDBs.class(p) != claimSame || len(c.Databases[p.source].Collections) != 0 {
		return false
	}

	delete(c.Databases, p.source)
	delete(c.targetDBs, p.target)
	log.Ctx(ctx).Infof("Target database %q released", p.target)

	return true
}

// IsDatabaseRecorded reports whether the run uses, for source database db,
// the target database db resolves to. It is false when that target database
// is recorded for another source database.
func (c *Catalog) IsDatabaseRecorded(db string) bool {
	return c.isPairRecorded(c.pair(db))
}

// isPairRecorded reports whether the target database of p is recorded for
// its source database.
func (c *Catalog) isPairRecorded(p databasePair) bool {
	c.lock.RLock()
	defer c.lock.RUnlock()

	return c.targetDBs.class(p) == claimSame
}

// RecordedDatabases returns a snapshot of the source databases the run uses
// a target database for.
func (c *Catalog) RecordedDatabases() map[string]struct{} {
	c.lock.RLock()
	defer c.lock.RUnlock()

	dbs := make(map[string]struct{}, len(c.targetDBs))
	for _, source := range c.targetDBs {
		dbs[source] = struct{}{}
	}

	return dbs
}

// targetDatabase returns the target database that source database sourceDB
// is replicated into. It is the catalog's only resolution of a database name,
// and its argument is always a source database: a name it returned is never
// passed to it again.
//
// The compiler checks none of that for a database: its name is a string on
// both sides, resolved or not. For a namespace it does: [Catalog.targetNS]
// returns a [targetNamespace] and takes none.
func (c *Catalog) targetDatabase(sourceDB string) string {
	return c.resolver.Target(sourceDB)
}

// targetNamespace names a collection or view on the target. Production code
// obtains it through Catalog.targetNS or databasePair.targetNS. It keeps a
// source Namespace out of arguments that require a target name; it does not
// establish admission or claims.
type targetNamespace struct {
	db   string
	coll string
}

// String renders ns as [Namespace.String] renders the same names.
func (ns targetNamespace) String() string {
	if ns.coll == "" {
		return ns.db
	}

	return ns.db + "." + ns.coll
}

// pair resolves source database sourceDB once.
func (c *Catalog) pair(sourceDB string) databasePair {
	return databasePair{source: sourceDB, target: c.targetDatabase(sourceDB)}
}

// pairs returns one pair per position of sourceDBs, in their order, each
// source database resolved once (see [pairsOf]).
func (c *Catalog) pairs(sourceDBs []string) []databasePair {
	return pairsOf(sourceDBs, c.pair)
}

// targetNS returns the target namespace of source namespace ns: its
// collection in the target database its database resolves to. Target
// commands, listings and the records of target collections take it; catalog
// entries stay keyed by the source namespace.
func (c *Catalog) targetNS(ns Namespace) targetNamespace {
	return c.pair(ns.Database).targetNS(ns.Collection)
}

// targetNS returns the target namespace of collection coll of the source
// database of p, for a caller that resolved the database already.
func (p databasePair) targetNS(coll string) targetNamespace {
	return targetNamespace{db: p.target, coll: coll}
}

// recordPairs records the target database of each pair for its source
// database. A target database is never taken from another source database:
// when one is recorded for another source database by now, it records
// nothing and returns the mapping collision.
func (c *Catalog) recordPairs(pairs ...databasePair) error {
	c.lock.Lock()
	defer c.lock.Unlock()

	conflict, collides := c.targetDBs.acquisitionConflict(pairs)
	if collides {
		return &TargetDatabaseError{Err: conflict}
	}

	for _, p := range pairs {
		c.targetDBs[p.target] = p.source
	}

	return nil
}
