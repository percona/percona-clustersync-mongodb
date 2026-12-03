package catalog

import (
	"context"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-clustersync-mongodb/config"
	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/log"
	"github.com/percona/percona-clustersync-mongodb/mdb"
)

// CollisionResolution is what a run does when it is about to write into an
// occupied target database: one the target lists and the run has no record of
// using.
type CollisionResolution string

const (
	// CollisionFail fails the run before it writes into the occupied database.
	CollisionFail CollisionResolution = "fail"
	// CollisionDropDatabases drops the occupied database with dropDatabase.
	CollisionDropDatabases CollisionResolution = "dropDbs"
	// CollisionDropCollections checks nothing: each collection is dropped right
	// before the run creates it.
	CollisionDropCollections CollisionResolution = "dropColls"
)

// ParseCollisionResolution parses a collision resolution. Empty means
// [CollisionFail].
func ParseCollisionResolution(s string) (CollisionResolution, error) {
	switch r := CollisionResolution(s); r {
	case "":
		return CollisionFail, nil
	case CollisionFail, CollisionDropDatabases, CollisionDropCollections:
		return r, nil
	default:
		return "", errors.Errorf("invalid namespace collision resolution %q: valid values are %q, %q and %q",
			s, CollisionFail, CollisionDropDatabases, CollisionDropCollections)
	}
}

// NamespaceCollisionError reports occupied target databases the run was about
// to write into.
type NamespaceCollisionError struct {
	Databases []string
}

func (e NamespaceCollisionError) Error() string {
	quoted := make([]string, len(e.Databases))
	for i, db := range e.Databases {
		quoted[i] = `"` + db + `"`
	}

	if len(quoted) == 1 {
		return "namespace collision: target database " + quoted[0] + " already exists"
	}

	return "namespace collision: target databases " + strings.Join(quoted, ", ") + " already exist"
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
// final: it is never retried, whatever its text says. The text names
// databases, and [mdb.IsTransient] matches some transient errors by text.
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
// restored after a failover, and belongs to that preparation's source anchor.
//
// Under [CollisionFail] it fails with a [NamespaceCollisionError] naming every
// occupied target database and records nothing. Under
// [CollisionDropDatabases] it drops each occupied target database before
// recording it.
func (c *Catalog) PrepareDatabases(ctx context.Context, dbs []string) error {
	pairs := c.pairs(dbs)

	conflict, collides := targetOwners(nil).preparationConflict(pairs)
	if collides {
		return &TargetDatabaseError{Err: conflict}
	}

	c.lock.Lock()
	clear(c.targetDBs)
	c.lock.Unlock()

	if c.resolution == CollisionDropCollections {
		return c.recordPairs(pairs...)
	}

	listed, err := mdb.ListAllDatabaseNames(ctx, c.target)
	if err != nil {
		return &TargetDatabaseError{Err: errors.Wrap(err, "list target databases")}
	}

	var occupied []databasePair

	listedNames := make(map[string]struct{}, len(listed))
	for _, db := range listed {
		listedNames[db] = struct{}{}
	}

	for _, p := range pairs {
		if _, ok := listedNames[p.target]; ok {
			occupied = append(occupied, p)
		}
	}

	if c.resolution == CollisionFail && len(occupied) != 0 {
		targets := make([]string, len(occupied))
		for i, p := range occupied {
			targets[i] = p.target
		}

		return &TargetDatabaseError{Err: NamespaceCollisionError{Databases: targets}}
	}

	for _, p := range occupied {
		err = c.dropOccupiedDatabase(ctx, p)
		if err != nil {
			return err
		}

		err = c.recordPairs(p)
		if err != nil {
			return err
		}
	}

	return c.recordPairs(pairs...)
}

// UseDatabase is the check before the run's first write for source database
// db during replication, into the target database db resolves to. A target
// database recorded for db needs nothing. One recorded for another source
// database is a mapping collision and fails with a [MappingCollisionError]
// under every collision resolution, before any target command. Otherwise,
// under [CollisionDropCollections] the target database is recorded; under the
// other resolutions it is recorded when the target does not list it, and an
// occupied one fails the run ([CollisionFail]) or is dropped first
// ([CollisionDropDatabases]). The record is committed before it returns, and
// under the other resolutions saved too (see [Catalog.SetRecordSaver]).
func (c *Catalog) UseDatabase(ctx context.Context, db string) error {
	return c.acquire(ctx, c.pairs([]string{db}))
}

// acquire is the check before one operation's first write into the target
// databases of pairs. It classifies all pairs together first, so a mapping
// collision is returned before any of them is listed, dropped, recorded or
// saved.
func (c *Catalog) acquire(ctx context.Context, pairs []databasePair) error {
	c.lock.RLock()
	conflict, collides := c.targetDBs.acquisitionConflict(pairs)
	c.lock.RUnlock()

	if collides {
		return &TargetDatabaseError{Err: conflict}
	}

	for _, p := range pairs {
		err := c.acquirePair(ctx, p)
		if err != nil {
			return err
		}
	}

	return nil
}

func (c *Catalog) acquirePair(ctx context.Context, p databasePair) error {
	c.lock.RLock()
	class := c.targetDBs.class(p)
	owner := c.targetDBs[p.target]
	c.lock.RUnlock()

	switch class {
	case ownerOther:
		return &TargetDatabaseError{Err: MappingCollisionError{Owner: owner, Claimant: p.source, Target: p.target}}
	case ownerSame:
		return nil
	case ownerNone:
		// The run has no record of the target database: check it below.
	}

	if c.resolution == CollisionDropCollections {
		return c.recordPairs(p)
	}

	err := c.resolveOccupied(ctx, p)
	if err != nil {
		return err
	}

	err = c.recordPairs(p)
	if err != nil {
		return err
	}

	return c.saveRecord(ctx, p)
}

// SetRecordSaver installs save, which saves a checkpoint of the run. Under
// [CollisionFail] and [CollisionDropDatabases], [Catalog.UseDatabase] calls it
// after recording a target database and before returning, so the run's first
// write into the database follows a checkpoint that holds the record. A run
// restored after that write, by a crash, a restart or a failover, then knows
// the database as its own instead of meeting it as occupied.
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

// resolveOccupied applies [CollisionFail] or [CollisionDropDatabases] to
// the target database of p when the target lists it.
func (c *Catalog) resolveOccupied(ctx context.Context, p databasePair) error {
	exists, err := mdb.DatabaseExists(ctx, c.target, p.target)
	if err != nil {
		return &TargetDatabaseError{Err: errors.Wrapf(err, "check target database %q", p.target)}
	}

	if !exists {
		return nil
	}

	if c.resolution == CollisionFail {
		return &TargetDatabaseError{Err: NamespaceCollisionError{Databases: []string{p.target}}}
	}

	return c.dropOccupiedDatabase(ctx, p)
}

// dropOccupiedDatabase drops the occupied target database of p under
// [CollisionDropDatabases].
func (c *Catalog) dropOccupiedDatabase(ctx context.Context, p databasePair) error {
	if isProtectedDatabase(p.target) {
		return &TargetDatabaseError{Err: NamespaceCollisionError{Databases: []string{p.target}}}
	}

	err := c.dropTargetDatabase(ctx, p)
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
	err := c.dropTargetDatabase(ctx, p)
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
// collection of that source database. Otherwise the record and the entry
// stay. It sends nothing to the target.
func (c *Catalog) releaseDatabaseRecord(ctx context.Context, p databasePair) {
	c.lock.Lock()
	defer c.lock.Unlock()

	if c.targetDBs.class(p) != ownerSame || len(c.Databases[p.source].Collections) != 0 {
		return
	}

	delete(c.Databases, p.source)
	delete(c.targetDBs, p.target)
	log.Ctx(ctx).Infof("Target database %q released", p.target)
}

// IsDatabaseRecorded reports whether the run uses, for source database db,
// the target database db resolves to. It is false when that target database
// is recorded for another source database.
func (c *Catalog) IsDatabaseRecorded(db string) bool {
	p := c.pair(db)

	c.lock.RLock()
	defer c.lock.RUnlock()

	return c.targetDBs.class(p) == ownerSame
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
func (c *Catalog) targetDatabase(sourceDB string) string {
	return c.resolver.Target(sourceDB)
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

// dropTargetDatabase sends dropDatabase to the target database of p as a
// command, so the server's error is kept: [mongo.Database.Drop] reports
// NamespaceNotFound as success.
func (c *Catalog) dropTargetDatabase(ctx context.Context, p databasePair) error {
	target := c.targetHandle(p)

	drop := func(ctx context.Context) error {
		err := target.RunCommand(ctx, bson.D{
			{"dropDatabase", 1},
			{writeConcernOption, bson.D{{"w", majorityWriteConcern}}},
		}).Err()

		return errors.Wrapf(err, "drop database %s", p.target)
	}

	//nolint:forbidigo,wrapcheck // Gate and release drops must not acquire the database they drop.
	return mdb.RunWithRetry(ctx, drop, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)
}
