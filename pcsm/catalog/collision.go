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

// Fails reports whether r fails the run on a namespace collision instead of
// dropping what it meets.
func (r CollisionResolution) Fails() bool {
	return r == CollisionFail
}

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
// copy into and records them. It discards every earlier record first: one can
// only come from an earlier preparation of the same run, restored after a
// failover, and belongs to that preparation's source anchor.
//
// Under [CollisionFail] it fails with a [NamespaceCollisionError] naming every
// occupied database and records nothing. Under [CollisionDropDatabases] it
// drops each occupied database before recording it.
func (c *Catalog) PrepareDatabases(ctx context.Context, dbs []string) error {
	c.lock.Lock()
	clear(c.targetDBs)
	c.lock.Unlock()

	if c.resolution == CollisionDropCollections {
		c.recordDatabases(dbs...)

		return nil
	}

	listed, err := mdb.ListAllDatabaseNames(ctx, c.target)
	if err != nil {
		return &TargetDatabaseError{Err: errors.Wrap(err, "list target databases")}
	}

	var occupied []string

	listedNames := make(map[string]struct{}, len(listed))
	for _, db := range listed {
		listedNames[db] = struct{}{}
	}

	for _, db := range dbs {
		if _, ok := listedNames[db]; ok {
			occupied = append(occupied, db)
		}
	}

	if c.resolution == CollisionFail && len(occupied) != 0 {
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

// UseDatabase is the check before the run's first write into target database
// db during replication. A recorded database needs nothing. Otherwise, under
// [CollisionDropCollections] the database is recorded; under the other
// resolutions it is recorded when the target does not list it, and an
// occupied one fails the run ([CollisionFail]) or is dropped first
// ([CollisionDropDatabases]). The record is committed before it returns, and
// under the other resolutions saved too (see [Catalog.SetRecordSaver]).
func (c *Catalog) UseDatabase(ctx context.Context, db string) error {
	c.lock.RLock()
	_, recorded := c.targetDBs[db]
	c.lock.RUnlock()

	if recorded {
		return nil
	}

	if c.resolution == CollisionDropCollections {
		c.recordDatabases(db)

		return nil
	}

	err := c.resolveOccupied(ctx, db)
	if err != nil {
		return err
	}

	c.recordDatabases(db)

	return c.saveRecord(ctx, db)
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

// saveRecord saves the record of db just made. On error it removes the record
// again, so a retried check checks and saves anew.
func (c *Catalog) saveRecord(ctx context.Context, db string) error {
	c.lock.RLock()
	save := c.recordSaver
	c.lock.RUnlock()

	if save == nil {
		return nil
	}

	err := save(ctx)
	if err != nil {
		c.lock.Lock()
		delete(c.targetDBs, db)
		c.lock.Unlock()

		return &TargetDatabaseError{Err: errors.Wrapf(err, "save record of target database %q", db)}
	}

	return nil
}

// resolveOccupied applies [CollisionFail] or [CollisionDropDatabases] to db
// when the target lists it.
func (c *Catalog) resolveOccupied(ctx context.Context, db string) error {
	exists, err := mdb.DatabaseExists(ctx, c.target, db)
	if err != nil {
		return &TargetDatabaseError{Err: errors.Wrapf(err, "check target database %q", db)}
	}

	if !exists {
		return nil
	}

	if c.resolution == CollisionFail {
		return &TargetDatabaseError{Err: NamespaceCollisionError{Databases: []string{db}}}
	}

	return c.dropOccupiedDatabase(ctx, db)
}

// dropOccupiedDatabase drops occupied target database db under [CollisionDropDatabases].
func (c *Catalog) dropOccupiedDatabase(ctx context.Context, db string) error {
	if isProtectedDatabase(db) {
		return &TargetDatabaseError{Err: NamespaceCollisionError{Databases: []string{db}}}
	}

	err := c.dropTargetDatabase(ctx, db)
	if err != nil {
		return &TargetDatabaseError{Err: errors.Wrapf(err, "drop occupied target database %q", db)}
	}

	log.Ctx(ctx).Infof("Dropped occupied target database %q", db)

	return nil
}

// releaseDatabase ends the run's use of target database db after its source
// database was dropped: it drops the target database, then removes its
// collection entries and its record together. On error both stay.
func (c *Catalog) releaseDatabase(ctx context.Context, db string) error {
	err := c.dropTargetDatabase(ctx, db)
	if err != nil {
		return &TargetDatabaseError{Err: errors.Wrapf(err, "release target database %q", db)}
	}

	c.lock.Lock()
	delete(c.Databases, db)
	delete(c.targetDBs, db)
	c.lock.Unlock()

	log.Ctx(ctx).Infof("Target database %q dropped and released", db)

	return nil
}

// releaseDatabaseRecord removes the record of target database db when the
// catalog holds no collection of it, and reports whether it did. It sends
// nothing to the target.
func (c *Catalog) releaseDatabaseRecord(ctx context.Context, db string) bool {
	c.lock.Lock()
	defer c.lock.Unlock()

	_, recorded := c.targetDBs[db]
	if !recorded || len(c.Databases[db].Collections) != 0 {
		return false
	}

	delete(c.targetDBs, db)
	log.Ctx(ctx).Infof("Target database %q released", db)

	return true
}

// IsDatabaseRecorded reports whether the run uses target database db.
func (c *Catalog) IsDatabaseRecorded(db string) bool {
	c.lock.RLock()
	defer c.lock.RUnlock()

	_, recorded := c.targetDBs[db]

	return recorded
}

// RecordedDatabases returns a snapshot of the target databases the run uses.
func (c *Catalog) RecordedDatabases() map[string]struct{} {
	c.lock.RLock()
	defer c.lock.RUnlock()

	dbs := make(map[string]struct{}, len(c.targetDBs))
	for db := range c.targetDBs {
		dbs[db] = struct{}{}
	}

	return dbs
}

func (c *Catalog) recordDatabases(dbs ...string) {
	c.lock.Lock()
	defer c.lock.Unlock()

	for _, db := range dbs {
		c.targetDBs[db] = db
	}
}

// dropTargetDatabase sends dropDatabase as a command, so the server's error is
// kept: [mongo.Database.Drop] reports NamespaceNotFound as success.
func (c *Catalog) dropTargetDatabase(ctx context.Context, db string) error {
	//nolint:forbidigo,wrapcheck // Gate and release drops must not acquire the database they drop.
	return mdb.RunWithRetry(ctx, func(ctx context.Context) error {
		err := c.target.Database(db).RunCommand(ctx, bson.D{
			{"dropDatabase", 1},
			{writeConcernOption, bson.D{{"w", majorityWriteConcern}}},
		}).Err()

		return errors.Wrapf(err, "drop database %s", db)
	}, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)
}
