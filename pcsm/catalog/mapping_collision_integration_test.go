//go:build integration

package catalog //nolint:testpackage // Integration tests inspect unexported catalog claims.

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/mdb"
)

// mappingTarget is a live target for one mapped case: the catalog's client
// with the full-document command recorder, and a second client the recorder
// does not see, for fixture setup and inspection.
type mappingTarget struct {
	admin   *mongo.Client
	client  *mongo.Client
	monitor *collisionCommands
}

func newMappingTarget(t *testing.T) mappingTarget {
	t.Helper()

	admin := connectToTargetMongoDB(t)
	t.Cleanup(func() { require.NoError(t, admin.Disconnect(context.Background())) })
	client, monitor := collisionClient(t, targetMongoURI)

	return mappingTarget{admin: admin, client: client, monitor: monitor}
}

// database returns a new database name, dropped from the target at the end.
func (m mappingTarget) database(t *testing.T) string {
	t.Helper()

	return collisionDatabase(t, m.admin)
}

// seedSentinel populates collection sentinel of target database db.
func (m mappingTarget) seedSentinel(t *testing.T, db string) {
	t.Helper()

	_, err := m.admin.Database(db).Collection("sentinel").
		InsertOne(t.Context(), bson.D{{"_id", "sentinel"}, {"db", db}})
	require.NoError(t, err)
}

// assertSentinel asserts that the sentinel of target database db is as seeded.
func (m mappingTarget) assertSentinel(t *testing.T, db string) {
	t.Helper()

	colls, err := m.admin.Database(db).ListCollectionNames(t.Context(), bson.D{})
	require.NoError(t, err)
	assert.Equal(t, []string{"sentinel"}, colls)

	cur, err := m.admin.Database(db).Collection("sentinel").Find(t.Context(), bson.D{})
	require.NoError(t, err)
	var docs []bson.D
	require.NoError(t, cur.All(t.Context(), &docs))
	assert.Equal(t, []bson.D{{{"_id", "sentinel"}, {"db", db}}}, docs)
}

// assertNoCollections asserts that target database db holds nothing.
func (m mappingTarget) assertNoCollections(t *testing.T, db string) {
	t.Helper()

	colls, err := m.admin.Database(db).ListCollectionNames(t.Context(), bson.D{})
	require.NoError(t, err)
	assert.Empty(t, colls)
}

func mappingCollisionMessage(owner, claimant, target string) string {
	return fmt.Sprintf(`mapping collision: source databases %q and %q both resolve to target database %q`,
		owner, claimant, target)
}

func assertMappingCollision(t *testing.T, err error, owner, claimant, target string) {
	t.Helper()

	require.ErrorContains(t, err, "mapping collision")
	require.EqualError(t, err, mappingCollisionMessage(owner, claimant, target))
	assert.True(t, IsTargetDatabaseError(err))
	assert.False(t, mdb.IsTransient(err))
}

// The inventory holds a mapped source database and the unmapped one its
// target is named after. No resolution may touch the populated target.
func TestPrepareDatabasesMappingCollision(t *testing.T) {
	t.Parallel()

	for _, resolution := range allResolutions {
		t.Run(string(resolution), func(t *testing.T) {
			t.Parallel()

			target := newMappingTarget(t)
			a, b := target.database(t), target.database(t)
			target.seedSentinel(t, b)
			cat := NewCatalog(nil, target.client, mdb.ServerVersion{}, resolution,
				mappedResolver(t, map[string]string{a: b}))

			err := cat.PrepareDatabases(t.Context(), []string{a, b})

			assertMappingCollision(t, err, a, b, b)
			assert.Empty(t, collisionCommandNames(t, target.monitor.take()))
			assert.Empty(t, cat.RecordedDatabases())
			target.assertSentinel(t, b)
		})
	}
}

// Target b is claimed for source a; the first use for source b must fail
// before any command.
func TestUseDatabaseMappingCollision(t *testing.T) {
	t.Parallel()

	for _, resolution := range allResolutions {
		t.Run(string(resolution), func(t *testing.T) {
			t.Parallel()

			target := newMappingTarget(t)
			a, b := target.database(t), target.database(t)
			target.seedSentinel(t, b)
			cat := NewCatalog(nil, target.client, mdb.ServerVersion{}, resolution,
				mappedResolver(t, map[string]string{a: b}))
			require.NoError(t, cat.Recover(&Checkpoint{TargetDatabases: map[string]string{b: a}}))

			err := cat.UseDatabases(t.Context(), b)

			assertMappingCollision(t, err, a, b, b)
			assert.Empty(t, collisionCommandNames(t, target.monitor.take()))
			assert.Equal(t, map[string]struct{}{a: {}}, cat.RecordedDatabases())
			assert.Equal(t, map[string]string{b: a}, collisionCheckpoint(t, cat).TargetDatabases)
			target.assertSentinel(t, b)
		})
	}
}

// Occupied is judged on the resolved target database: under mapping a=b the
// database named like the source is not the migration's and is never touched.
func TestOccupiedTargetUnderMapping(t *testing.T) {
	t.Parallel()

	for _, prepare := range []bool{true, false} {
		for _, resolution := range allResolutions {
			t.Run(fmt.Sprintf("prepare=%t/%s", prepare, resolution), func(t *testing.T) {
				t.Parallel()

				target := newMappingTarget(t)
				a, b := target.database(t), target.database(t)
				target.seedSentinel(t, a)
				target.seedSentinel(t, b)
				cat := NewCatalog(nil, target.client, mdb.ServerVersion{}, resolution,
					mappedResolver(t, map[string]string{a: b}))

				var err error
				if prepare {
					err = cat.PrepareDatabases(t.Context(), []string{a})
				} else {
					err = cat.UseDatabases(t.Context(), a)
				}

				commands := target.monitor.take()
				names := collisionCommandNames(t, commands)
				// A preparation and a first use both ask for the resolved
				// target database by name, never for the source's name.
				listed := b

				switch resolution {
				case CollisionFailDatabases:
					assert.True(t, IsTargetDatabaseError(err))
					var collision NamespaceCollisionError
					require.ErrorAs(t, err, &collision)
					assert.Equal(t, []string{b}, collision.Databases)
					var mapping MappingCollisionError
					require.NotErrorAs(t, err, &mapping)
					require.Equal(t, []string{"listDatabases"}, names)
					assertCollisionListing(t, commands[0], listed)
					assert.Empty(t, cat.RecordedDatabases())
					target.assertSentinel(t, b)
				case CollisionDropDatabases:
					require.NoError(t, err)
					require.Equal(t, []string{"listDatabases", "dropDatabase"}, names)
					assertCollisionListing(t, commands[0], listed)
					assert.Equal(t, b, commands[1].Lookup("$db").StringValue())
					assert.Equal(t, map[string]string{b: a}, collisionCheckpoint(t, cat).TargetDatabases)
					target.assertNoCollections(t, b)
				case CollisionDropCollections:
					require.NoError(t, err)
					assert.Empty(t, names)
					assert.Equal(t, map[string]string{b: a}, collisionCheckpoint(t, cat).TargetDatabases)
					target.assertSentinel(t, b)
				}

				target.assertSentinel(t, a)
			})
		}
	}
}

// Only one of the two databases is on the target, so the name the check
// compares decides the outcome. Occupied is the resolved target database b:
// with only b on the target the database-unit resolutions meet it as occupied,
// and with only the database named like source a nothing is in the way.
// Target a is never asked for by name, dropped or claimed.
func TestOneOccupiedDatabaseUnderMapping(t *testing.T) {
	t.Parallel()

	const onlyTarget, onlySourceNamed = "target_b", "source_named_a"

	for _, occupied := range []string{onlyTarget, onlySourceNamed} {
		for _, prepare := range []bool{true, false} {
			for _, resolution := range allResolutions {
				t.Run(fmt.Sprintf("occupied=%s/prepare=%t/%s", occupied, prepare, resolution), func(t *testing.T) {
					t.Parallel()

					target := newMappingTarget(t)
					a, b := target.database(t), target.database(t)
					seeded, absent := b, a
					if occupied == onlySourceNamed {
						seeded, absent = a, b
					}
					target.seedSentinel(t, seeded)
					cat := NewCatalog(nil, target.client, mdb.ServerVersion{}, resolution,
						mappedResolver(t, map[string]string{a: b}))

					var err error
					if prepare {
						err = cat.PrepareDatabases(t.Context(), []string{a})
					} else {
						err = cat.UseDatabases(t.Context(), a)
					}

					commands := target.monitor.take()
					names := collisionCommandNames(t, commands)
					// Database-unit resolutions ask for the resolved target
					// database by name, never for the source's name.
					listed := b
					recorded, survives := true, true

					switch {
					case resolution == CollisionDropCollections || resolution == CollisionFailCollections:
						// Neither judges a database occupied. Both claim its
						// target name to prevent mapping collisions; failColls
						// claims collections and views separately
						// (pcsm/README.md, `failColls`).
						require.NoError(t, err)
						assert.Empty(t, names)
					case occupied == onlySourceNamed:
						require.NoError(t, err, "a target database named like the source is not in the way")
						require.Equal(t, []string{"listDatabases"}, names)
					case resolution == CollisionFailDatabases:
						assert.True(t, IsTargetDatabaseError(err))
						var collision NamespaceCollisionError
						require.ErrorAs(t, err, &collision)
						assert.Equal(t, []string{b}, collision.Databases)
						var mapping MappingCollisionError
						require.NotErrorAs(t, err, &mapping)
						require.Equal(t, []string{"listDatabases"}, names)
						recorded = false
					default:
						require.NoError(t, err)
						require.Equal(t, []string{"listDatabases", "dropDatabase"}, names)
						assert.Equal(t, b, commands[1].Lookup("$db").StringValue())
						survives = false
					}

					if len(commands) != 0 {
						assert.Equal(t, "admin", commands[0].Lookup("$db").StringValue())
						assertCollisionListing(t, commands[0], listed)
					}

					if recorded {
						assert.Equal(t, map[string]string{b: a}, collisionCheckpoint(t, cat).TargetDatabases)
						assert.Equal(t, map[string]struct{}{a: {}}, cat.RecordedDatabases())
					} else {
						assert.Nil(t, collisionCheckpoint(t, cat))
						assert.Empty(t, cat.RecordedDatabases())
					}

					if survives {
						target.assertSentinel(t, seeded)
					} else {
						target.assertNoCollections(t, seeded)
					}

					target.assertNoCollections(t, absent)
				})
			}
		}
	}
}

// A send names a database the migration has not used yet, then a distinct one
// whose target database is claimed for another source database. The collision of
// the second is found before the first is acquired: acquiring them one after
// the other would list the first, and fail on it or drop it, before the
// second is seen.
func TestTwoEndpointsMappingCollisionOnSecondAcquiresNothing(t *testing.T) {
	t.Parallel()

	for _, rename := range []bool{true, false} {
		for _, resolution := range allResolutions {
			t.Run(fmt.Sprintf("rename=%t/%s", rename, resolution), func(t *testing.T) {
				t.Parallel()

				target := newMappingTarget(t)
				a, b, fresh := target.database(t), target.database(t), target.database(t)
				target.seedSentinel(t, b)
				target.seedSentinel(t, fresh)
				cat := NewCatalog(nil, target.client, mdb.ServerVersion{}, resolution,
					mappedResolver(t, map[string]string{a: b}))
				require.NoError(t, cat.Recover(&Checkpoint{TargetDatabases: map[string]string{b: a}}))
				saves := 0
				cat.SetRecordSaver(func(context.Context) error {
					saves++

					return nil
				})

				var err error
				if rename {
					err = cat.Rename(t.Context(), fresh, "orders", b, "orders")
				} else {
					err = cat.runAdmitted(t.Context(), databaseWrites(fresh, b),
						func(context.Context, []*mongo.Database) error {
							t.Error("the send must not run")

							return nil
						})
				}

				assertMappingCollision(t, err, a, b, b)
				assert.Empty(t, collisionCommandNames(t, target.monitor.take()))
				assert.Zero(t, saves)
				assert.False(t, cat.IsDatabaseRecorded(fresh), "the first endpoint must not be acquired")
				assert.Equal(t, map[string]struct{}{a: {}}, cat.RecordedDatabases())
				assert.Equal(t, map[string]string{b: a}, collisionCheckpoint(t, cat).TargetDatabases)
				target.assertSentinel(t, fresh)
				target.assertSentinel(t, b)
			})
		}
	}
}

// One send names two source databases that resolve to one occupied target
// database. Acquiring them one after the other would drop it under dropDbs
// before the second one is seen.
func TestRunWithDatabaseMappingCollisionBeforeFirstAcquisition(t *testing.T) {
	t.Parallel()

	for _, mappedFirst := range []bool{true, false} {
		t.Run(fmt.Sprint("mappedFirst=", mappedFirst), func(t *testing.T) {
			t.Parallel()

			target := newMappingTarget(t)
			a, b := target.database(t), target.database(t)
			target.seedSentinel(t, b)
			cat := NewCatalog(nil, target.client, mdb.ServerVersion{}, CollisionDropDatabases,
				mappedResolver(t, map[string]string{a: b}))
			dbs, owner, claimant := []string{a, b}, a, b
			if !mappedFirst {
				dbs, owner, claimant = []string{b, a}, b, a
			}
			sent := false

			err := cat.runAdmitted(t.Context(), databaseWrites(dbs...), func(context.Context, []*mongo.Database) error {
				sent = true

				return nil
			})

			assertMappingCollision(t, err, owner, claimant, b)
			assert.False(t, sent, "the send must not run")
			assert.Empty(t, collisionCommandNames(t, target.monitor.take()))
			assert.Empty(t, cat.RecordedDatabases())
			assert.Nil(t, collisionCheckpoint(t, cat))
			target.assertSentinel(t, b)
		})
	}
}

// Mapping a=b,b=c resolves one hop per source database: both prepare on a
// fresh target without a collision.
func TestPrepareDatabasesMappingChain(t *testing.T) {
	t.Parallel()

	for _, resolution := range allResolutions {
		t.Run(string(resolution), func(t *testing.T) {
			t.Parallel()

			target := newMappingTarget(t)
			a, b, c := target.database(t), target.database(t), target.database(t)
			cat := NewCatalog(nil, target.client, mdb.ServerVersion{}, resolution,
				mappedResolver(t, map[string]string{a: b, b: c}))

			require.NoError(t, cat.PrepareDatabases(t.Context(), []string{a, b}))

			commands := target.monitor.take()
			if resolution == CollisionDropCollections || resolution == CollisionFailCollections {
				assert.Empty(t, collisionCommandNames(t, commands))
			} else {
				require.Equal(t, []string{"listDatabases"}, collisionCommandNames(t, commands))
				// The listing asks for the target databases of the chain.
				assertCollisionListing(t, commands[0], b, c)
			}
			assert.Equal(t, map[string]string{b: a, c: b}, collisionCheckpoint(t, cat).TargetDatabases)
			assert.Equal(t, map[string]struct{}{a: {}, b: {}}, cat.RecordedDatabases())
			for _, db := range []string{a, b, c} {
				target.assertNoCollections(t, db)
			}
		})
	}
}

// A claim from an earlier preparation is discarded, not consulted: with the
// old claim {b: a}, an inventory holding only b is no mapping collision and
// target b is judged as on the base.
func TestPrepareDatabasesDiscardsEarlierMappedRecord(t *testing.T) {
	t.Parallel()

	for _, occupied := range []bool{true, false} {
		for _, resolution := range allResolutions {
			t.Run(fmt.Sprintf("occupied=%t/%s", occupied, resolution), func(t *testing.T) {
				t.Parallel()

				target := newMappingTarget(t)
				a, b := target.database(t), target.database(t)
				if occupied {
					target.seedSentinel(t, b)
				}
				cat := NewCatalog(nil, target.client, mdb.ServerVersion{}, resolution,
					mappedResolver(t, map[string]string{a: b}))
				require.NoError(t, cat.Recover(&Checkpoint{TargetDatabases: map[string]string{b: a}}))

				err := cat.PrepareDatabases(t.Context(), []string{b})

				commands := target.monitor.take()
				names := collisionCommandNames(t, commands)
				var mapping MappingCollisionError
				if err != nil {
					require.NotErrorAs(t, err, &mapping)
				}

				collectionUnit := resolution == CollisionDropCollections || resolution == CollisionFailCollections

				switch {
				case collectionUnit:
					require.NoError(t, err)
					assert.Empty(t, names)
				case !occupied:
					require.NoError(t, err)
					assert.Equal(t, []string{"listDatabases"}, names)
				case resolution == CollisionFailDatabases:
					assert.True(t, IsTargetDatabaseError(err))
					var collision NamespaceCollisionError
					require.ErrorAs(t, err, &collision)
					assert.Equal(t, []string{b}, collision.Databases)
					assert.Equal(t, []string{"listDatabases"}, names)
					assert.Empty(t, cat.RecordedDatabases(), "the earlier claim is discarded")
					target.assertSentinel(t, b)

					return
				default:
					require.NoError(t, err)
					require.Equal(t, []string{"listDatabases", "dropDatabase"}, names)
					assert.Equal(t, b, commands[1].Lookup("$db").StringValue())
					target.assertNoCollections(t, b)
				}

				assert.Equal(t, map[string]string{b: b}, collisionCheckpoint(t, cat).TargetDatabases)
				assert.Equal(t, map[string]struct{}{b: {}}, cat.RecordedDatabases())
				if occupied && collectionUnit {
					target.assertSentinel(t, b)
				}
			})
		}
	}
}

// A failed save removes the claim under its target key, so the retry checks
// and saves again.
func TestUseDatabaseFailedSaveForgetsMappedRecord(t *testing.T) {
	t.Parallel()

	target := newMappingTarget(t)
	a, b := target.database(t), target.database(t)
	target.seedSentinel(t, a)
	cat := NewCatalog(nil, target.client, mdb.ServerVersion{}, CollisionFailDatabases,
		mappedResolver(t, map[string]string{a: b}))
	errWriterGone := errors.New("checkpoint writer gone")
	saveErr := errWriterGone
	saves := 0
	cat.SetRecordSaver(func(context.Context) error {
		saves++
		assert.Equal(t, map[string]string{b: a}, collisionCheckpoint(t, cat).TargetDatabases,
			"the save must hold the claim, keyed by target database")

		return saveErr
	})

	err := cat.UseDatabases(t.Context(), a)

	require.ErrorIs(t, err, errWriterGone)
	assert.True(t, IsTargetDatabaseError(err))
	assert.Nil(t, collisionCheckpoint(t, cat), "no claim may stay for the target key")
	assert.Empty(t, cat.RecordedDatabases())
	assert.False(t, cat.IsDatabaseRecorded(a))

	saveErr = nil
	require.NoError(t, cat.UseDatabases(t.Context(), a))

	assert.Equal(t, 2, saves)
	assert.Equal(t, map[string]string{b: a}, collisionCheckpoint(t, cat).TargetDatabases)
	commands := target.monitor.take()
	require.Equal(t, []string{"listDatabases", "listDatabases"}, collisionCommandNames(t, commands))
	for _, command := range commands {
		assertCollisionListing(t, command, b)
	}
	target.assertSentinel(t, a)
	target.assertNoCollections(t, b)
}
