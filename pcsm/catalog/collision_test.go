package catalog //nolint:testpackage // Tests unexported catalog records and checkpoint state.

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/drivertest"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/xoptions"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

func TestParseCollisionResolution(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		input string
		want  CollisionResolution
	}{
		{"", CollisionFailDatabases},
		{"failDbs", CollisionFailDatabases},
		{"failColls", CollisionFailCollections},
		{"dropDbs", CollisionDropDatabases},
		{"dropColls", CollisionDropCollections},
	} {
		t.Run(tt.input, func(t *testing.T) {
			t.Parallel()

			got, err := ParseCollisionResolution(tt.input)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}

	for _, invalid := range []string{"invalid", "fail"} {
		got, err := ParseCollisionResolution(invalid)
		assert.Empty(t, got)
		assert.EqualError(t, err, `invalid namespace collision resolution "`+invalid+
			`": valid values are "failDbs", "failColls", "dropDbs" and "dropColls"`)
	}
}

func TestNamespaceCollisionError(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		err  NamespaceCollisionError
		want string
	}{
		{NamespaceCollisionError{Databases: []string{"shop"}}, `namespace collision: target database "shop" already exists`},
		{
			NamespaceCollisionError{Databases: []string{"a", "b"}},
			`namespace collision: target databases "a", "b" already exist`,
		},
		{
			NamespaceCollisionError{Namespaces: []string{"shop.orders"}},
			`namespace collision: target collection "shop.orders" already exists`,
		},
		{
			NamespaceCollisionError{Namespaces: []string{"a.x", "b.y"}},
			`namespace collision: target collections "a.x", "b.y" already exist`,
		},
	} {
		t.Run(tt.want, func(t *testing.T) {
			t.Parallel()

			assert.EqualError(t, tt.err, tt.want)
		})
	}
}

func TestIsTargetDatabaseError(t *testing.T) {
	t.Parallel()

	cause := mongo.CommandError{Code: 13, Message: "unauthorized"}
	err := errors.Wrap(&TargetDatabaseError{Err: cause}, "outer")
	assert.True(t, IsTargetDatabaseError(err))
	var commandErr mongo.CommandError
	require.ErrorAs(t, err, &commandErr)
	assert.Equal(t, cause.Code, commandErr.Code)
	assert.Equal(t, cause.Message, commandErr.Message)
	assert.False(t, IsTargetDatabaseError(cause))
	assert.False(t, IsTargetDatabaseError(nil))
}

// A collision is told by its type through any wrapping. Its text names
// databases, so the text is no ground to classify it on, not even with a
// database named like a transient error.
func TestIsCollisionError(t *testing.T) {
	t.Parallel()

	mapping := MappingCollisionError{Owner: "orders", Claimant: "KeyNotFound", Target: "KeyNotFound"}
	namespace := NamespaceCollisionError{Databases: []string{"KeyNotFound"}}

	for _, collision := range []error{mapping, namespace} {
		gateErr := &TargetDatabaseError{Err: collision}

		assert.True(t, IsCollisionError(collision))
		assert.True(t, IsCollisionError(gateErr))
		assert.True(t, IsCollisionError(errors.Wrap(gateErr, "apply change")))
		assert.False(t, mdb.IsTransient(gateErr), "the text is no ground for a retry: %v", gateErr)
	}

	for _, other := range []error{
		nil,
		errors.New(`mapping collision: source databases "a" and "b" both resolve to target database "b"`),
		&TargetDatabaseError{Err: mongo.CommandError{Code: 10107, Name: "NotWritablePrimary"}},
		&TargetDatabaseError{Err: errors.Wrap(
			mongo.CommandError{Code: 13, Name: "Unauthorized"}, `check target database "KeyNotFound"`,
		)},
	} {
		assert.False(t, IsCollisionError(other), "%v", other)
	}
}

// databaseWrites is one send that writes into each of source databases dbs:
// every database gets the check before the run's first write into it
// ([Catalog.UseDatabase]).
func databaseWrites(dbs ...string) []admission {
	admissions := make([]admission, len(dbs))
	for i, db := range dbs {
		admissions[i] = admission{IntentWrite, Namespace{Database: db}}
	}

	return admissions
}

func collisionCheckpoint(t *testing.T, cat *Catalog) *Checkpoint {
	t.Helper()
	cat.LockWrite()
	defer cat.UnlockWrite()

	cp := cat.Checkpoint()
	if cp == nil {
		return nil
	}

	data, err := bson.Marshal(cp)
	require.NoError(t, err)
	var restored Checkpoint
	require.NoError(t, bson.Unmarshal(data, &restored))

	return &restored
}

func TestCatalogCheckpointRecordsWithoutCollections(t *testing.T) {
	t.Parallel()

	cat := NewCatalog(nil, nil, mdb.ServerVersion{}, CollisionDropCollections, sel.Resolver{})
	require.Nil(t, collisionCheckpoint(t, cat))
	require.NoError(t, cat.UseDatabase(t.Context(), "shop"))
	cp := collisionCheckpoint(t, cat)
	require.NotNil(t, cp)
	assert.Empty(t, cp.Catalog)
	assert.Equal(t, map[string]string{"shop": "shop"}, cp.TargetDatabases)

	restored := NewCatalog(nil, nil, mdb.ServerVersion{}, CollisionFailDatabases, sel.Resolver{})
	require.NoError(t, restored.Recover(cp))
	assert.Equal(t, map[string]struct{}{"shop": {}}, restored.RecordedDatabases())
	require.NoError(t, restored.UseDatabase(t.Context(), "shop"), "recorded path must need no client")
	assert.Equal(t, cp, collisionCheckpoint(t, restored))
}

func TestCatalogRecordSurvivesLastCollectionRemoval(t *testing.T) {
	t.Parallel()

	cat := NewCatalog(nil, nil, mdb.ServerVersion{}, CollisionDropCollections, sel.Resolver{})
	require.NoError(t, cat.UseDatabase(t.Context(), "shop"))
	cat.lock.Lock()
	cat.addCollectionToCatalog(t.Context(), "shop", "last", false)
	cat.deleteCollectionFromCatalog(t.Context(), "shop", "last")
	cat.lock.Unlock()
	cp := collisionCheckpoint(t, cat)
	assert.Empty(t, cp.Catalog)
	assert.Equal(t, map[string]string{"shop": "shop"}, cp.TargetDatabases)
}

func TestPrepareDatabasesDiscardsEarlierRecords(t *testing.T) {
	t.Parallel()

	cat := NewCatalog(nil, nil, mdb.ServerVersion{}, CollisionDropCollections, sel.Resolver{})
	require.NoError(t, cat.UseDatabase(t.Context(), "earlier"))
	require.NoError(t, cat.PrepareDatabases(t.Context(), []string{"current"}))
	assert.Equal(t, map[string]struct{}{"current": {}}, cat.RecordedDatabases())
}

func TestShardCollectionBookkeepingWithoutCatalogEntry(t *testing.T) {
	t.Parallel()

	// A standalone cannot shard. Supply only the command success at the wire
	// boundary so the real catalog's post-command bookkeeping executes.
	deployment := drivertest.NewMockDeployment(bson.D{{"ok", 1}})
	opts := options.Client()
	require.NoError(t, xoptions.SetInternalClientOptions(opts, "deployment", deployment))
	client, err := mongo.Connect(opts)
	require.NoError(t, err)
	defer func() { require.NoError(t, client.Disconnect(t.Context())) }()
	cat := NewCatalog(nil, client, mdb.ServerVersion{}, CollisionDropCollections, sel.Resolver{})
	key := bson.D{{"tenant", int32(1)}, {"_id", int32(1)}}
	require.NoError(t, cat.ShardCollection(t.Context(), "shop", "orders", key, false))
	cp := collisionCheckpoint(t, cat)
	entry := cp.Catalog["shop"].Collections["orders"]
	assert.True(t, entry.Sharded)
	assert.Equal(t, key, entry.ShardKey)
	assert.Equal(t, map[string]string{"shop": "shop"}, cp.TargetDatabases)
}

// The record is keyed by target database and holds the source database; the
// catalog's interface speaks in source databases.
func TestRecordedDatabasesAreSourceDatabases(t *testing.T) {
	t.Parallel()

	cat := NewCatalog(nil, nil, mdb.ServerVersion{}, CollisionFailDatabases,
		mappedResolver(t, map[string]string{"a": "b"}))
	require.NoError(t, cat.Recover(&Checkpoint{TargetDatabases: map[string]string{"b": "a"}}))

	assert.Equal(t, map[string]struct{}{"a": {}}, cat.RecordedDatabases())
	assert.True(t, cat.IsDatabaseRecorded("a"))
	assert.False(t, cat.IsDatabaseRecorded("b"))
	assert.Equal(t, map[string]string{"b": "a"}, collisionCheckpoint(t, cat).TargetDatabases)
}

func TestUseDatabaseRecordsTargetForSource(t *testing.T) {
	t.Parallel()

	// A chain resolves one hop: a uses b, b uses c.
	cat := NewCatalog(nil, nil, mdb.ServerVersion{}, CollisionDropCollections,
		mappedResolver(t, map[string]string{"a": "b", "b": "c"}))
	require.NoError(t, cat.UseDatabase(t.Context(), "a"))
	require.NoError(t, cat.UseDatabase(t.Context(), "b"))
	require.NoError(t, cat.UseDatabase(t.Context(), "unmapped"))

	assert.Equal(t, map[string]string{"b": "a", "c": "b", "unmapped": "unmapped"},
		collisionCheckpoint(t, cat).TargetDatabases)
	assert.Equal(t, map[string]struct{}{"a": {}, "b": {}, "unmapped": {}}, cat.RecordedDatabases())
}

// The catalog's pairs are the resolver's, one per position: a same-database
// rename gets the same pair twice, never one pair.
func TestCatalogPairsKeepPositions(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name     string
		resolver sel.Resolver
		want     []databasePair
	}{
		{"identity", sel.Resolver{}, []databasePair{{"a", "a"}, {"a", "a"}, {"b", "b"}}},
		{
			"mapped",
			mappedResolver(t, map[string]string{"a": "b"}),
			[]databasePair{{"a", "b"}, {"a", "b"}, {"b", "b"}},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cat := NewCatalog(nil, nil, mdb.ServerVersion{}, CollisionDropCollections, tt.resolver)

			assert.Equal(t, tt.want, cat.pairs([]string{"a", "a", "b"}))
		})
	}
}

// A recovered record for the source database is the run's own: the check
// before its next write lists nothing, drops nothing and saves nothing.
func TestUseDatabaseRecoveredRecordNeedsNothing(t *testing.T) {
	t.Parallel()

	for _, resolution := range allResolutions {
		t.Run(string(resolution), func(t *testing.T) {
			t.Parallel()

			cat, sent := newMockTargetCatalog(t, resolution, mappedResolver(t, map[string]string{"a": "b"}))
			saves := 0
			cat.SetRecordSaver(func(context.Context) error {
				saves++

				return nil
			})
			require.NoError(t, cat.Recover(&Checkpoint{TargetDatabases: map[string]string{"b": "a"}}))

			require.NoError(t, cat.UseDatabase(t.Context(), "a"))

			assert.Empty(t, sent.all())
			assert.Zero(t, saves)
			assert.Equal(t, map[string]string{"b": "a"}, collisionCheckpoint(t, cat).TargetDatabases)
		})
	}
}

// A second source database resolving to a target database the run uses for
// another one is a mapping collision under every resolution, dropColls
// included, before any target command, record or save.
func TestMappingCollisionOnAcquisition(t *testing.T) {
	t.Parallel()

	const message = `mapping collision: source databases "a" and "b" both resolve to target database "b"`

	keys, err := bson.Marshal(bson.D{{"value", 1}})
	require.NoError(t, err)

	for _, tt := range []struct {
		name string
		// recorded tells whether target b is recorded for a beforehand.
		recorded bool
		acquire  func(t *testing.T, cat *Catalog) error
	}{
		{"UseDatabase against the record", true, func(t *testing.T, cat *Catalog) error {
			t.Helper()

			return cat.UseDatabase(t.Context(), "b")
		}},
		{"gated send against the record", true, func(t *testing.T, cat *Catalog) error {
			t.Helper()

			return cat.DropCollection(t.Context(), "b", "orders")
		}},
		{"CreateIndexes against the record", true, func(t *testing.T, cat *Catalog) error {
			t.Helper()

			return cat.CreateIndexes(t.Context(), "b", "orders",
				[]*mdb.IndexSpecification{{Name: "value_1", KeysDocument: keys, Version: 2}})
		}},
		{"rename onto the record", true, func(t *testing.T, cat *Catalog) error {
			t.Helper()

			return cat.Rename(t.Context(), "a", "orders", "b", "orders")
		}},
		// The first endpoint is a database the run has not used yet: it is
		// not acquired before the collision of the second one is found.
		{"rename from a fresh database onto the record", true, func(t *testing.T, cat *Catalog) error {
			t.Helper()

			return cat.Rename(t.Context(), "fresh", "orders", "b", "orders")
		}},
		{"fresh first source of one send against the record", true, func(t *testing.T, cat *Catalog) error {
			t.Helper()

			return cat.runAdmitted(t.Context(), databaseWrites("fresh", "b"),
				func(context.Context, []*mongo.Database) error {
					t.Error("the send must not run")

					return nil
				})
		}},
		{"two unrecorded sources of one send", false, func(t *testing.T, cat *Catalog) error {
			t.Helper()

			return cat.runAdmitted(t.Context(), databaseWrites("a", "b"), func(context.Context, []*mongo.Database) error {
				t.Error("the send must not run")

				return nil
			})
		}},
		{"rename between two unrecorded sources", false, func(t *testing.T, cat *Catalog) error {
			t.Helper()

			return cat.Rename(t.Context(), "a", "orders", "b", "orders")
		}},
	} {
		for _, resolution := range allResolutions {
			t.Run(tt.name+"/"+string(resolution), func(t *testing.T) {
				t.Parallel()

				// No response is queued: any command fails the acquisition
				// with another error.
				cat, sent := newMockTargetCatalog(t, resolution, mappedResolver(t, map[string]string{"a": "b"}))
				saves := 0
				cat.SetRecordSaver(func(context.Context) error {
					saves++

					return nil
				})
				if tt.recorded {
					require.NoError(t, cat.Recover(&Checkpoint{
						TargetDatabases: map[string]string{"b": "a"},
						Catalog: map[string]databaseCatalog{"a": {
							Collections: map[string]collectionCatalog{"orders": {}},
						}},
					}))
				}
				before := collisionCheckpoint(t, cat)

				err := tt.acquire(t, cat)

				require.EqualError(t, err, message)
				assert.True(t, IsTargetDatabaseError(err))
				var collision MappingCollisionError
				require.ErrorAs(t, err, &collision)
				assert.Equal(t, MappingCollisionError{Owner: "a", Claimant: "b", Target: "b"}, collision)
				assert.False(t, mdb.IsTransient(err), "a mapping collision is final")
				assert.Empty(t, sent.all())
				assert.Zero(t, saves)
				assert.Equal(t, before, collisionCheckpoint(t, cat))
				assert.False(t, cat.IsDatabaseRecorded("b"))
				assert.False(t, cat.IsDatabaseRecorded("fresh"), "no other database of the send may be acquired")
				assert.Empty(t, cat.Databases["b"].Collections, "no index may be recorded as failed")
			})
		}
	}
}

// The record of a target database is never taken from another source
// database, also when the conflict appears between the check and the commit.
func TestRecordPairsRefusesAnotherSourcesTarget(t *testing.T) {
	t.Parallel()

	cat := NewCatalog(nil, nil, mdb.ServerVersion{}, CollisionDropCollections, sel.Resolver{})
	require.NoError(t, cat.recordPairs(databasePair{source: "a", target: "b"}))
	require.NoError(t, cat.recordPairs(databasePair{source: "a", target: "b"}), "recording again is a no-op")

	err := cat.recordPairs(databasePair{source: "x", target: "y"}, databasePair{source: "b", target: "b"})

	require.EqualError(t, err, `mapping collision: source databases "a" and "b" both resolve to target database "b"`)
	assert.True(t, IsTargetDatabaseError(err))
	assert.Equal(t, map[string]string{"b": "a"}, collisionCheckpoint(t, cat).TargetDatabases,
		"a refused commit records none of its pairs")
}

// A mapping collision among the databases of a preparation is found before
// the earlier records are discarded or anything is sent.
func TestPrepareDatabasesMappingCollisionKeepsEverything(t *testing.T) {
	t.Parallel()

	for _, resolution := range allResolutions {
		t.Run(string(resolution), func(t *testing.T) {
			t.Parallel()

			cat, sent := newMockTargetCatalog(t, resolution, mappedResolver(t, map[string]string{"a": "b"}))
			require.NoError(t, cat.Recover(&Checkpoint{TargetDatabases: map[string]string{"earlier": "earlier"}}))

			err := cat.PrepareDatabases(t.Context(), []string{"a", "b"})

			require.EqualError(t, err,
				`mapping collision: source databases "a" and "b" both resolve to target database "b"`)
			assert.True(t, IsTargetDatabaseError(err))
			assert.Empty(t, sent.all())
			assert.Equal(t, map[string]string{"earlier": "earlier"}, collisionCheckpoint(t, cat).TargetDatabases)
		})
	}
}
