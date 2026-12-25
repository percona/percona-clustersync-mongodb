package catalog //nolint:testpackage // Exercises catalog decisions through the driver's wire mock.

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/drivertest"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/xoptions"

	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

// sentCommand is one command sent to the target and the database it
// addressed.
type sentCommand struct {
	Name     string
	Database string
}

// sentCommands records every command a client sends.
type sentCommands struct {
	lock sync.Mutex
	sent []sentCommand
}

func (s *sentCommands) started(_ context.Context, e *event.CommandStartedEvent) {
	s.lock.Lock()
	defer s.lock.Unlock()

	s.sent = append(s.sent, sentCommand{Name: e.CommandName, Database: e.DatabaseName})
}

// all returns the commands sent so far, nil when there is none.
func (s *sentCommands) all() []sentCommand {
	s.lock.Lock()
	defer s.lock.Unlock()

	return slices.Clone(s.sent)
}

// names returns the names of the commands sent so far, nil when there is
// none.
func (s *sentCommands) names() []string {
	sent := s.all()
	if len(sent) == 0 {
		return nil
	}

	names := make([]string, len(sent))
	for i, command := range sent {
		names[i] = command.Name
	}

	return names
}

// newMockTargetCatalog returns a catalog whose target is the driver's mock
// deployment, answering with responses in order, and the record of every
// command the catalog sends to it. A command beyond the responses fails.
func newMockTargetCatalog(
	t *testing.T,
	resolution CollisionResolution,
	resolver sel.Resolver,
	responses ...bson.D,
) (*Catalog, *sentCommands) {
	t.Helper()

	sent := &sentCommands{}
	deployment := drivertest.NewMockDeployment(responses...)
	opts := options.Client().SetMonitor(&event.CommandMonitor{Started: sent.started})
	require.NoError(t, xoptions.SetInternalClientOptions(opts, "deployment", deployment))
	client, err := mongo.Connect(opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })

	return NewCatalog(nil, client, mdb.ServerVersion{}, resolution, resolver), sent
}

// mockListCollections is the target's answer to listCollections on db.
func mockListCollections(db string, colls ...string) bson.D {
	batch := make(bson.A, len(colls))
	for i, coll := range colls {
		batch[i] = bson.D{{"name", coll}}
	}

	return bson.D{
		{"ok", 1},
		{"cursor", bson.D{
			{"id", int64(0)},
			{"ns", db + ".$cmd.listCollections"},
			{"firstBatch", batch},
		}},
	}
}

// mappedResolver returns a resolver with the given namespace mapping and no
// namespace filter.
func mappedResolver(t *testing.T, mapping map[string]string) sel.Resolver {
	t.Helper()

	resolver, err := sel.NewResolver(nil, nil, mapping)
	require.NoError(t, err)

	return resolver
}

var allResolutions = []CollisionResolution{ //nolint:gochecknoglobals // Shared by table tests.
	CollisionFailDatabases, CollisionDropDatabases, CollisionFailCollections, CollisionDropCollections,
}

// sourceDropRow is a row of [TestApplySourceDropDatabase]: the command and the
// claim that follow a drop of a selected and of an unselected database.
type sourceDropRow struct {
	resolution                       CollisionResolution
	recorded, afterClone             bool
	selectedCommand, hiddenCommand   string
	selectedRecorded, hiddenRecorded bool
}

func TestApplySourceDropDatabase(t *testing.T) {
	t.Parallel()

	for _, tt := range []sourceDropRow{
		{CollisionFailDatabases, false, false, "", "", false, false},
		{CollisionFailDatabases, false, true, "", "", false, false},
		{CollisionFailDatabases, true, false, "drop", "", true, true},
		{CollisionFailDatabases, true, true, "dropDatabase", "dropDatabase", false, false},
		{CollisionDropDatabases, false, false, "", "", false, false},
		{CollisionDropDatabases, false, true, "", "", false, false},
		{CollisionDropDatabases, true, false, "drop", "", true, true},
		{CollisionDropDatabases, true, true, "dropDatabase", "dropDatabase", false, false},
		{CollisionDropCollections, false, false, "drop", "", false, false},
		{CollisionDropCollections, false, true, "drop", "", false, false},
		{CollisionDropCollections, true, false, "drop", "", true, true},
		{CollisionDropCollections, true, true, "drop", "", false, true},
	} {
		for _, selected := range []bool{false, true} {
			for _, stale := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/claimed=%t/afterClone=%t/selected=%t/stale=%t",
					tt.resolution, tt.recorded, tt.afterClone, selected, stale), func(t *testing.T) {
					t.Parallel()

					testSourceDrop(t, tt, selected, stale)
				})
			}
		}
	}
}

func testSourceDrop(t *testing.T, tt sourceDropRow, selected, stale bool) {
	t.Helper()

	command, recorded := tt.hiddenCommand, tt.hiddenRecorded
	if selected {
		command, recorded = tt.selectedCommand, tt.selectedRecorded
	}

	// The target answers what a drop that is not stale sends.
	var (
		responses []bson.D
		sends     []string
	)

	switch command {
	case "drop":
		responses = []bson.D{mockListCollections("shop", "orders"), {{"ok", 1}}}
		sends = []string{"listCollections", "drop"}
	case "dropDatabase":
		responses = []bson.D{{{"ok", 1}}}
		sends = []string{"dropDatabase"}
	}

	if stale {
		sends, recorded = nil, tt.recorded
	}

	cat, sent := newMockTargetCatalog(t, tt.resolution, sel.Resolver{}, responses...)
	cat.addCollectionToCatalog(t.Context(), "shop", "orders", false)
	if tt.recorded {
		require.NoError(t, cat.claimPairs(cat.pair("shop")))
	}

	require.NoError(t, cat.ApplySourceDropDatabase(t.Context(), "shop", selected, tt.afterClone, stale))

	assert.Equal(t, sends, sent.names())
	for _, command := range sent.all() {
		assert.Equal(t, "shop", command.Database)
	}
	assert.Equal(t, recorded, cat.IsDatabaseClaimed("shop"))
	assert.Equal(t, sends == nil, cat.CollectionExists("shop", "orders"))
}

func TestApplySourceDropDatabaseReleasesEmptyHiddenRecord(t *testing.T) {
	t.Parallel()

	cat := NewCatalog(nil, nil, mdb.ServerVersion{}, CollisionDropCollections, sel.Resolver{})
	require.NoError(t, cat.UseDatabases(t.Context(), "shop"))

	require.NoError(t, cat.ApplySourceDropDatabase(t.Context(), "shop", false, true, false))

	assert.False(t, cat.IsDatabaseClaimed("shop"))
}

// A source dropDatabase whose resolved target database the migration claims for
// another source database must not touch that database. Under mapping a=b
// with target b claimed for a, a drop of source b resolves to target b too.
func TestApplySourceDropDatabaseOfOtherSourceSendsNothing(t *testing.T) {
	t.Parallel()

	cloneFinish := bson.Timestamp{T: 20}

	for _, resolution := range allResolutions {
		for _, selected := range []bool{false, true} {
			for _, at := range []struct {
				name string
				ts   bson.Timestamp
			}{
				{"before", bson.Timestamp{T: 19}},
				{"at", cloneFinish},
				{"after", bson.Timestamp{T: 21}},
			} {
				for _, stale := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s/selected=%t/%s_clone_finish/stale=%t", resolution, selected, at.name, stale),
						func(t *testing.T) {
							t.Parallel()

							// No response is queued: any command fails the drop.
							cat, sent := newMockTargetCatalog(t, resolution, mappedResolver(t, map[string]string{"a": "b"}))
							require.NoError(t, cat.Recover(&Checkpoint{
								TargetDatabases: map[string]string{"b": "a"},
								Catalog: map[string]databaseCatalog{"a": {
									Collections: map[string]collectionCatalog{"orders": {}},
								}},
							}))
							before := collisionCheckpoint(t, cat)

							// The dispatcher's rule: equality is inside the clone window.
							afterClone := at.ts.After(cloneFinish)
							err := cat.ApplySourceDropDatabase(t.Context(), "b", selected, afterClone, stale)

							require.Empty(t, sent.all())
							require.NoError(t, err)
							assert.Equal(t, before, collisionCheckpoint(t, cat))
							assert.Equal(t, map[string]string{"b": "a"}, collisionCheckpoint(t, cat).TargetDatabases)
							assert.True(t, cat.CollectionExists("a", "orders"))
							assert.True(t, cat.IsDatabaseClaimed("a"))
							assert.False(t, cat.IsDatabaseClaimed("b"))
						})
				}
			}
		}
	}
}

// After the clone window, under failDbs and dropDbs, the drop of a mapped source
// database is one real dropDatabase of its target database and a disownment.
func TestApplySourceDropDatabaseReleasesMappedTarget(t *testing.T) {
	t.Parallel()

	for _, resolution := range []CollisionResolution{CollisionFailDatabases, CollisionDropDatabases} {
		for _, selected := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/selected=%t", resolution, selected), func(t *testing.T) {
				t.Parallel()

				cat, sent := newMockTargetCatalog(t, resolution, mappedResolver(t, map[string]string{"a": "b"}),
					bson.D{{"ok", 1}})
				require.NoError(t, cat.Recover(&Checkpoint{
					TargetDatabases: map[string]string{"b": "a"},
					Catalog: map[string]databaseCatalog{"a": {
						Collections: map[string]collectionCatalog{"orders": {}},
					}},
				}))

				require.NoError(t, cat.ApplySourceDropDatabase(t.Context(), "a", selected, true, false))

				assert.Equal(t, []sentCommand{{"dropDatabase", "b"}}, sent.all())
				assert.Nil(t, collisionCheckpoint(t, cat), "claim b and catalog entry a must both be removed")
				assert.False(t, cat.IsDatabaseClaimed("a"))
				assert.False(t, cat.CollectionExists("a", "orders"))
			})
		}
	}
}

// Under dropColls a hidden drop after the clone window disowns the target of
// a mapped database only when the catalog holds no collection of its source
// database; with one left, the pair and the entry stay and the target
// database stays claimed.
func TestApplySourceDropDatabaseDropCollsMappedRelease(t *testing.T) {
	t.Parallel()

	t.Run("no collections left", func(t *testing.T) {
		t.Parallel()

		cat, sent := newMockTargetCatalog(t, CollisionDropCollections, mappedResolver(t, map[string]string{"a": "b"}))
		require.NoError(t, cat.Recover(&Checkpoint{TargetDatabases: map[string]string{"b": "a"}}))

		require.NoError(t, cat.ApplySourceDropDatabase(t.Context(), "a", false, true, false))

		assert.Empty(t, sent.all())
		assert.Nil(t, collisionCheckpoint(t, cat), "the target database must be disowned")
		assert.False(t, cat.IsDatabaseClaimed("a"))
	})

	t.Run("surviving collection", func(t *testing.T) {
		t.Parallel()

		cat, sent := newMockTargetCatalog(t, CollisionDropCollections, mappedResolver(t, map[string]string{"a": "b"}))
		require.NoError(t, cat.Recover(&Checkpoint{
			TargetDatabases: map[string]string{"b": "a"},
			Catalog: map[string]databaseCatalog{"a": {
				Collections: map[string]collectionCatalog{"orders": {}},
			}},
		}))
		before := collisionCheckpoint(t, cat)

		require.NoError(t, cat.ApplySourceDropDatabase(t.Context(), "a", false, true, false))

		assert.Empty(t, sent.all())
		assert.Equal(t, before, collisionCheckpoint(t, cat), "the pair and the entry must stay")
		assert.True(t, cat.IsDatabaseClaimed("a"))
		assert.True(t, cat.CollectionExists("a", "orders"))

		err := cat.UseDatabases(t.Context(), "b")
		require.EqualError(t, err,
			`mapping collision: source databases "a" and "b" both resolve to target database "b"`)
		assert.True(t, IsTargetDatabaseError(err))
		assert.Empty(t, sent.all())
		assert.Equal(t, before, collisionCheckpoint(t, cat))
	})
}

// After the migration disowns target b for source a, source b can claim it.
// A redelivered drop of a then reaches the catalog with no stamp to call it
// stale, and must not touch the database now claimed for b.
func TestApplySourceDropDatabaseRedeliveredAfterReuse(t *testing.T) {
	t.Parallel()

	for _, resolution := range allResolutions {
		for _, selected := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/selected=%t", resolution, selected), func(t *testing.T) {
				t.Parallel()

				var (
					responses []bson.D
					want      []sentCommand
				)
				// failColls and dropColls send nothing here: failColls drops only
				// the migration's own collections, of which there are none, and "No
				// `dropDatabase` is ever sent" (pcsm/README.md, `failColls`).
				if resolution == CollisionFailDatabases || resolution == CollisionDropDatabases {
					responses = []bson.D{
						{{"ok", 1}},
						{{"ok", 1}, {"databases", bson.A{}}},
					}
					want = []sentCommand{{"dropDatabase", "b"}, {"listDatabases", "admin"}}
				}
				cat, sent := newMockTargetCatalog(t, resolution, mappedResolver(t, map[string]string{"a": "b"}),
					responses...)
				require.NoError(t, cat.Recover(&Checkpoint{TargetDatabases: map[string]string{"b": "a"}}))

				// Disownment of b for a: a hidden drop after the clone window.
				require.NoError(t, cat.ApplySourceDropDatabase(t.Context(), "a", false, true, false))
				require.Nil(t, collisionCheckpoint(t, cat))

				require.NoError(t, cat.UseDatabases(t.Context(), "b"))
				require.Equal(t, map[string]string{"b": "b"}, collisionCheckpoint(t, cat).TargetDatabases)
				require.Equal(t, want, sent.all())

				// The redelivered drop of a.
				err := cat.ApplySourceDropDatabase(t.Context(), "a", selected, true, false)

				require.Equal(t, want, sent.all(), "the redelivered drop must send nothing")
				require.NoError(t, err)
				assert.Equal(t, map[string]string{"b": "b"}, collisionCheckpoint(t, cat).TargetDatabases)
				assert.True(t, cat.IsDatabaseClaimed("b"))
				assert.False(t, cat.IsDatabaseClaimed("a"))
			})
		}
	}
}

// Under dropColls a selected drop of a source database whose target database
// is unclaimed drops every collection of that target database. A namespace
// mapping resolves which target database is dropped.
func TestApplySourceDropDatabaseDropCollsUnrecordedDropsResolvedTarget(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name     string
		resolver func(*testing.T) sel.Resolver
		target   string
	}{
		{"mapped", func(t *testing.T) sel.Resolver {
			t.Helper()

			return mappedResolver(t, map[string]string{"a": "b"})
		}, "b"},
		{"unmapped", func(*testing.T) sel.Resolver { return sel.Resolver{} }, "a"},
	} {
		for _, afterClone := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/afterClone=%t", tt.name, afterClone), func(t *testing.T) {
				t.Parallel()

				cat, sent := newMockTargetCatalog(t, CollisionDropCollections, tt.resolver(t),
					mockListCollections(tt.target, "orders"), bson.D{{"ok", 1}})
				cat.addCollectionToCatalog(t.Context(), "a", "orders", false)

				require.NoError(t, cat.ApplySourceDropDatabase(t.Context(), "a", true, afterClone, false))

				assert.Equal(t, []sentCommand{{"listCollections", tt.target}, {"drop", tt.target}}, sent.all())
				assert.Empty(t, cat.ClaimedDatabases())
				assert.False(t, cat.CollectionExists("a", "orders"))
			})
		}
	}
}
