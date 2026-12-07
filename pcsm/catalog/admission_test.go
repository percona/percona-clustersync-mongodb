package catalog //nolint:testpackage // Drives the admission policies through the in-memory target port.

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

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/mdb"
)

// memoryTarget is the in-memory [targetPort]: it scripts what the target
// lists and the outcome of a drop, and records what admission sent. It does
// not emulate MongoDB; contract tests against real servers settle that.
type memoryTarget struct {
	mu sync.Mutex

	dbs     map[string]map[string]mdb.NamespaceState
	listErr error
	dropErr error
	sent    []string
}

func newMemoryTarget(dbs ...string) *memoryTarget {
	t := &memoryTarget{dbs: map[string]map[string]mdb.NamespaceState{}}
	for _, db := range dbs {
		t.dbs[db] = map[string]mdb.NamespaceState{"foreign": {Exists: true}}
	}

	return t
}

func (t *memoryTarget) listDatabases(_ context.Context, names []string) (map[string]bool, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.sent = append(t.sent, "listDatabases")
	if t.listErr != nil {
		return nil, t.listErr
	}

	found := map[string]bool{}
	for _, name := range names {
		if _, ok := t.dbs[name]; ok {
			found[name] = true
		}
	}

	return found, nil
}

func (t *memoryTarget) listCollections(
	_ context.Context, db string, colls []string,
) (map[string]mdb.NamespaceState, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.sent = append(t.sent, "listCollections "+db)
	if t.listErr != nil {
		return nil, t.listErr
	}

	states := map[string]mdb.NamespaceState{}
	for _, coll := range colls {
		if s, ok := t.dbs[db][coll]; ok {
			states[coll] = s
		}
	}

	return states, nil
}

func (t *memoryTarget) dropDatabase(_ context.Context, db string) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.sent = append(t.sent, "dropDatabase "+db)
	if t.dropErr != nil {
		return t.dropErr
	}

	delete(t.dbs, db)

	return nil
}

func (t *memoryTarget) drops() []string {
	t.mu.Lock()
	defer t.mu.Unlock()

	var drops []string
	for _, s := range t.sent {
		if len(s) > len("dropDatabase") && s[:len("dropDatabase")] == "dropDatabase" {
			drops = append(drops, s)
		}
	}

	return drops
}

func newPortCatalog(r CollisionResolution, port *memoryTarget) *Catalog {
	c := NewCatalog(nil, nil, mdb.ServerVersion{}, r)
	c.port = port

	return c
}

func allIntents() []Intent {
	return []Intent{IntentCreate, IntentWrite, IntentDrop, IntentRenameFrom, IntentRenameTo}
}

func TestAdmit_PolicyByIntent(t *testing.T) {
	t.Parallel()

	type outcome struct {
		collision bool
		drops     []string
		recorded  bool
		saved     bool
	}

	for _, tt := range []struct {
		resolution CollisionResolution
		state      string // target database "absent", "occupied" or "recorded" by the run
		want       outcome
	}{
		{CollisionFailDatabases, "absent", outcome{recorded: true, saved: true}},
		{CollisionFailDatabases, "occupied", outcome{collision: true}},
		{CollisionFailDatabases, "recorded", outcome{recorded: true}},
		{CollisionDropDatabases, "absent", outcome{recorded: true, saved: true}},
		{CollisionDropDatabases, "occupied", outcome{drops: []string{"dropDatabase shop"}, recorded: true, saved: true}},
		{CollisionDropDatabases, "recorded", outcome{recorded: true}},
		{CollisionDropCollections, "absent", outcome{recorded: true}},
		{CollisionDropCollections, "occupied", outcome{recorded: true}},
		{CollisionDropCollections, "recorded", outcome{recorded: true}},
	} {
		for _, intent := range allIntents() {
			t.Run(fmt.Sprintf("%s/%s/%s", tt.resolution, tt.state, intent), func(t *testing.T) {
				t.Parallel()

				port := newMemoryTarget()
				if tt.state != "absent" {
					port = newMemoryTarget("shop")
				}
				c := newPortCatalog(tt.resolution, port)
				if tt.state == "recorded" {
					c.recordDatabases("shop")
				}
				saves := 0
				c.SetRecordSaver(func(context.Context) error {
					saves++

					return nil
				})

				err := c.Admit(t.Context(), intent, Namespace{Database: "shop", Collection: "orders"})
				if tt.want.collision {
					require.True(t, IsTargetDatabaseError(err))
					var collision NamespaceCollisionError
					require.ErrorAs(t, err, &collision)
					assert.Equal(t, []string{"shop"}, collision.Databases)
				} else {
					require.NoError(t, err)
				}
				assert.Equal(t, tt.want.drops, port.drops())
				assert.Equal(t, tt.want.recorded, c.IsDatabaseRecorded("shop"))
				assert.Equal(t, tt.want.saved, saves == 1, "the record is saved before the first write")
				if tt.state == "recorded" || tt.resolution == CollisionDropCollections {
					assert.Empty(t, port.sent, "nothing to read from the target")
				}
			})
		}
	}
}

func TestAdmit_FailuresAreNeverSkippable(t *testing.T) {
	t.Parallel()

	errList := errors.New("not authorized on admin to execute command listDatabases")
	errDrop := errors.New("not authorized to drop")
	errSave := errors.New("checkpoint outcome could not be confirmed")

	for _, tt := range []struct {
		name       string
		resolution CollisionResolution
		setup      func(*memoryTarget)
		saveErr    error
		cause      error
	}{
		{"listing fails", CollisionFailDatabases, func(p *memoryTarget) { p.listErr = errList }, nil, errList},
		{"occupied drop fails", CollisionDropDatabases, func(p *memoryTarget) {
			p.dbs["shop"] = nil
			p.dropErr = errDrop
		}, nil, errDrop},
		{"record save fails", CollisionFailDatabases, func(*memoryTarget) {}, errSave, errSave},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			port := newMemoryTarget()
			tt.setup(port)
			c := newPortCatalog(tt.resolution, port)
			c.SetRecordSaver(func(context.Context) error { return tt.saveErr })

			err := c.Admit(t.Context(), IntentWrite, Namespace{Database: "shop", Collection: "orders"})
			require.True(t, IsTargetDatabaseError(err), "every admission failure is final: %v", err)
			require.ErrorIs(t, err, tt.cause)
			assert.False(t, c.IsDatabaseRecorded("shop"), "a failed admission leaves no record to act on")
		})
	}
}

func TestAdmit_UnknownResolutionAdmitsNothing(t *testing.T) {
	t.Parallel()

	port := newMemoryTarget("shop")
	c := newPortCatalog("dropAll", port)

	for _, intent := range allIntents() {
		err := c.Admit(t.Context(), intent, Namespace{Database: "shop", Collection: "orders"})
		require.True(t, IsTargetDatabaseError(err))
		require.ErrorContains(t, err, `unknown namespace collision resolution "dropAll"`)
	}

	require.Error(t, c.PrepareDatabases(t.Context(), []string{"shop"}))
	require.Error(t, c.ApplySourceDropDatabase(t.Context(), "shop", true, true, false))
	assert.Empty(t, port.sent, "an unknown resolution never reaches a dropping path")
	assert.True(t, CollisionResolution("dropAll").ChecksFirstUse())
}

func TestPrepareDatabases_PolicyJudgesEveryCloneDatabase(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		resolution CollisionResolution
		collision  []string
		drops      []string
	}{
		{CollisionFailDatabases, []string{"a", "c"}, nil},
		{CollisionDropDatabases, nil, []string{"dropDatabase a", "dropDatabase c"}},
		{CollisionDropCollections, nil, nil},
	} {
		t.Run(string(tt.resolution), func(t *testing.T) {
			t.Parallel()

			port := newMemoryTarget("a", "c")
			c := newPortCatalog(tt.resolution, port)
			err := c.PrepareDatabases(t.Context(), []string{"a", "b", "c"})
			if tt.collision != nil {
				var collision NamespaceCollisionError
				require.ErrorAs(t, err, &collision)
				assert.Equal(t, tt.collision, collision.Databases, "one error names every occupied database")
				assert.Empty(t, c.RecordedDatabases(), "a collision records nothing")

				return
			}

			require.NoError(t, err)
			drops := port.drops()
			slices.Sort(drops)
			assert.Equal(t, tt.drops, drops)
			assert.Equal(t, map[string]struct{}{"a": {}, "b": {}, "c": {}}, c.RecordedDatabases())
		})
	}
}

// A rename replaces its destination only when the destination is the run's:
// under failDbs a name in a database the run already uses. Otherwise an
// existing destination is a collision, whatever the namespace lists say.
func TestRename_ReplacesDestinationOnlyWhenTheRunsOwn(t *testing.T) {
	t.Parallel()

	namespaceExists := bson.D{{"ok", 0}, {"code", 48}, {"codeName", "NamespaceExists"}, {"errmsg", "exists"}}
	for _, tt := range []struct {
		name         string
		resolution   CollisionResolution
		destRecorded bool
		reply        bson.D
		dropTarget   bool
		collision    bool
	}{
		{"failDbs, destination database in use", CollisionFailDatabases, true, bson.D{{"ok", 1}}, true, false},
		{"failDbs, destination database new", CollisionFailDatabases, false, bson.D{{"ok", 1}}, false, false},
		{"failDbs, destination occupied", CollisionFailDatabases, false, namespaceExists, false, true},
		{"dropDbs", CollisionDropDatabases, false, bson.D{{"ok", 1}}, true, false},
		{"dropColls", CollisionDropCollections, false, bson.D{{"ok", 1}}, true, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var mu sync.Mutex
			var sent []bson.Raw
			deployment := drivertest.NewMockDeployment(tt.reply)
			opts := options.Client().SetMonitor(&event.CommandMonitor{
				Started: func(_ context.Context, e *event.CommandStartedEvent) {
					mu.Lock()
					defer mu.Unlock()
					sent = append(sent, e.Command)
				},
			})
			require.NoError(t, xoptions.SetInternalClientOptions(opts, "deployment", deployment))
			client, err := mongo.Connect(opts)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, client.Disconnect(t.Context())) })

			c := NewCatalog(nil, client, mdb.ServerVersion{}, tt.resolution)
			c.port = newMemoryTarget()
			c.recordDatabases("shop")
			if tt.destRecorded {
				c.recordDatabases("archive")
			}

			err = c.Rename(t.Context(), "shop", "orders", "archive", "orders")
			if tt.collision {
				require.True(t, IsTargetDatabaseError(err))
				var collision NamespaceCollisionError
				require.ErrorAs(t, err, &collision)
				assert.Equal(t, []string{"archive.orders"}, collision.Namespaces)
				require.EqualError(t, collision, `namespace collision: target collection "archive.orders" already exists`)
			} else {
				require.NoError(t, err)
			}

			mu.Lock()
			defer mu.Unlock()
			require.Len(t, sent, 1)
			assert.Equal(t, tt.dropTarget, sent[0].Lookup("dropTarget").Boolean())
		})
	}
}
