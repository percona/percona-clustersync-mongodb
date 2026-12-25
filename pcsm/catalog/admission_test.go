package catalog //nolint:testpackage // Drives the admission policies through the in-memory target port.

import (
	"bytes"
	"context"
	"fmt"
	"maps"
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
	"github.com/percona/percona-clustersync-mongodb/sel"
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

	nextUUID   byte
	ackLost    bool
	infeasible error
	// created, when set, is what a create leaves listed under its name, as
	// if another writer replaced the new collection right after it.
	created *mdb.NamespaceState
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

func commandError(code int32, name string) error {
	return mongo.CommandError{Code: code, Name: name, Message: name}
}

// uuidOf returns a UUID unique to n.
func uuidOf(n byte) *bson.Binary {
	data := make([]byte, 16)
	data[15] = n

	return &bson.Binary{Subtype: bson.TypeBinaryUUID, Data: data}
}

func (t *memoryTarget) newUUID() *bson.Binary {
	t.nextUUID++

	return uuidOf(t.nextUUID)
}

// state and put take the target name as the [Namespace] a test of a migration
// without a mapping names both sides by. A test of a mapped migration names
// the target itself, with stateAt and putAt, as the port's own methods do.
func (t *memoryTarget) state(ns Namespace) (mdb.NamespaceState, bool) {
	return t.stateAt(targetNamespace{db: ns.Database, coll: ns.Collection})
}

func (t *memoryTarget) put(ns Namespace, s mdb.NamespaceState) {
	t.putAt(targetNamespace{db: ns.Database, coll: ns.Collection}, s)
}

func (t *memoryTarget) stateAt(ns targetNamespace) (mdb.NamespaceState, bool) {
	s, ok := t.dbs[ns.db][ns.coll]

	return s, ok
}

func (t *memoryTarget) putAt(ns targetNamespace, s mdb.NamespaceState) {
	if t.dbs[ns.db] == nil {
		t.dbs[ns.db] = map[string]mdb.NamespaceState{}
	}

	t.dbs[ns.db][ns.coll] = s
}

func sameUUID(a, b *bson.Binary) bool {
	return a != nil && b != nil && bytes.Equal(a.Data, b.Data)
}

func (t *memoryTarget) createCollection(_ context.Context, ns targetNamespace, opts bson.D) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.sent = append(t.sent, "create "+ns.String())
	if _, ok := t.stateAt(ns); ok {
		return commandError(48, "NamespaceExists")
	}

	for _, opt := range opts {
		if opt.Key == "viewOn" {
			pipeline, _ := bson.Marshal(bson.D{})
			t.putAt(ns, mdb.NamespaceState{
				Exists: true, View: true,
				//nolint:forcetypeassert // The catalog passes viewOn as a string.
				Definition: &mdb.ViewDefinition{ViewOn: opt.Value.(string), Pipeline: pipeline},
			})

			return nil
		}
	}

	if t.created != nil {
		t.putAt(ns, *t.created)

		return nil
	}

	t.putAt(ns, mdb.NamespaceState{Exists: true, UUID: t.newUUID()})

	return nil
}

func (t *memoryTarget) dropCollection(_ context.Context, ns targetNamespace, uuid *bson.Binary) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.sent = append(t.sent, "drop "+ns.String())
	s, ok := t.stateAt(ns)
	if uuid != nil && (!ok || !sameUUID(s.UUID, uuid)) {
		return commandError(361, "CollectionUUIDMismatch")
	}

	delete(t.dbs[ns.db], ns.coll)
	if t.ackLost {
		// The server applied the drop; its retry meets the guard.
		return commandError(361, "CollectionUUIDMismatch")
	}

	return nil
}

func (t *memoryTarget) renameCollection(
	_ context.Context, from, to targetNamespace, source *bson.Binary, dropTarget any,
) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.sent = append(t.sent, "renameCollection "+from.String()+" "+to.String())
	s, err := t.renameSource(from, to, source, dropTarget)
	if err != nil {
		return err
	}

	err = t.checkDropTarget(to, dropTarget)
	if err != nil {
		return err
	}

	delete(t.dbs[from.db], from.coll)
	if from.db != to.db {
		s.UUID = t.newUUID()
	}

	t.putAt(to, s)

	return nil
}

// renameSource returns the state a rename moves, or the server's error for its
// source and options. The caller holds t.mu.
func (t *memoryTarget) renameSource(
	from, to targetNamespace, source *bson.Binary, dropTarget any,
) (mdb.NamespaceState, error) {
	_, uuidTarget := dropTarget.(bson.Binary)
	if from.db != to.db && (source != nil || uuidTarget) {
		return mdb.NamespaceState{}, commandError(72, "InvalidOptions")
	}

	s, ok := t.stateAt(from)
	if source != nil && (!ok || !sameUUID(s.UUID, source)) {
		return mdb.NamespaceState{}, commandError(361, "CollectionUUIDMismatch")
	}

	if !ok {
		return mdb.NamespaceState{}, commandError(26, "NamespaceNotFound")
	}

	return s, nil
}

// checkDropTarget returns the server's error for a rename's destination and
// dropTarget. The caller holds t.mu.
func (t *memoryTarget) checkDropTarget(to targetNamespace, dropTarget any) error {
	dest, destOK := t.stateAt(to)
	switch target := dropTarget.(type) {
	case bson.Binary:
		if !destOK || !sameUUID(dest.UUID, &target) {
			return commandError(361, "CollectionUUIDMismatch")
		}
	case bool:
		if destOK && !target {
			return commandError(48, "NamespaceExists")
		}
	}

	return nil
}

func (t *memoryTarget) dropIndex(_ context.Context, ns targetNamespace, index string, uuid *bson.Binary) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.sent = append(t.sent, "dropIndexes "+ns.String()+" "+index)
	s, ok := t.stateAt(ns)
	if uuid != nil && (!ok || !sameUUID(s.UUID, uuid)) {
		return commandError(361, "CollectionUUIDMismatch")
	}

	return nil
}

func (t *memoryTarget) renameFeasible(context.Context, targetNamespace, targetNamespace) error {
	return t.infeasible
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
	c := NewCatalog(nil, nil, mdb.ServerVersion{}, r, sel.Resolver{})
	c.port = port

	return c
}

func TestAdmit_PolicyByTargetState(t *testing.T) {
	t.Parallel()

	type outcome struct {
		collision bool
		drops     []string
		recorded  bool
		saved     bool
	}

	for _, tt := range []struct {
		resolution CollisionResolution
		state      string // target database "absent", "occupied" or "claimed" by the migration
		want       outcome
	}{
		{CollisionFailDatabases, "absent", outcome{recorded: true, saved: true}},
		{CollisionFailDatabases, "occupied", outcome{collision: true}},
		{CollisionFailDatabases, "claimed", outcome{recorded: true}},
		{CollisionDropDatabases, "absent", outcome{recorded: true, saved: true}},
		{CollisionDropDatabases, "occupied", outcome{drops: []string{"dropDatabase shop"}, recorded: true, saved: true}},
		{CollisionDropDatabases, "claimed", outcome{recorded: true}},
		{CollisionDropCollections, "absent", outcome{recorded: true}},
		{CollisionDropCollections, "occupied", outcome{recorded: true}},
		{CollisionDropCollections, "claimed", outcome{recorded: true}},
	} {
		t.Run(fmt.Sprintf("%s/%s", tt.resolution, tt.state), func(t *testing.T) {
			t.Parallel()

			port := newMemoryTarget()
			if tt.state != "absent" {
				port = newMemoryTarget("shop")
			}
			c := newPortCatalog(tt.resolution, port)
			if tt.state == "claimed" {
				require.NoError(t, c.claimPairs(c.pair("shop")))
			}
			saves := 0
			c.SetClaimSaver(func(context.Context) error {
				saves++

				return nil
			})

			err := c.UseDatabases(t.Context(), "shop")
			if tt.want.collision {
				require.True(t, IsTargetDatabaseError(err))
				var collision NamespaceCollisionError
				require.ErrorAs(t, err, &collision)
				assert.Equal(t, []string{"shop"}, collision.Databases)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tt.want.drops, port.drops())
			assert.Equal(t, tt.want.recorded, c.IsDatabaseClaimed("shop"))
			assert.Equal(t, tt.want.saved, saves == 1, "the claim is saved before the first write")
			if tt.state == "claimed" || tt.resolution == CollisionDropCollections {
				assert.Empty(t, port.sent, "nothing to read from the target")
			}
		})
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
		{"claim save fails", CollisionFailDatabases, func(*memoryTarget) {}, errSave, errSave},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			port := newMemoryTarget()
			tt.setup(port)
			c := newPortCatalog(tt.resolution, port)
			c.SetClaimSaver(func(context.Context) error { return tt.saveErr })

			err := c.UseDatabases(t.Context(), "shop")
			require.True(t, IsTargetDatabaseError(err), "every admission failure is final: %v", err)
			require.ErrorIs(t, err, tt.cause)
			assert.False(t, c.IsDatabaseClaimed("shop"), "a failed admission leaves no claim to act on")
		})
	}
}

func TestAdmit_UnknownResolutionAdmitsNothing(t *testing.T) {
	t.Parallel()

	port := newMemoryTarget("shop")
	c := newPortCatalog("dropAll", port)

	err := c.UseDatabases(t.Context(), "shop")
	require.True(t, IsTargetDatabaseError(err))
	require.ErrorContains(t, err, `unknown namespace collision resolution "dropAll"`)

	require.Error(t, c.PrepareDatabases(t.Context(), []string{"shop"}))
	require.Error(t, c.ApplySourceDropDatabase(t.Context(), "shop", true, true, false))
	assert.Empty(t, port.sent, "an unknown resolution never reaches a dropping path")
	assert.True(t, CollisionResolution("dropAll").ChecksFirstUse())
}

// UseDatabases classifies the databases of one operation together, against
// each other and the claims, before it admits the first: a mapping collision
// lists, drops, claims and saves nothing, also for a database named before
// the colliding one, whose target database is occupied.
func TestUseDatabases_ClassifiesTogetherBeforeAnyAdmission(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name   string
		record targetClaims
		dbs    []string
		// admitted is the databases a successful call lists, claims and
		// saves under failDbs and dropDbs, and claims under the others.
		admitted []string
		wantErr  string
	}{
		{name: "fresh databases that resolve apart", dbs: []string{"a", "c"}, admitted: []string{"a", "c"}},
		{name: "one database twice", dbs: []string{"a", "a"}, admitted: []string{"a"}},
		{
			name: "the claims, its own", record: targetClaims{"b": "a"}, dbs: []string{"a", "c"},
			admitted: []string{"c"},
		},
		{
			name: "each other, mapped first", dbs: []string{"a", "b"},
			wantErr: `mapping collision: source databases "a" and "b" both resolve to target database "b"`,
		},
		{
			name: "each other, mapped second", dbs: []string{"b", "a"},
			wantErr: `mapping collision: source databases "b" and "a" both resolve to target database "b"`,
		},
		{
			name: "the claims, after a fresh database", record: targetClaims{"b": "a"}, dbs: []string{"c", "b"},
			wantErr: `mapping collision: source databases "a" and "b" both resolve to target database "b"`,
		},
		{
			name: "the claims, before a fresh database", record: targetClaims{"b": "a"}, dbs: []string{"b", "c"},
			wantErr: `mapping collision: source databases "a" and "b" both resolve to target database "b"`,
		},
	} {
		for _, resolution := range allResolutions {
			t.Run(tt.name+"/"+string(resolution), func(t *testing.T) {
				t.Parallel()

				// A collision meets occupied target databases: an admission
				// before it would fail on one or drop it.
				port := newMemoryTarget()
				if tt.wantErr != "" {
					port = newMemoryTarget("b", "c")
				}

				c := newPortCatalog(resolution, port)
				c.resolver = mappedResolver(t, map[string]string{"a": "b"})
				c.targetDBs = maps.Clone(tt.record)
				if c.targetDBs == nil {
					c.targetDBs = targetClaims{}
				}

				saves := 0
				c.SetClaimSaver(func(context.Context) error {
					saves++

					return nil
				})

				err := c.UseDatabases(t.Context(), tt.dbs...)

				want := targetClaims{}
				maps.Copy(want, tt.record)

				if tt.wantErr != "" {
					require.EqualError(t, err, tt.wantErr)
					assert.True(t, IsTargetDatabaseError(err))
					var mapping MappingCollisionError
					require.ErrorAs(t, err, &mapping)
					assert.Empty(t, port.sent, "the target was listed or dropped")
					assert.Zero(t, saves, "a claim was saved")
					assert.Equal(t, want, c.targetDBs, "the claims changed")

					return
				}

				require.NoError(t, err)

				for _, db := range tt.admitted {
					want[c.targetDatabase(db)] = db
				}

				assert.Equal(t, want, c.targetDBs)

				if resolution == CollisionFailDatabases || resolution == CollisionDropDatabases {
					assert.Equal(t, slices.Repeat([]string{"listDatabases"}, len(tt.admitted)), port.sent)
					assert.Equal(t, len(tt.admitted), saves, "each new claim is saved")
				} else {
					assert.Empty(t, port.sent, "nothing to read from the target")
					assert.Zero(t, saves, "the claim is not saved")
				}
			})
		}
	}
}

// UseDatabases is not transactional: a failure of a later database that is
// no mapping collision leaves an earlier one claimed and saved.
func TestUseDatabases_LaterFailureKeepsEarlierDatabase(t *testing.T) {
	t.Parallel()

	errDrop := errors.New("not authorized to drop")
	errSave := errors.New("checkpoint outcome could not be confirmed")

	for _, tt := range []struct {
		name       string
		resolution CollisionResolution
		setup      func(*memoryTarget)
		saveErr    error // of the second save
		check      func(t *testing.T, err error)
		sent       []string
		saves      int
	}{
		{
			name: "occupied", resolution: CollisionFailDatabases,
			setup: func(p *memoryTarget) { p.dbs["second"] = nil },
			check: func(t *testing.T, err error) {
				t.Helper()

				var collision NamespaceCollisionError
				require.ErrorAs(t, err, &collision)
				assert.Equal(t, []string{"second"}, collision.Databases)
			},
			sent: []string{"listDatabases", "listDatabases"}, saves: 1,
		},
		{
			name: "occupied drop fails", resolution: CollisionDropDatabases,
			setup: func(p *memoryTarget) {
				p.dbs["second"] = nil
				p.dropErr = errDrop
			},
			check: func(t *testing.T, err error) {
				t.Helper()
				require.ErrorIs(t, err, errDrop)
			},
			sent: []string{"listDatabases", "listDatabases", "dropDatabase second"}, saves: 1,
		},
		{
			name: "claim save fails", resolution: CollisionFailDatabases,
			setup:   func(*memoryTarget) {},
			saveErr: errSave,
			check: func(t *testing.T, err error) {
				t.Helper()
				require.ErrorIs(t, err, errSave)
			},
			sent: []string{"listDatabases", "listDatabases"}, saves: 2,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			port := newMemoryTarget()
			tt.setup(port)
			c := newPortCatalog(tt.resolution, port)

			// saved holds the claims each save found.
			var saved []map[string]struct{}

			c.SetClaimSaver(func(context.Context) error {
				saved = append(saved, c.ClaimedDatabases())
				if len(saved) > 1 {
					return tt.saveErr
				}

				return nil
			})

			err := c.UseDatabases(t.Context(), "first", "second")

			require.True(t, IsTargetDatabaseError(err), "%v", err)
			var mapping MappingCollisionError
			require.NotErrorAs(t, err, &mapping)
			tt.check(t, err)
			assert.Equal(t, tt.sent, port.sent)
			require.Len(t, saved, tt.saves)
			assert.Equal(t, map[string]struct{}{"first": {}}, saved[0], "the first database is saved on its own")
			assert.Equal(t, map[string]struct{}{"first": {}}, c.ClaimedDatabases(),
				"the first database stays claimed, the failed one is not")
		})
	}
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
				assert.Empty(t, c.ClaimedDatabases(), "a collision claims nothing")

				return
			}

			require.NoError(t, err)
			drops := port.drops()
			slices.Sort(drops)
			assert.Equal(t, tt.drops, drops)
			assert.Equal(t, map[string]struct{}{"a": {}, "b": {}, "c": {}}, c.ClaimedDatabases())
		})
	}
}

// Under failDbs a rename can replace its destination only in a target database
// the migration already claims; an existing destination elsewhere is a
// namespace collision. Both dropping resolutions allow replacement.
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

			c := NewCatalog(nil, client, mdb.ServerVersion{}, tt.resolution, sel.Resolver{})
			c.port = newMemoryTarget()
			require.NoError(t, c.claimPairs(c.pair("shop")))
			if tt.destRecorded {
				require.NoError(t, c.claimPairs(c.pair("archive")))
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
