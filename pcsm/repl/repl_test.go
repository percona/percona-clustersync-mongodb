package repl //nolint:testpackage // Drives the unexported dispatcher and generation matching.

import (
	"cmp"
	"context"
	"encoding/hex"
	"maps"
	"math"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/percona/percona-clustersync-mongodb/config"
	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/log"
	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
)

var (
	errCursorClosedByMongos = errors.New("cursor closed by mongos")
	errDropIndex            = errors.New("drop index failed")
	errPlacement            = errors.New("placement read failed")
)

func TestMatchDMLGeneration_UnknownUUIDAfterCloneWindow(t *testing.T) {
	t.Parallel()

	eventNS := catalog.Namespace{Database: "db", Collection: "orders"}
	nameMatchedCurrentNS := catalog.Namespace{Database: "db", Collection: "orders", Sharded: true}
	change := &ChangeEvent{
		Namespace:      eventNS,
		CollectionUUID: &bson.Binary{Subtype: 4, Data: []byte("missing-uuid")},
		ClusterTime:    bson.Timestamp{T: 20},
	}
	uuidMap := catalog.UUIDMap{"other": nameMatchedCurrentNS}

	for _, tt := range []struct {
		resolution catalog.CollisionResolution
		fails      bool
	}{
		{catalog.CollisionDropCollections, false},
		{catalog.CollisionDropDatabases, false},
		{catalog.CollisionFailDatabases, true},
	} {
		t.Run(string(tt.resolution), func(t *testing.T) {
			t.Parallel()

			r := &Repl{catalog: &mockCatalog{resolution: tt.resolution}, cloneFinishTS: bson.Timestamp{T: 10}}
			ns, gen := r.matchDMLGeneration(uuidMap, change)
			assert.Equal(t, eventNS, ns)
			if tt.fails {
				assert.Equal(t, generationUnknown, gen, "a name alone is no evidence of the generation")

				return
			}

			assert.Equal(t, generationActs, gen, "the dropping resolutions keep the event's own name")
		})
	}

	t.Run("inside the clone window", func(t *testing.T) {
		t.Parallel()

		r := &Repl{
			catalog:       &mockCatalog{resolution: catalog.CollisionFailDatabases},
			cloneFinishTS: bson.Timestamp{T: 20},
		}
		_, gen := r.matchDMLGeneration(uuidMap, change)
		assert.Equal(t, generationSkipped, gen, "a collection gone before the inventory is skipped")
	})
}

func TestAdoptMovedGeneration(t *testing.T) {
	t.Parallel()

	oldUUID := &bson.Binary{Subtype: 4, Data: []byte("old-uuid")}
	newUUID := &bson.Binary{Subtype: 4, Data: []byte("new-uuid")}
	eventNS := catalog.Namespace{Database: "db", Collection: "orders"}

	for _, tt := range []struct {
		name      string
		sharded   bool
		held      *bson.Binary
		exists    bool
		placed    bson.Timestamp
		placedErr error
		adopts    bool
		wantErr   error
	}{
		{
			name: "moved after the clone window", sharded: true, held: oldUUID, exists: true,
			placed: bson.Timestamp{T: 15}, adopts: true,
		},
		{
			name: "moved inside the clone window", sharded: true, held: oldUUID, exists: true,
			placed: bson.Timestamp{T: 10},
		},
		{
			name: "database not listed", sharded: true, held: oldUUID, exists: true,
			placedErr: mdb.ErrNotFound,
		},
		{
			name: "placement unreadable", sharded: true, held: oldUUID, exists: true,
			placedErr: errPlacement, wantErr: errPlacement,
		},
		{name: "replica set source", held: oldUUID, exists: true, placed: bson.Timestamp{T: 15}},
		{name: "name not held", sharded: true, placed: bson.Timestamp{T: 15}},
		{name: "name held without a UUID", sharded: true, exists: true, placed: bson.Timestamp{T: 15}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cat := &mockCatalog{
				resolution:           catalog.CollisionFailDatabases,
				collectionUUIDResult: tt.held,
				collectionUUIDExists: tt.exists,
				uuidMaps:             []catalog.UUIDMap{{hex.EncodeToString(newUUID.Data): eventNS}},
			}
			r := &Repl{
				catalog:         cat,
				sourceIsSharded: tt.sharded,
				cloneFinishTS:   bson.Timestamp{T: 10},
				uuidMap:         catalog.UUIDMap{hex.EncodeToString(oldUUID.Data): eventNS},
				placementTime: func(_ context.Context, db string) (bson.Timestamp, error) {
					assert.Equal(t, eventNS.Database, db)

					return tt.placed, tt.placedErr
				},
			}
			change := &ChangeEvent{
				OperationType:  Insert,
				Namespace:      eventNS,
				CollectionUUID: newUUID,
				ClusterTime:    bson.Timestamp{T: 20},
			}

			_, gen := r.matchDMLGeneration(r.uuidMap, change)
			require.Equal(t, generationUnknown, gen)

			adopted, err := r.adoptMovedGeneration(t.Context(), change)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.adopts, adopted)
			assert.Equal(t, tt.adopts, cat.setCollectionUUIDCalled)

			if !tt.adopts {
				return
			}

			assert.Equal(t, newUUID, cat.setCollectionUUIDValue)

			ns, gen := r.matchDMLGeneration(r.uuidMap, change)
			assert.Equal(t, generationActs, gen)
			assert.Equal(t, eventNS, ns)
		})
	}
}

func TestDispatcherUUIDMapRefreshAfterDDLRestoresShardedMetadata(t *testing.T) {
	t.Parallel()

	staleNS := catalog.Namespace{Database: "db", Collection: "orders"}
	refreshedNS := catalog.Namespace{
		Database:   "db",
		Collection: "orders",
		Sharded:    true,
		ShardKey:   bson.D{{Key: "tenant", Value: 1}},
	}
	cat := &mockCatalog{uuidMaps: []catalog.UUIDMap{
		{"old": staleNS},
		{"6e65772d75756964": refreshedNS},
	}}
	change := &ChangeEvent{
		Namespace:      staleNS,
		CollectionUUID: &bson.Binary{Subtype: 4, Data: []byte("new-uuid")},
		ClusterTime:    bson.Timestamp{T: 20},
	}

	r := &Repl{catalog: cat}
	uuidMap := cat.UUIDMap()
	resolvedBeforeRefresh, _ := r.matchDMLGeneration(uuidMap, change)
	uuidMap = cat.UUIDMap()
	resolvedAfterRefresh, _ := r.matchDMLGeneration(uuidMap, change)

	assert.Equal(t, staleNS, resolvedBeforeRefresh)
	assert.Equal(t, refreshedNS, resolvedAfterRefresh)
	assert.Equal(t, 2, cat.uuidMapCalls)
}

type mockCatalog struct {
	collectionExists bool

	collectionUUIDResult *bson.Binary
	collectionUUIDExists bool

	dropCollectionCalled bool
	dropCollectionCalls  int
	dropCollectionDB     string
	dropCollectionColl   string
	dropCollectionErr    error

	createCollectionCalled bool
	createCollectionErr    error

	setCollectionUUIDCalled bool
	setCollectionUUIDDB     string
	setCollectionUUIDColl   string
	setCollectionUUIDValue  *bson.Binary

	uuidMaps     []catalog.UUIDMap
	uuidMapCalls int

	shardCollectionCalled bool
	shardCollectionErr    error

	// retriedBeforeSharding is set when the failed indexes of the shard key were
	// created again before shardCollection.
	retriedBeforeSharding bool

	modifyCappedErr error

	// indexChanges are the ModifyIndex calls.
	indexChanges []*catalog.ModifyIndexOption

	renameCalls int

	// held is the catalog's collections by "db.coll", each with whether it
	// is sharded on the target.
	held map[string]bool

	droppedIndexes []string
	dropIndexErrs  map[string]error

	addedAt bson.Timestamp

	// resolution defaults to dropColls, which checks no target database.
	resolution     catalog.CollisionResolution
	recorded       map[string]struct{}
	useDatabaseErr error
	sourceDropErr  error
	sourceDrops    []sourceDropFacts

	// useDatabaseErrFor, when set, limits useDatabaseErr to that database.
	useDatabaseErrFor string
	// onUseDatabases, when set, runs in every gate call before it answers.
	onUseDatabases func()

	// useDatabaseCalls counts the database checks, failed ones included: one
	// for each database of a gate call the mock has not claimed. A gate
	// call that meets a mapping collision checks none.
	useDatabaseCalls int

	// mappingChecks holds the databases of each gate call, which are
	// classified together for a mapping collision first;
	// mappingCollisionErr is that classification's answer.
	mappingChecks       [][]string
	mappingCollisionErr error

	// stateReads counts the reads of target namespace states, which the
	// pending save of a rename makes; modifyValidationCalls the collMod sends
	// of a validation change.
	stateReads            int
	modifyValidationCalls int
}

type sourceDropFacts struct {
	db                          string
	selected, afterClone, stale bool
}

type mockPool struct {
	barrierErr    error
	barrierCalled bool
	releaseCalled bool
	callOrder     []string
	onRelease     func()
}

func (m *mockPool) Barrier() error {
	m.barrierCalled = true
	m.callOrder = append(m.callOrder, "Barrier")

	return m.barrierErr
}

func (m *mockPool) ReleaseBarrier() {
	m.releaseCalled = true
	m.callOrder = append(m.callOrder, "ReleaseBarrier")
	if m.onRelease != nil {
		m.onRelease()
	}
}

func (m *mockCatalog) CollectionExists(_, _ string) bool {
	return m.collectionExists
}

func (m *mockCatalog) DropCollection(_ context.Context, db, coll string) error {
	m.dropCollectionCalled = true
	m.dropCollectionCalls++
	m.dropCollectionDB = db
	m.dropCollectionColl = coll

	return m.dropCollectionErr
}

func (m *mockCatalog) CreateCollection(_ context.Context, _, _ string, _ *catalog.CreateCollectionOptions) error {
	m.createCollectionCalled = true

	return m.createCollectionErr
}

func (m *mockCatalog) SetCollectionUUID(_ context.Context, db, coll string, uuid *bson.Binary) {
	m.setCollectionUUIDCalled = true
	m.setCollectionUUIDDB = db
	m.setCollectionUUIDColl = coll
	m.setCollectionUUIDValue = uuid
}

func (m *mockCatalog) CreateIndexes(_ context.Context, _, _ string, _ []*mdb.IndexSpecification) error {
	return nil
}

func (m *mockCatalog) ShardCollection(_ context.Context, _, _ string, _ bson.D, _ bool) error {
	m.shardCollectionCalled = true

	return m.shardCollectionErr
}

func (m *mockCatalog) RetryShardKeyIndexes(_ context.Context, _, _ string, _ bson.D) error {
	m.retriedBeforeSharding = !m.shardCollectionCalled

	return nil
}

func (m *mockCatalog) UUIDMap() catalog.UUIDMap {
	if len(m.uuidMaps) > 0 {
		idx := m.uuidMapCalls
		if idx >= len(m.uuidMaps) {
			idx = len(m.uuidMaps) - 1
		}
		m.uuidMapCalls++

		return m.uuidMaps[idx]
	}

	return catalog.UUIDMap{}
}

func (m *mockCatalog) CollectionUUID(_, _ string) (*bson.Binary, bool) {
	return m.collectionUUIDResult, m.collectionUUIDExists
}

func (m *mockCatalog) CollisionResolution() catalog.CollisionResolution {
	return cmp.Or(m.resolution, catalog.CollisionDropCollections)
}

func (m *mockCatalog) ClaimedDatabases() map[string]struct{} {
	return maps.Clone(m.recorded)
}

// UseDatabases models the catalog's joint first use: the mapping collision of
// dbs first, then a check for each database it has not claimed, in order.
func (m *mockCatalog) UseDatabases(_ context.Context, dbs ...string) error {
	m.mappingChecks = append(m.mappingChecks, slices.Clone(dbs))

	if m.onUseDatabases != nil {
		m.onUseDatabases()
	}

	if m.mappingCollisionErr != nil {
		return m.mappingCollisionErr
	}

	for _, db := range dbs {
		if _, ok := m.recorded[db]; ok {
			continue
		}

		m.useDatabaseCalls++

		if m.useDatabaseErr != nil && (m.useDatabaseErrFor == "" || m.useDatabaseErrFor == db) {
			return m.useDatabaseErr
		}

		if m.recorded == nil {
			m.recorded = make(map[string]struct{})
		}

		m.recorded[db] = struct{}{}
	}

	return nil
}

func (m *mockCatalog) IsDatabaseClaimed(db string) bool {
	_, ok := m.recorded[db]

	return ok
}

func (m *mockCatalog) ApplySourceDropDatabase(_ context.Context, db string, selected, afterClone, stale bool) error {
	m.sourceDrops = append(m.sourceDrops, sourceDropFacts{db, selected, afterClone, stale})

	return m.sourceDropErr
}

func (m *mockCatalog) DropIndex(_ context.Context, _, _, index string) error {
	m.droppedIndexes = append(m.droppedIndexes, index)

	return m.dropIndexErrs[index]
}

func (m *mockCatalog) CollectionSharded(db, coll string) (bool, bool) {
	sharded, ok := m.held[db+"."+coll]

	return sharded, ok
}

func (m *mockCatalog) Rename(_ context.Context, _, _, _, _ string) error {
	m.renameCalls++

	return nil
}

func (m *mockCatalog) TargetNamespaceStates(
	_ context.Context, _ string, _ ...string,
) (map[string]mdb.NamespaceState, error) {
	m.stateReads++

	return map[string]mdb.NamespaceState{}, nil
}

func (m *mockCatalog) ReconcileRename(_ context.Context, _, _, _, _ string) error { return nil }

func (m *mockCatalog) CollectionClaimed(_, _ string) bool { return false }

func (m *mockCatalog) CollectionAddedAt(_, _ string) bson.Timestamp { return m.addedAt }

// ClaimCollection logs a line through the context's logger, as the catalog
// does when it creates the collection.
func (m *mockCatalog) ClaimCollection(ctx context.Context, ns catalog.Namespace, _ bool) error {
	log.Ctx(ctx).Infof("Created collection %q for its first write", ns)

	return nil
}

func (m *mockCatalog) ModifyIndex(_ context.Context, _, _ string, mods *catalog.ModifyIndexOption) {
	m.indexChanges = append(m.indexChanges, mods)
}

func (m *mockCatalog) ModifyCappedCollection(_ context.Context, _, _ string, _, _ *int64) error {
	return m.modifyCappedErr
}

func (m *mockCatalog) ModifyView(_ context.Context, _, _, _ string, _ any) error {
	return nil
}

func (m *mockCatalog) ModifyChangeStreamPreAndPostImages(_ context.Context, _, _ string, _ bool) error {
	return nil
}

func (m *mockCatalog) ModifyValidation(
	_ context.Context, _, _ string,
	_ *bson.Raw, _, _ *string,
) error {
	m.modifyValidationCalls++

	return nil
}

func TestDispatch_Invalidate(t *testing.T) {
	t.Parallel()

	change := &ChangeEvent{
		OperationType: Invalidate,
		ClusterTime:   bson.Timestamp{T: 123, I: 1},
	}

	tests := []struct {
		name              string
		sourceIsSharded   bool
		sourceVer         mdb.ServerVersion
		expectInvalidate  bool
		expectFailed      bool
		expectCheckpoint  bool
		expectEventsApply int64
	}{
		{
			name:              "skip_on_expected_movePrimary_invalidate_pre8_mongos",
			sourceIsSharded:   true,
			sourceVer:         mdb.ServerVersion{7, 0, 0, 0},
			expectInvalidate:  true,
			expectCheckpoint:  true,
			expectEventsApply: 1,
		},
		{
			name:            "fail_closed_no_expected_movePrimary_invalidate_pre8_mongos",
			sourceIsSharded: true,
			sourceVer:       mdb.ServerVersion{7, 0, 0, 0},
			expectFailed:    true,
		},
		{
			name:             "recoverable_8x_with_expected_movePrimary_invalidate_mongos",
			sourceIsSharded:  true,
			sourceVer:        mdb.ServerVersion{8, 0, 0, 0},
			expectInvalidate: true,
		},
		{
			name:            "fail_closed_no_expected_movePrimary_invalidate_8x_mongos",
			sourceIsSharded: true,
			sourceVer:       mdb.ServerVersion{8, 0, 0, 0},
			expectFailed:    true,
		},
		{
			name:             "fail_closed_rs_source",
			sourceVer:        mdb.ServerVersion{7, 0, 0, 0},
			expectInvalidate: true,
			expectFailed:     true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			pool := &mockPool{}
			r := newInvalidateTestRepl(tt.sourceIsSharded, tt.sourceVer)
			if tt.expectInvalidate {
				r.armExpectedMovePrimaryInvalidate()
			}

			_ = r.handleInvalidate(t.Context(), change, pool)

			assert.True(t, pool.barrierCalled)
			assert.True(t, pool.releaseCalled)
			if tt.expectFailed {
				require.Error(t, r.err)

				return
			}

			require.NoError(t, r.err)
			if tt.expectCheckpoint {
				assert.Equal(t, change.ClusterTime, r.resumePoint)
			} else {
				assert.Equal(t, bson.Timestamp{}, r.resumePoint)
			}

			assert.Equal(t, tt.expectEventsApply, r.eventsApplied)
		})
	}
}

func TestDispatch_Invalidate_CallOrdering(t *testing.T) {
	t.Parallel()

	pool := &mockPool{}
	r := newInvalidateTestRepl(true, mdb.ServerVersion{7, 0, 0, 0})
	r.armExpectedMovePrimaryInvalidate()
	pool.onRelease = func() {
		assert.False(t, r.expectMovePrimaryInvalidate)
	}

	change := &ChangeEvent{
		OperationType: Invalidate,
		ClusterTime:   bson.Timestamp{T: 123, I: 1},
	}

	_ = r.handleInvalidate(t.Context(), change, pool)

	assert.Equal(t, []string{"Barrier", "ReleaseBarrier"}, pool.callOrder)
	require.NoError(t, r.err)
}

var errAbandonedBulk = errors.New("bulk abandoned by cancellation")

// TestDispatch_Invalidate_BarrierError pins that a barrier over bulks a
// canceled execution abandoned (the end of a tenure) does not fail the
// migration, so the execution settles at its inclusive resume point, while
// the same error on a live execution still does.
func TestDispatch_Invalidate_BarrierError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		canceled     bool
		expectFailed bool
	}{
		{name: "live_run_fails", expectFailed: true},
		{name: "canceled_run_is_not_a_failure", canceled: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			if tt.canceled {
				cancel()
			}

			pool := &mockPool{barrierErr: errAbandonedBulk}
			r := newInvalidateTestRepl(false, mdb.ServerVersion{7, 0, 0, 0})

			err := r.handleInvalidate(ctx, &ChangeEvent{OperationType: Invalidate}, pool)

			require.ErrorIs(t, err, errAbandonedBulk)
			assert.True(t, pool.releaseCalled)

			if tt.expectFailed {
				require.ErrorIs(t, r.err, errAbandonedBulk)

				return
			}

			require.NoError(t, r.err)
		})
	}
}

func TestApplyCreateDDLChange(t *testing.T) {
	t.Parallel()

	eventUUID := &bson.Binary{Subtype: 4, Data: []byte("0123456789abcdef")}
	differentUUID := &bson.Binary{Subtype: 4, Data: []byte("fedcba9876543210")}
	ns := catalog.Namespace{Database: "testdb", Collection: "testcoll"}

	tests := []struct {
		name              string
		catalogUUID       *bson.Binary
		catalogUUIDExists bool
		eventUUID         *bson.Binary
		createEvent       CreateEvent
		expectDrop        bool
		expectCreate      bool
		expectSetUUID     bool
		sourceIsSharded   bool
		sourceVer         mdb.ServerVersion
		expectInvalidate  bool
	}{
		{
			name:              "same UUID replay on pre8 mongos arms expected invalidate and noops",
			catalogUUID:       eventUUID,
			catalogUUIDExists: true,
			eventUUID:         eventUUID,
			sourceIsSharded:   true,
			sourceVer:         mdb.ServerVersion{7, 0, 0, 0},
			expectInvalidate:  true,
		},
		{
			name:              "different UUID phantom create updates catalog and arms expected invalidate",
			catalogUUID:       differentUUID,
			catalogUUIDExists: true,
			eventUUID:         eventUUID,
			expectSetUUID:     true,
			sourceIsSharded:   true,
			sourceVer:         mdb.ServerVersion{7, 0, 0, 0},
			expectInvalidate:  true,
		},
		{
			name:              "nil event UUID applies real create",
			catalogUUID:       differentUUID,
			catalogUUIDExists: true,
			expectDrop:        true,
			expectCreate:      true,
			expectSetUUID:     true,
		},
		{
			name:              "missing catalog entry applies real create",
			catalogUUIDExists: false,
			eventUUID:         eventUUID,
			expectDrop:        true,
			expectCreate:      true,
			expectSetUUID:     true,
		},
		{
			name:              "nil catalog UUID applies real create",
			catalogUUIDExists: true,
			eventUUID:         eventUUID,
			expectDrop:        true,
			expectCreate:      true,
			expectSetUUID:     true,
		},
		{
			name:              "timeseries create returns without catalog changes",
			catalogUUIDExists: false,
			eventUUID:         eventUUID,
			createEvent: CreateEvent{
				OperationDescription: catalog.CreateCollectionOptions{ViewOn: catalog.TimeseriesPrefix + "testcoll"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cat := &mockCatalog{
				collectionUUIDResult: tt.catalogUUID,
				collectionUUIDExists: tt.catalogUUIDExists,
			}
			r := &Repl{catalog: cat}
			r.sourceIsSharded = tt.sourceIsSharded
			r.sourceVer = tt.sourceVer

			change := &ChangeEvent{
				OperationType:  Create,
				Namespace:      ns,
				CollectionUUID: tt.eventUUID,
				Event:          tt.createEvent,
			}

			err := r.applyDDLChange(context.Background(), change, nil)
			require.NoError(t, err)

			assert.Equal(t, tt.expectDrop, cat.dropCollectionCalled)
			assert.Equal(t, tt.expectCreate, cat.createCollectionCalled)
			assert.Equal(t, tt.expectSetUUID, cat.setCollectionUUIDCalled)
			if tt.expectDrop {
				assert.Equal(t, ns.Database, cat.dropCollectionDB)
				assert.Equal(t, ns.Collection, cat.dropCollectionColl)
			}
			if tt.expectSetUUID {
				assert.Equal(t, ns.Database, cat.setCollectionUUIDDB)
				assert.Equal(t, ns.Collection, cat.setCollectionUUIDColl)
				assert.Equal(t, tt.eventUUID, cat.setCollectionUUIDValue)
			}

			assert.Equal(t, tt.expectInvalidate, r.expectMovePrimaryInvalidate)
		})
	}
}

func TestApplyDropDDLChange(t *testing.T) {
	t.Parallel()

	eventUUID := &bson.Binary{Subtype: 4, Data: []byte("0123456789abcdef")}
	differentUUID := &bson.Binary{Subtype: 4, Data: []byte("fedcba9876543210")}
	ns := catalog.Namespace{Database: "testdb", Collection: "testcoll"}

	tests := []struct {
		name              string
		catalogUUID       *bson.Binary
		catalogUUIDExists bool
		eventUUID         *bson.Binary
		expectDrop        bool
	}{
		{
			name:              "missing catalog entry applies real drop",
			catalogUUIDExists: false,
			eventUUID:         eventUUID,
			expectDrop:        true,
		},
		{
			name:              "UUID mismatch suppresses phantom drop",
			catalogUUID:       differentUUID,
			catalogUUIDExists: true,
			eventUUID:         eventUUID,
		},
		{
			name:              "UUID match applies drop",
			catalogUUID:       eventUUID,
			catalogUUIDExists: true,
			eventUUID:         eventUUID,
			expectDrop:        true,
		},
		{
			name:              "nil UUIDs apply drop through default branch",
			catalogUUIDExists: true,
			expectDrop:        true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cat := &mockCatalog{
				collectionUUIDResult: tt.catalogUUID,
				collectionUUIDExists: tt.catalogUUIDExists,
			}
			r := &Repl{catalog: cat}

			change := &ChangeEvent{
				OperationType:  Drop,
				Namespace:      ns,
				CollectionUUID: tt.eventUUID,
				Event:          DropEvent{},
			}

			err := r.applyDDLChange(context.Background(), change, nil)
			require.NoError(t, err)

			assert.Equal(t, tt.expectDrop, cat.dropCollectionCalled)
			if tt.expectDrop {
				assert.Equal(t, ns.Database, cat.dropCollectionDB)
				assert.Equal(t, ns.Collection, cat.dropCollectionColl)
			}
		})
	}
}

func TestApplyDropIndexesDDLChange(t *testing.T) {
	t.Parallel()

	ns := catalog.Namespace{Database: "testdb", Collection: "testcoll"}

	tests := []struct {
		name        string
		indexes     []string
		errs        map[string]error
		wantErr     error
		wantDropped []string
	}{
		{
			name:    "drops every index",
			indexes: []string{"a_1", "b_1"},
		},
		{
			name:        "failure before a successful drop is returned",
			indexes:     []string{"a_1", "b_1"},
			errs:        map[string]error{"a_1": errDropIndex},
			wantErr:     errDropIndex,
			wantDropped: []string{"a_1"},
		},
		{
			name:        "failure of the last drop is returned",
			indexes:     []string{"a_1", "b_1"},
			errs:        map[string]error{"b_1": errDropIndex},
			wantErr:     errDropIndex,
			wantDropped: []string{"a_1", "b_1"},
		},
		{
			name:    "index not found is skipped",
			indexes: []string{"a_1"},
			errs:    map[string]error{"a_1": mongo.CommandError{Code: 27, Name: "IndexNotFound"}},
		},
		{
			name:    "namespace not found is skipped",
			indexes: []string{"a_1"},
			errs:    map[string]error{"a_1": mongo.CommandError{Code: 26, Name: "NamespaceNotFound"}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var event DropIndexesEvent
			for _, name := range tt.indexes {
				event.OperationDescription.Indexes = append(event.OperationDescription.Indexes,
					struct {
						Name string `bson:"name"`
					}{Name: name})
			}

			cat := &mockCatalog{dropIndexErrs: tt.errs}
			r := &Repl{catalog: cat}

			change := &ChangeEvent{
				OperationType: DropIndexes,
				Namespace:     ns,
				Event:         event,
			}

			err := r.applyDDLChange(t.Context(), change, nil)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Equal(t, tt.wantDropped, cat.droppedIndexes)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.indexes, cat.droppedIndexes)
		})
	}
}

func TestIsChangeStreamUnrecoverable(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		err      error
		expected bool
	}{
		{"ChangeStreamHistoryLost", mongo.CommandError{Code: 0, Name: "ChangeStreamHistoryLost"}, true},
		{"CappedPositionLost", mongo.CommandError{Code: 0, Name: "CappedPositionLost"}, true},
		{"ChangeStreamFatalError", mongo.CommandError{Code: 280, Name: "ChangeStreamFatalError"}, true},
		{"InvalidResumeToken", mongo.CommandError{Code: 260, Name: "InvalidResumeToken"}, true},
		{
			"InvalidResumeToken on an invalidate",
			reopenAfterInvalidateError{msg: "resumeAfter from an invalidate"},
			false,
		},
		{"ShutdownInProgress", mongo.CommandError{Code: 91, Name: "ShutdownInProgress"}, false},
		{"generic error", errors.New("something broke"), false},
		{"context canceled", context.Canceled, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.expected, isChangeStreamUnrecoverable(tt.err))
		})
	}
}

func TestChangeStreamInvalidateError(t *testing.T) {
	t.Parallel()

	token := bson.Raw{0x05, 0x00, 0x00, 0x00, 0x00}
	err := changeStreamInvalidateError{
		invalidEventID: token,
		clusterTime:    bson.Timestamp{T: 123, I: 1},
	}

	var target changeStreamInvalidateError
	require.ErrorAs(t, err, &target)
	assert.Equal(t, token, target.invalidEventID)
	assert.Equal(t, bson.Timestamp{T: 123, I: 1}, target.clusterTime)
}

func TestChangeStreamCursorErrorPrefersInvalidateError(t *testing.T) {
	t.Parallel()

	token := bson.Raw{0x05, 0x00, 0x00, 0x00, 0x00}
	invalidateErr := &changeStreamInvalidateError{
		invalidEventID: token,
		clusterTime:    bson.Timestamp{T: 123, I: 1},
	}
	cursorErr := errCursorClosedByMongos

	err := isChangeStreamTerminationError(invalidateErr, cursorErr, 0)

	var target changeStreamInvalidateError
	require.ErrorAs(t, err, &target)
	assert.Equal(t, token, target.invalidEventID)
	assert.Equal(t, bson.Timestamp{T: 123, I: 1}, target.clusterTime)
	assert.NotContains(t, err.Error(), "cursor")
}

func TestAdvanceCheckpoint(t *testing.T) {
	t.Parallel()

	for _, tt := range advanceCases() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			r := &Repl{lastReplicatedTime: tt.current, resumePoint: tt.current}
			r.lock.Lock()
			r.advanceCheckpoint(tt.input)
			r.lock.Unlock()
			assert.Equal(t, tt.expected, r.lastReplicatedTime)
			assert.Equal(t, tt.expected, r.resumePoint)
		})
	}
}

func TestIsReplay(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		checkpoint bson.Timestamp
		changeTime bson.Timestamp
		want       bool
	}{
		{"zero checkpoint", bson.Timestamp{}, bson.Timestamp{T: 99, I: 9}, false},
		{"event before checkpoint", bson.Timestamp{T: 100, I: 10}, bson.Timestamp{T: 100, I: 9}, true},
		{"event equal checkpoint", bson.Timestamp{T: 100, I: 10}, bson.Timestamp{T: 100, I: 10}, false},
		{"event after checkpoint", bson.Timestamp{T: 100, I: 10}, bson.Timestamp{T: 100, I: 11}, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			r := &Repl{resumePoint: tt.checkpoint}
			change := &ChangeEvent{ClusterTime: tt.changeTime}

			assert.Equal(t, tt.want, r.isReplay(change))
		})
	}
}

func TestShouldSkipReplay(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		sourceIsSharded bool
		checkpoint      bson.Timestamp
		changeTime      bson.Timestamp
		want            bool
	}{
		{"replica set source skips old event", false, bson.Timestamp{T: 100, I: 10}, bson.Timestamp{T: 100, I: 9}, true},
		{"replica set keeps event at checkpoint", false, bson.Timestamp{T: 100, I: 10}, bson.Timestamp{T: 100, I: 10}, false},
		{"mongos source skips old event", true, bson.Timestamp{T: 100, I: 10}, bson.Timestamp{T: 100, I: 9}, true},
		{"mongos source keeps new event", true, bson.Timestamp{T: 100, I: 10}, bson.Timestamp{T: 100, I: 11}, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			r := &Repl{sourceIsSharded: tt.sourceIsSharded, resumePoint: tt.checkpoint}
			change := &ChangeEvent{ClusterTime: tt.changeTime}

			assert.Equal(t, tt.want, r.shouldSkipReplay(change))
		})
	}
}

func TestAdvanceReportedOpTime(t *testing.T) {
	t.Parallel()

	fixedCheckpoint := bson.Timestamp{T: 42, I: 42}

	for _, tt := range advanceCases() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			r := &Repl{lastReplicatedTime: tt.current, resumePoint: fixedCheckpoint}
			r.lock.Lock()
			r.advanceLastReplicatedTime(tt.input)
			r.lock.Unlock()
			assert.Equal(t, tt.expected, r.lastReplicatedTime)
			assert.Equal(t, fixedCheckpoint, r.resumePoint,
				"advanceLastReplicatedTime must not advance resumePoint")
		})
	}
}

func TestAlignCappedSize(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		input    int64
		expected int64
	}{
		{"non-aligned rounds up", 3333, 3584},
		{"already aligned is unchanged", 3584, 3584},
		{"zero stays zero", 0, 0},
		{"256 stays 256", 256, 256},
		{"257 rounds to 512", 257, 512},
		{"1 rounds to 256", 1, 256},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.expected, alignCappedSize(tt.input))
		})
	}
}

func TestSourceIsPre8AndMongos(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		mongos bool
		ver    mdb.ServerVersion
		want   bool
	}{
		{"mongos 6.0 is pre-8", true, mdb.ServerVersion{6, 0, 0, 0}, true},
		{"mongos 7.0 is pre-8", true, mdb.ServerVersion{7, 0, 0, 0}, true},
		{"mongos 8.0 is not pre-8", true, mdb.ServerVersion{8, 0, 0, 0}, false},
		{"replica set 6.0 is not mongos", false, mdb.ServerVersion{6, 0, 0, 0}, false},
		{"replica set 8.0 is not mongos", false, mdb.ServerVersion{8, 0, 0, 0}, false},
		{"mongos zero version treated as pre-8", true, mdb.ServerVersion{}, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			r := &Repl{sourceIsSharded: tt.mongos, sourceVer: tt.ver}
			assert.Equal(t, tt.want, r.sourceIsPre8AndMongos())
		})
	}
}

func TestParseChangeEvent_Invalidate(t *testing.T) {
	t.Parallel()

	data, err := bson.Marshal(bson.D{{Key: "operationType", Value: "invalidate"}})
	require.NoError(t, err)

	var change ChangeEvent
	err = parseChangeEvent(data, &change)
	require.NoError(t, err)

	assert.Equal(t, Invalidate, change.OperationType)
	_, ok := change.Event.(InvalidateEvent)
	assert.True(t, ok)
}

func TestApplyDDLChange_ShardCollection_SkipsOnRSTarget(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		targetIsSharded bool
		wantCalled      bool
	}{
		{name: "sharded target replays", targetIsSharded: true, wantCalled: true},
		{name: "RS target skips", targetIsSharded: false, wantCalled: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cat := &mockCatalog{}
			r := &Repl{
				catalog:         cat,
				targetIsSharded: tt.targetIsSharded,
			}

			change := &ChangeEvent{
				OperationType: ShardCollection,
				Namespace:     catalog.Namespace{Database: "db", Collection: "coll"},
				Event: ShardCollectionEvent{
					OperationDescription: shardCollectionOpDesc{
						ShardKey: bson.D{{Key: "x", Value: 1}},
					},
				},
			}

			err := r.applyDDLChange(t.Context(), change, nil)
			require.NoError(t, err)
			assert.Equal(t, tt.wantCalled, cat.shardCollectionCalled)
			assert.Equal(t, tt.wantCalled, cat.retriedBeforeSharding)
		})
	}
}

// A collMod refused with InvalidOptions says that the collection has changed its
// type since. A shardCollection refused with it leaves the collection unsharded.
func TestApplyDDLChange_InvalidOptions(t *testing.T) {
	t.Parallel()

	invalidOptions := mongo.CommandError{Code: 72, Name: "InvalidOptions", Message: "refused"}
	ns := catalog.Namespace{Database: "db", Collection: "coll"}
	size := int64(4096)

	shard := &ChangeEvent{OperationType: ShardCollection, Namespace: ns, Event: ShardCollectionEvent{
		OperationDescription: shardCollectionOpDesc{ShardKey: bson.D{{Key: "x", Value: 1}}},
	}}
	modify := &ChangeEvent{OperationType: Modify, Namespace: ns, Event: ModifyEvent{
		OperationDescription: modifyOpDesc{CappedSize: &size},
	}}

	tests := []struct {
		name    string
		change  *ChangeEvent
		cat     *mockCatalog
		wantErr bool
	}{
		{name: "collMod", change: modify, cat: &mockCatalog{modifyCappedErr: invalidOptions}},
		{name: "shardCollection", change: shard, cat: &mockCatalog{shardCollectionErr: invalidOptions}, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			r := &Repl{catalog: tt.cat, targetIsSharded: true}

			err := r.applyDDLChange(t.Context(), tt.change, nil)
			if !tt.wantErr {
				require.NoError(t, err)

				return
			}

			require.True(t, mdb.IsInvalidOptions(err), "got: %v", err)
			assert.ErrorContains(t, err, string(tt.change.OperationType))
		})
	}
}

func TestOptionsApplyDefaults_ChangeStreamBatchSize(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		size int
		want int
	}{
		{"unset", 0, config.ChangeStreamBatchSize},
		{"negative", -1, config.ChangeStreamBatchSize},
		{"set", 5, 5},
		{"largest the driver takes", math.MaxInt32, math.MaxInt32},
		{"too large", math.MaxInt32 + 1, math.MaxInt32},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			opts := &Options{ChangeStreamBatchSize: tt.size}
			opts.applyDefaults()
			assert.Equal(t, tt.want, opts.ChangeStreamBatchSize)
		})
	}
}

func newInvalidateTestRepl(sourceIsSharded bool, sourceVer mdb.ServerVersion) *Repl {
	doneCh := make(chan struct{})
	close(doneCh)

	return &Repl{
		catalog:         &mockCatalog{},
		sourceIsSharded: sourceIsSharded,
		sourceVer:       sourceVer,
		pauseCh:         make(chan struct{}, 1),
		doneCh:          doneCh,
	}
}

func advanceCases() []struct {
	name     string
	current  bson.Timestamp
	input    bson.Timestamp
	expected bson.Timestamp
} {
	return []struct {
		name     string
		current  bson.Timestamp
		input    bson.Timestamp
		expected bson.Timestamp
	}{
		{
			name:     "lower timestamp",
			current:  bson.Timestamp{T: 100, I: 10},
			input:    bson.Timestamp{T: 99, I: 5},
			expected: bson.Timestamp{T: 100, I: 10},
		},
		{
			name:     "equal timestamp",
			current:  bson.Timestamp{T: 100, I: 10},
			input:    bson.Timestamp{T: 100, I: 10},
			expected: bson.Timestamp{T: 100, I: 10},
		},
		{
			name:     "higher timestamp",
			current:  bson.Timestamp{T: 100, I: 10},
			input:    bson.Timestamp{T: 101, I: 1},
			expected: bson.Timestamp{T: 101, I: 1},
		},
		{
			name:     "same T lower I",
			current:  bson.Timestamp{T: 100, I: 10},
			input:    bson.Timestamp{T: 100, I: 8},
			expected: bson.Timestamp{T: 100, I: 10},
		},
		{
			name:     "same T higher I",
			current:  bson.Timestamp{T: 100, I: 10},
			input:    bson.Timestamp{T: 100, I: 15},
			expected: bson.Timestamp{T: 100, I: 15},
		},
		{
			name:     "zero current",
			current:  bson.Timestamp{T: 0, I: 0},
			input:    bson.Timestamp{T: 50, I: 1},
			expected: bson.Timestamp{T: 50, I: 1},
		},
	}
}
