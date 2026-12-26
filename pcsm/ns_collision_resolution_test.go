package pcsm //nolint:testpackage // Verifies checkpoint and reconstructed component state.

import (
	"context"
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
)

func TestStartStoresNSCollisionResolution(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name string
		opts *StartOptions
		want catalog.CollisionResolution
	}{
		{"nil options", nil, catalog.CollisionFailDatabases},
		{"omitted", &StartOptions{}, catalog.CollisionFailDatabases},
		{
			"failDbs", &StartOptions{NSCollisionResolution: catalog.CollisionFailDatabases},
			catalog.CollisionFailDatabases,
		},
		{
			"dropDbs", &StartOptions{NSCollisionResolution: catalog.CollisionDropDatabases},
			catalog.CollisionDropDatabases,
		},
		{
			"dropColls", &StartOptions{NSCollisionResolution: catalog.CollisionDropCollections},
			catalog.CollisionDropCollections,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stored, err := startCheckpoint(t, tt.opts).LookupErr("nsCollisionResolution")
			require.NoError(t, err, "every migration stores its collision resolution")
			assert.Equal(t, string(tt.want), stored.StringValue())
		})
	}
}

func TestRecoverNSCollisionResolution(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name   string
		stored catalog.CollisionResolution
		want   catalog.CollisionResolution
	}{
		{"absent reads as failDbs", "", catalog.CollisionFailDatabases},
		{"failDbs", catalog.CollisionFailDatabases, catalog.CollisionFailDatabases},
		{"dropDbs", catalog.CollisionDropDatabases, catalog.CollisionDropDatabases},
		{"dropColls", catalog.CollisionDropCollections, catalog.CollisionDropCollections},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			data, err := bson.Marshal(checkpoint{State: StatePaused, NSCollisionResolution: tt.stored})
			require.NoError(t, err)
			p := New(t.Context(), nil, nil, mdb.ServerVersion{}, false, false)
			require.NoError(t, p.Recover(t.Context(), data))

			assert.Equal(t, tt.want, p.settings.nsCollisionResolution)
			assert.Equal(t, tt.want, p.catalog.CollisionResolution(), "the restored catalog applies it")

			data, err = p.Checkpoint(t.Context())
			require.NoError(t, err)
			assert.Equal(t, string(tt.want), bson.Raw(data).Lookup("nsCollisionResolution").StringValue(),
				"the next checkpoint carries it on")
		})
	}
}

func TestStatusReportsNSCollisionResolution(t *testing.T) {
	t.Parallel()

	// A failed migration's status is complete before the source is queried.
	data, err := bson.Marshal(checkpoint{
		State: StateFailed, Error: "boom", NSCollisionResolution: catalog.CollisionDropDatabases,
	})
	require.NoError(t, err)

	p := New(t.Context(), nil, nil, mdb.ServerVersion{}, false, false)
	require.NoError(t, p.Recover(t.Context(), data))
	assert.Equal(t, catalog.CollisionDropDatabases, p.Status(t.Context()).NSCollisionResolution)
}

func TestInvalidNSCollisionResolutionPreservesPipeline(t *testing.T) {
	t.Parallel()

	for _, recoverCheckpoint := range []bool{false, true} {
		t.Run(map[bool]string{false: "start", true: "recover"}[recoverCheckpoint], func(t *testing.T) {
			t.Parallel()

			cln := &mockCloner{}
			rpl := &mockReplicator{}
			oldErr := errors.New("previous migration error")
			p := &PCSM{
				state: StateFailed, clone: cln, repl: rpl, err: oldErr,
				settings: migrationSettings{nsCollisionResolution: catalog.CollisionDropCollections},
			}

			var err error
			if recoverCheckpoint {
				data, marshalErr := bson.Marshal(checkpoint{State: StatePaused, NSCollisionResolution: "dropAll"})
				require.NoError(t, marshalErr)
				err = p.Recover(t.Context(), data)
			} else {
				err = p.Start(t.Context(), &StartOptions{NSCollisionResolution: "dropAll"})
			}

			require.ErrorContains(t, err, `invalid namespace collision resolution "dropAll"`)
			assert.Equal(t, State(StateFailed), p.state)
			assert.Same(t, cln, p.clone)
			assert.Same(t, rpl, p.repl)
			assert.Same(t, oldErr, p.err)
			assert.Equal(t, catalog.CollisionDropCollections, p.settings.nsCollisionResolution)
		})
	}
}

// A restored migration's catalog has the tenure's writer save the migration
// before the first write into a new target database. Start builds its catalog
// the same way.
func TestRecoverInstallsRecordSaver(t *testing.T) {
	t.Parallel()

	data, err := bson.Marshal(checkpoint{
		State: StatePaused, NSCollisionResolution: catalog.CollisionFailDatabases,
		Catalog: &catalog.Checkpoint{TargetDatabases: map[string]string{"shop": "shop"}},
	})
	require.NoError(t, err)
	p := New(t.Context(), nil, nil, mdb.ServerVersion{}, false, false)
	require.NoError(t, p.Recover(t.Context(), data))

	saver := reflect.ValueOf(p.catalog).Elem().FieldByName("claimSaver")
	require.True(t, saver.IsValid())
	require.False(t, saver.IsNil(), "the restored catalog has no claim saver")

	require.ErrorIs(t, p.saveCheckpoint(t.Context()), errNoCheckpointWriter,
		"without a writer nothing is saved and nothing may wait on the save")

	errWriter := errors.New("writer verdict")
	saves := 0
	p.SetCheckpointSaver(func(context.Context) error {
		saves++

		return errWriter
	})
	require.ErrorIs(t, p.saveCheckpoint(t.Context()), errWriter, "the writer's verdict is returned")
	assert.Equal(t, 1, saves)
}

// A namespace collision found while preparing the clone fails the migration
// with the clone never started, so a fresh start is admitted.
func TestRunFailsBeforeCloneCopyWhenStartFails(t *testing.T) {
	t.Parallel()

	collision := &catalog.TargetDatabaseError{
		Err: catalog.NamespaceCollisionError{Databases: []string{"shop"}},
	}
	cln := &mockCloner{startErr: collision}
	p := New(t.Context(), nil, nil, mdb.ServerVersion{}, false, false)
	p.state = StateRunning
	p.clone = cln
	p.repl = &mockReplicator{}

	p.run(t.Context())

	status := p.Status(t.Context())
	assert.Equal(t, State(StateFailed), status.State)
	require.ErrorContains(t, status.Error, `namespace collision: target database "shop" already exists`)
	assert.Nil(t, cln.lastCtx(), "the clone must not start")

	p.SetTransitionSaver(func(_ context.Context, _ []byte, settle func(bool) error) error {
		return settle(false)
	})
	require.NoError(t, p.Start(t.Context(), nil), "a fresh start is admitted")
}

// A preparation ended by the cancellation of the tenure is not a failure: the
// pipeline is discarded with its tenure.
func TestRunCanceledCloneStartIsNotFailure(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	cln := &mockCloner{startErr: context.Canceled}
	p := New(t.Context(), nil, nil, mdb.ServerVersion{}, false, false)
	p.state = StateRunning
	p.clone = cln
	p.repl = &mockReplicator{}

	p.run(ctx)

	p.lock.Lock()
	defer p.lock.Unlock()
	assert.Equal(t, State(StateRunning), p.state)
	require.NoError(t, p.err)
	assert.Nil(t, cln.lastCtx(), "the clone must not start")
}

// startCheckpoint returns the start checkpoint Start saves for opts. The
// saver reports it unsaved, so nothing is launched.
func startCheckpoint(t *testing.T, opts *StartOptions) bson.Raw {
	t.Helper()

	var saved []byte
	p := New(t.Context(), nil, nil, mdb.ServerVersion{}, false, false)
	p.SetTransitionSaver(func(_ context.Context, data []byte, settle func(bool) error) error {
		saved = data

		return settle(false)
	})
	require.NoError(t, p.Start(t.Context(), opts))
	require.NotNil(t, saved, "start saved no checkpoint")

	return saved
}
