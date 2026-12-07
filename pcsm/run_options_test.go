package pcsm //nolint:testpackage // Verifies checkpoint and reconstructed component state.

import (
	"bytes"
	"reflect"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"

	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/pcsm/clone"
	"github.com/percona/percona-clustersync-mongodb/pcsm/repl"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

// componentOptions returns the options held by a reconstructed clone or repl,
// without adding production getters solely for tests.
func componentOptions(t *testing.T, component any) reflect.Value {
	t.Helper()

	f := reflect.ValueOf(component).Elem().FieldByName("options")
	require.True(t, f.IsValid(), "%T has no options field", component)

	return f.Elem()
}

// A restore keeps the tuning and pauseOnInitialSync the run was started with.
func TestRecoverRunOptions(t *testing.T) {
	t.Parallel()

	data, err := bson.Marshal(bson.D{
		{"state", StatePaused},
		{"options", bson.D{
			{"pauseOnInitialSync", true},
			{"clone", bson.D{{"readWorkers", 3}, {"skipPresplit", true}}},
			{"repl", bson.D{
				{"useCollectionBulkWrite", true},
				{"numWorkers", 2},
				{"bulkOpsSize", 100},
				{"workerFlushInterval", int64(250 * time.Millisecond)},
			}},
		}},
	})
	require.NoError(t, err)

	p := New(t.Context(), nil, nil, mdb.ServerVersion{}, false, false)
	require.NoError(t, p.Recover(t.Context(), data))

	assert.True(t, p.pauseOnInitialSync)

	cln := componentOptions(t, p.clone)
	assert.Equal(t, int64(3), cln.FieldByName("ReadWorkers").Int())
	assert.True(t, cln.FieldByName("SkipPresplit").Bool())

	rpl := componentOptions(t, p.repl)
	assert.True(t, rpl.FieldByName("UseCollectionBulkWrite").Bool())
	assert.Equal(t, int64(2), rpl.FieldByName("NumWorkers").Int())
	assert.Equal(t, int64(100), rpl.FieldByName("BulkOpsSize").Int())
	assert.Equal(t, int64(250*time.Millisecond), rpl.FieldByName("WorkerFlushInterval").Int())

	// The next checkpoint carries the same request on.
	data, err = p.Checkpoint(t.Context())
	require.NoError(t, err)
	opts, err := bson.Raw(data).LookupErr("options")
	require.NoError(t, err, "a checkpoint must record the run's options")
	assert.True(t, opts.Document().Lookup("pauseOnInitialSync").Boolean())
	assert.Equal(t, int32(3), opts.Document().Lookup("clone", "readWorkers").Int32())
	assert.Equal(t, int32(2), opts.Document().Lookup("repl", "numWorkers").Int32())
	assert.Equal(t, int32(100), opts.Document().Lookup("repl", "bulkOpsSize").Int32())
}

// A checkpoint written before run options were persisted restores with
// built-in defaults, as before.
func TestRecoverOldCheckpointUsesDefaults(t *testing.T) {
	t.Parallel()

	data, err := bson.Marshal(bson.D{{"state", StatePaused}})
	require.NoError(t, err)

	p := New(t.Context(), nil, nil, mdb.ServerVersion{}, false, false)
	require.NoError(t, p.Recover(t.Context(), data))

	assert.False(t, p.pauseOnInitialSync)
	assert.Equal(t, int64(runtime.NumCPU()), componentOptions(t, p.repl).FieldByName("NumWorkers").Int())
}

// Status reports whether the run pauses once the initial sync completes.
func TestStatusReportsPauseOnInitialSync(t *testing.T) {
	t.Parallel()

	// A failed run's status is complete before the source is queried.
	data, err := bson.Marshal(bson.D{
		{"state", StateFailed},
		{"error", "boom"},
		{"options", bson.D{{"pauseOnInitialSync", true}, {"clone", bson.D{}}, {"repl", bson.D{}}}},
	})
	require.NoError(t, err)

	p := New(t.Context(), nil, nil, mdb.ServerVersion{}, false, false)
	require.NoError(t, p.Recover(t.Context(), data))
	assert.True(t, p.Status(t.Context()).PauseOnInitialSync)
}

// The pause on initial sync happens once. The checkpoint written for the pause
// records it as done: a restored run can find the initial sync incomplete again,
// since ticks don't move the persisted resume checkpoint, and must not pause
// a second time.
func TestPauseOnInitialSyncPausesOnce(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		r := &drainingReplicator{}
		p := &PCSM{
			state: StateRunning, pauseOnInitialSync: true,
			catalog: catalog.NewCatalog(nil, nil, mdb.ServerVersion{}, catalog.CollisionFailDatabases, sel.Resolver{}),
			clone:   finishedLifecycleCloner(), repl: r,
			runDone: make(chan struct{}),
		}
		saved := make(chan []byte, 1)
		p.onStateChanged = func(State) {
			data, err := p.Checkpoint(t.Context())
			if err == nil {
				select {
				case saved <- data:
				default:
				}
			}
		}

		monitorDone := make(chan struct{})
		go func() {
			p.monitorInitialSync(t.Context())
			close(monitorDone)
		}()
		synctest.Wait()
		r.lastOp.Store(2) // the frontier passes the clone's finish
		<-monitorDone
		synctest.Wait()

		cp := bson.Raw(<-saved)
		assert.Equal(t, string(StatePaused), cp.Lookup("state").StringValue())
		_, err := cp.LookupErr("options", "pauseOnInitialSync")
		require.ErrorIs(t, err, bsoncore.ErrElementNotFound, "the checkpoint of the pause must record it as done")
	})
}

// Every tuning option survives the checkpoint. An option added to
// clone.Options or repl.Options must be persisted too, or this fails.
func TestRunOptionsKeepEveryOption(t *testing.T) {
	t.Parallel()

	var cloneIn clone.Options
	var replIn repl.Options
	fillNonZero(t, reflect.ValueOf(&cloneIn).Elem())
	fillNonZero(t, reflect.ValueOf(&replIn).Elem())

	data, err := bson.Marshal(newRunOptions(true, &cloneIn, &replIn))
	require.NoError(t, err)
	var out runOptions
	require.NoError(t, bson.Unmarshal(data, &out))

	assert.True(t, out.PauseOnInitialSync)
	assert.Equal(t, cloneIn, out.cloneOptions())
	assert.Equal(t, replIn, out.replOptions())
}

// A run's settings keep the checkpoint layout earlier binaries write and
// read. layout is what Start wrote before the settings were one value, for a
// request that sets every one of them.
func TestCheckpointLayoutOfRunSettings(t *testing.T) {
	t.Parallel()

	opts := &StartOptions{
		TargetWriteConcern:    "0002",
		PauseOnInitialSync:    true,
		IncludeNamespaces:     []string{"db1.*", "db2.coll"},
		ExcludeNamespaces:     []string{"db1.excluded"},
		NamespaceMapping:      map[string]string{"db2": "dst2", "db1": "dst1"},
		NSCollisionResolution: catalog.CollisionDropCollections,
		Clone: clone.Options{
			Parallelism: 2, ReadWorkers: 3, InsertWorkers: 4, SegmentSizeBytes: 1 << 20,
			ReadBatchSizeBytes: 1 << 16, SkipPresplit: true,
		},
		Repl: repl.Options{
			UseCollectionBulkWrite: true, NumWorkers: 2, ChangeStreamBatchSize: 5, EventQueueSize: 6,
			WorkerQueueSize: 7, BulkOpsSize: 100, WorkerFlushInterval: 250 * time.Millisecond,
			WorkerBulkQueueSize: 9,
		},
	}
	layout := func(t *testing.T, state State) []byte {
		t.Helper()

		data, err := bson.Marshal(bson.D{
			{"targetWriteConcern", "2"},
			{"nsInclude", bson.A{"db1.*", "db2.coll"}},
			{"nsExclude", bson.A{"db1.excluded"}},
			{"nsMapping", bson.D{{"db1", "dst1"}, {"db2", "dst2"}}},
			{"nsCollisionResolution", "dropColls"},
			{"options", bson.D{
				{"pauseOnInitialSync", true},
				{"clone", bson.D{
					{"parallelism", int32(2)},
					{"readWorkers", int32(3)},
					{"insertWorkers", int32(4)},
					{"segmentSizeBytes", int64(1 << 20)},
					{"readBatchSizeBytes", int32(1 << 16)},
					{"skipPresplit", true},
				}},
				{"repl", bson.D{
					{"useCollectionBulkWrite", true},
					{"numWorkers", int32(2)},
					{"changeStreamBatchSize", int32(5)},
					{"eventQueueSize", int32(6)},
					{"workerQueueSize", int32(7)},
					{"bulkOpsSize", int32(100)},
					{"workerFlushInterval", int64(250 * time.Millisecond)},
					{"workerBulkQueueSize", int32(9)},
				}},
			}},
			{"state", state},
		})
		require.NoError(t, err)

		return data
	}

	t.Run("start", func(t *testing.T) {
		t.Parallel()

		requireSameBSON(t, layout(t, StateRunning), startCheckpoint(t, opts))
	})

	t.Run("restore", func(t *testing.T) {
		t.Parallel()

		data := layout(t, StatePaused)
		p := New(t.Context(), nil, nil, mdb.ServerVersion{}, false, false)
		require.NoError(t, p.Recover(t.Context(), data))

		// A setting added to runSettings needs a value in layout.
		settings := reflect.ValueOf(p.settings)
		for i := range settings.NumField() {
			assert.False(t, settings.Field(i).IsZero(), "layout sets no %s", settings.Type().Field(i).Name)
		}
		// The resolver alone holds the mapping.
		assert.Equal(t, map[string]string{"db1": "dst1", "db2": "dst2"}, p.settings.resolver.Mapping())

		got, err := p.Checkpoint(t.Context())
		require.NoError(t, err)
		requireSameBSON(t, data, got)
	})
}

func requireSameBSON(t *testing.T, want, got []byte) {
	t.Helper()

	if bytes.Equal(want, got) {
		return
	}

	canonical := func(data []byte) string {
		j, err := bson.MarshalExtJSON(bson.Raw(data), true, false)
		require.NoError(t, err)

		return string(j)
	}
	require.Failf(t, "different BSON", "want %s\ngot  %s", canonical(want), canonical(got))
}

// fillNonZero sets every field but WriteConcern, which the checkpoint stores
// on its own, to a distinct non-zero value.
func fillNonZero(t *testing.T, v reflect.Value) {
	t.Helper()

	for i := range v.NumField() {
		f, name := v.Field(i), v.Type().Field(i).Name
		switch {
		case name == "WriteConcern":
		case f.Kind() == reflect.Bool:
			f.SetBool(true)
		case f.CanInt():
			f.SetInt(int64(i + 1))
		default:
			t.Fatalf("no test value for %s.%s (%s)", v.Type(), name, f.Kind())
		}
	}
}

// Auto tuning stays auto in the checkpoint: the instance that restores the run
// resolves it for its own host instead of inheriting another host's NumCPU.
func TestCheckpointKeepsAutoTuning(t *testing.T) {
	t.Parallel()

	data, err := bson.Marshal(bson.D{
		{"state", StatePaused},
		{"options", bson.D{{"clone", bson.D{}}, {"repl", bson.D{}}}},
	})
	require.NoError(t, err)

	p := New(t.Context(), nil, nil, mdb.ServerVersion{}, false, false)
	require.NoError(t, p.Recover(t.Context(), data))
	assert.False(t, p.pauseOnInitialSync)
	assert.Equal(t, int64(runtime.NumCPU()), componentOptions(t, p.repl).FieldByName("NumWorkers").Int())

	data, err = p.Checkpoint(t.Context())
	require.NoError(t, err)
	raw := bson.Raw(data)
	_, err = raw.LookupErr("options", "repl")
	require.NoError(t, err, "a checkpoint must record the run's options, even when all are auto")
	_, err = raw.LookupErr("options", "repl", "numWorkers")
	require.ErrorIs(t, err, bsoncore.ErrElementNotFound, "auto workers must not be pinned to this host's NumCPU")
}
