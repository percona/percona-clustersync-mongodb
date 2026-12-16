package repl //nolint:testpackage // Exercises dispatcher failure and resume-point internals.

import (
	"context"
	"fmt"
	"maps"
	"net"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

func TestCollision_TargetDatabaseErrorsKeepResumeFloor(t *testing.T) {
	t.Parallel()

	// The benign DDL error filter matches the first two by name; none of the
	// three is transient. NotWritablePrimary is: it is retried, not failed.
	names := map[int32]string{
		26: "NamespaceNotFound", 215: "DatabaseDropPending", 13: "Unauthorized", 10107: "NotWritablePrimary",
	}

	for code, name := range names {
		transient := code == 10107
		for _, path := range []string{"dml_gate", "ddl_gate", "disown"} {
			t.Run(fmt.Sprintf("%s_%s", path, name), func(t *testing.T) {
				t.Parallel()
				// A transient cause waits out the first retry delay; the
				// execution's context ends inside it, so nothing is applied or
				// failed.
				timeout := 3 * time.Second
				if transient {
					timeout = time.Second
				}
				ctx, cancel := context.WithTimeout(t.Context(), timeout)
				defer cancel()
				cause := mongo.CommandError{Code: code, Name: name, Message: "target command rejected"}
				dbErr := &catalog.TargetDatabaseError{Err: cause}
				cat := &mockCatalog{resolution: catalog.CollisionFailDatabases}
				pool := makeTestPoolLiveWithParent(t, ctx, []bulkWriter{&mockBulkWriter{}},
					func() bulkWriter { return &mockBulkWriter{} })
				before := bson.Timestamp{T: 10}
				eventTS := bson.Timestamp{T: 20}
				r := &Repl{
					catalog: cat, pool: pool, resolver: sel.Resolver{},
					checkpointOpTime: before, lastReplicatedOpTime: before,
					pauseCh: make(chan struct{}), doneCh: make(chan struct{}),
					recordedAt: make(map[string]bson.Timestamp),
				}
				defer close(r.doneCh)
				op := Create
				switch path {
				case "dml_gate":
					cat.useDatabaseErr = dbErr
					require.False(t, r.useDatabase(ctx, "shop", eventTS))
				case "ddl_gate", "disown":
					if path == "disown" {
						op = DropDatabase
						cat.recorded = map[string]struct{}{"shop": {}}
						cat.sourceDropErr = dbErr
					} else {
						cat.dropCollectionErr = dbErr
					}
					raw, err := bson.Marshal(bson.D{
						{Key: "operationType", Value: op},
						{Key: "clusterTime", Value: eventTS},
						{Key: "ns", Value: bson.D{{Key: "db", Value: "shop"}, {Key: "coll", Value: "orders"}}},
					})
					require.NoError(t, err)
					change := &ChangeEvent{RawData: raw}
					require.NoError(t, parseEventHeader(raw, &change.EventHeader))
					require.False(t, r.applyDDL(ctx, change))
				}
				status := r.Status()
				if transient {
					require.NoError(t, status.Err)
				} else {
					require.ErrorIs(t, status.Err, dbErr)
					var got mongo.CommandError
					require.ErrorAs(t, status.Err, &got)
					require.Equal(t, code, got.Code)
				}
				require.Equal(t, before, status.CheckpointOpTime)
				require.False(t, status.CheckpointOpTime.After(eventTS))
				require.Zero(t, status.EventsApplied)
				require.False(t, cat.createCollectionCalled)
				if path == "ddl_gate" {
					require.Equal(t, 1, cat.dropCollectionCalls)
				}
			})
		}
	}
}

// keyNotFoundCollisions are the two collisions of a migration that has a database
// named KeyNotFound. Their text holds the name of a transient server error.
func keyNotFoundCollisions() map[string]error {
	return map[string]error{
		"mapping": &catalog.TargetDatabaseError{Err: catalog.MappingCollisionError{
			Owner: "orders", Claimant: "KeyNotFound", Target: "KeyNotFound",
		}},
		"namespace": &catalog.TargetDatabaseError{Err: catalog.NamespaceCollisionError{
			Databases: []string{"KeyNotFound"},
		}},
	}
}

// A collision is final by its type, whatever its text says. A target failure
// that is transient stays retried inside a TargetDatabaseError.
func TestIsNonTransient_TargetDatabaseError(t *testing.T) {
	t.Parallel()

	for name, collision := range keyNotFoundCollisions() {
		for _, wrapped := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s collision/wrapped=%t", name, wrapped), func(t *testing.T) {
				t.Parallel()

				err := collision
				if wrapped {
					err = errors.Wrap(err, "apply change")
				}

				require.False(t, mdb.IsTransient(err), "the text is no ground for a retry")
				assert.True(t, isNonTransient(err), "a collision must not be retried")
			})
		}
	}

	for _, tt := range []struct {
		name  string
		cause error
	}{
		{"labeled retryable error", mongo.CommandError{Code: 1, Labels: []string{"RetryableWriteError"}}},
		{"stepdown", mongo.CommandError{Code: 10107, Name: "NotWritablePrimary"}},
		{"dial failure", &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}},
		{"authentication key not found", mongo.CommandError{Code: 211, Name: "KeyNotFound", Message: "KeyNotFound"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := &catalog.TargetDatabaseError{Err: errors.Wrap(tt.cause, `check target database "KeyNotFound"`)}

			assert.False(t, isNonTransient(err), "a transient target failure must be retried")
			assert.False(t, isNonTransient(errors.Wrap(err, "apply change")))
		})
	}

	final := &catalog.TargetDatabaseError{Err: mongo.CommandError{Code: 13, Name: "Unauthorized"}}
	assert.True(t, isNonTransient(final))
}

// A gate that returns a collision naming database KeyNotFound fails the migration
// at its first call: the dispatcher's retry loops must not take the name in
// the text for a transient error and call the gate again.
func TestCollision_CollisionNamingKeyNotFoundFailsWithoutRetry(t *testing.T) {
	t.Parallel()

	for name, collision := range keyNotFoundCollisions() {
		for _, path := range []string{"dml_gate", "ddl_gate", "ddl_send"} {
			t.Run(name+"/"+path, func(t *testing.T) {
				t.Parallel()

				// A retried gate waits out this context and fails nothing.
				ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
				defer cancel()

				cat := &mockCatalog{resolution: catalog.CollisionFailDatabases}
				pool := makeTestPoolLiveWithParent(t, ctx, []bulkWriter{&mockBulkWriter{}},
					func() bulkWriter { return &mockBulkWriter{} })
				before := bson.Timestamp{T: 10}
				eventTS := bson.Timestamp{T: 20}
				r := &Repl{
					catalog: cat, pool: pool, resolver: sel.Resolver{},
					checkpointOpTime: before, lastReplicatedOpTime: before,
					pauseCh: make(chan struct{}), doneCh: make(chan struct{}),
					recordedAt: make(map[string]bson.Timestamp),
				}
				defer close(r.doneCh)

				// The collision comes from the dispatcher's own check of the
				// database (dml_gate, ddl_gate) or, in a database the
				// migration already uses, from the catalog command (ddl_send).
				gateCalls := &cat.useDatabaseCalls
				recorded := map[string]struct{}{}

				switch path {
				case "dml_gate":
					cat.useDatabaseErr = collision
					require.False(t, r.useDatabase(ctx, "KeyNotFound", eventTS))
				case "ddl_gate":
					cat.useDatabaseErr = collision
				case "ddl_send":
					gateCalls = &cat.dropCollectionCalls
					cat.dropCollectionErr = collision
					recorded["KeyNotFound"] = struct{}{}
					cat.recorded = maps.Clone(recorded)
					r.recordedAt["KeyNotFound"] = bson.Timestamp{}
				}

				if path != "dml_gate" {
					raw, err := bson.Marshal(bson.D{
						{Key: "operationType", Value: Create},
						{Key: "clusterTime", Value: eventTS},
						{Key: "ns", Value: bson.D{{Key: "db", Value: "KeyNotFound"}, {Key: "coll", Value: "orders"}}},
					})
					require.NoError(t, err)
					change := &ChangeEvent{RawData: raw}
					require.NoError(t, parseEventHeader(raw, &change.EventHeader))
					require.False(t, r.applyDDL(ctx, change))
				}

				require.NoError(t, ctx.Err(), "the gate was retried until the execution's context ended")
				require.Equal(t, 1, *gateCalls, "the gate must be called once")
				status := r.Status()
				require.ErrorIs(t, status.Err, collision)
				require.True(t, catalog.IsCollisionError(status.Err))
				require.Equal(t, before, status.CheckpointOpTime)
				require.Zero(t, status.EventsApplied)
				require.False(t, cat.createCollectionCalled)
				got := map[string]struct{}{}
				maps.Copy(got, cat.recorded)
				require.Equal(t, recorded, got, "the failed check changed the claimed databases")
			})
		}
	}
}

// A failed check of an event's databases keeps its text: a mapping collision
// is the catalog's own under DDL and DML, any other failure of a DDL event
// names the operation. The databases the catalog claimed before the failing
// one get the event's stamp, the failing one none; older stamps stay.
func TestGateDatabases_FailureTextAndStamps(t *testing.T) {
	t.Parallel()

	mapping := &catalog.TargetDatabaseError{
		Err: catalog.MappingCollisionError{Owner: "first", Claimant: "second", Target: "second"},
	}
	occupied := &catalog.TargetDatabaseError{Err: catalog.NamespaceCollisionError{Databases: []string{"second"}}}
	eventTS := bson.Timestamp{T: 20}
	older := map[string]bson.Timestamp{"other": {T: 5}}

	for _, tt := range []struct {
		name       string
		op         string
		mappingErr error
		checkErr   error
		wantErr    string
		wantChecks int
		wantStamps map[string]bson.Timestamp
	}{
		{
			name: "DDL, mapping collision", op: "rename", mappingErr: mapping,
			wantErr:    `mapping collision: source databases "first" and "second" both resolve to target database "second"`,
			wantStamps: older,
		},
		{
			name: "DDL, second database occupied", op: "rename", checkErr: occupied,
			wantErr:    `rename: namespace collision: target database "second" already exists`,
			wantChecks: 2,
			wantStamps: map[string]bson.Timestamp{"other": {T: 5}, "first": eventTS},
		},
		{
			name: "DML, mapping collision", mappingErr: mapping,
			wantErr:    `mapping collision: source databases "first" and "second" both resolve to target database "second"`,
			wantStamps: older,
		},
		{
			name: "DML, second database occupied", checkErr: occupied,
			wantErr:    `namespace collision: target database "second" already exists`,
			wantChecks: 2,
			wantStamps: map[string]bson.Timestamp{"other": {T: 5}, "first": eventTS},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cat := &mockCatalog{
				resolution:          catalog.CollisionFailDatabases,
				recorded:            map[string]struct{}{"other": {}},
				mappingCollisionErr: tt.mappingErr,
				useDatabaseErr:      tt.checkErr,
				useDatabaseErrFor:   "second",
			}
			r := &Repl{
				catalog: cat,
				pauseCh: make(chan struct{}), doneCh: make(chan struct{}),
				recordedAt: maps.Clone(older),
			}
			defer close(r.doneCh)

			require.False(t, r.gateDatabases(t.Context(), eventTS, tt.op, "other", "first", "second"))

			require.EqualError(t, r.Status().Err, tt.wantErr)
			assert.Equal(t, [][]string{{"other", "first", "second"}}, cat.mappingChecks, "one call, not retried")
			assert.Equal(t, tt.wantChecks, cat.useDatabaseCalls, "a claimed database is not checked")
			assert.Equal(t, tt.wantStamps, r.recordedAt)
		})
	}
}

// An execution canceled while its gate is deciding reports nothing from it, a
// mapping collision included: the event is neither saved as pending nor
// passed by the checkpoint. Without the cancellation the same collision fails
// the migration with the catalog's text.
func TestGateDatabases_CanceledRunReportsNoMappingCollision(t *testing.T) {
	t.Parallel()

	resolver, err := sel.NewResolver(nil, nil, map[string]string{"a": "b"})
	require.NoError(t, err)

	const message = `mapping collision: source databases "a" and "b" both resolve to target database "b"`

	for _, path := range []string{"ddl", "dml"} {
		for _, canceled := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/canceled=%t", path, canceled), func(t *testing.T) {
				t.Parallel()

				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()

				cat := &mockCatalog{
					resolution: catalog.CollisionDropDatabases,
					mappingCollisionErr: &catalog.TargetDatabaseError{
						Err: catalog.MappingCollisionError{Owner: "a", Claimant: "b", Target: "b"},
					},
				}
				if canceled {
					// The execution ends right before the catalog answers.
					cat.onUseDatabases = cancel
				}

				pool := makeTestPoolLiveWithParent(t, ctx, []bulkWriter{&mockBulkWriter{}},
					func() bulkWriter { return &mockBulkWriter{} })
				before := bson.Timestamp{T: 10}
				eventTS := bson.Timestamp{T: 20}
				r := &Repl{
					catalog: cat, pool: pool, resolver: resolver,
					checkpointOpTime: before, lastReplicatedOpTime: before,
					pauseCh: make(chan struct{}), doneCh: make(chan struct{}),
					recordedAt: make(map[string]bson.Timestamp),
				}
				defer close(r.doneCh)

				saves := 0
				r.SetCheckpointSaver(func(context.Context) error {
					saves++

					return nil
				})

				wantGate := [][]string{{"b"}}

				if path == "dml" {
					require.False(t, r.useDatabase(ctx, "b", eventTS))
				} else {
					wantGate = [][]string{{"a", "b"}}

					raw, err := bson.Marshal(bson.D{
						{Key: "clusterTime", Value: eventTS},
						{Key: "operationType", Value: Rename},
						{Key: "ns", Value: bson.D{{Key: "db", Value: "a"}, {Key: "coll", Value: "c"}}},
						{Key: "operationDescription", Value: bson.D{
							{Key: "to", Value: bson.D{{Key: "db", Value: "b"}, {Key: "coll", Value: "c"}}},
						}},
					})
					require.NoError(t, err)

					change := &ChangeEvent{RawData: raw}
					require.NoError(t, parseEventHeader(raw, &change.EventHeader))
					require.False(t, r.applyDDL(ctx, change))
				}

				status := r.Status()

				if canceled {
					require.Error(t, ctx.Err())
					require.NoError(t, status.Err, "a canceled execution reports nothing from the gate")
				} else {
					require.EqualError(t, status.Err, message)
				}

				assert.Equal(t, wantGate, cat.mappingChecks, "the gate is called once")
				assert.Zero(t, cat.useDatabaseCalls, "a database was checked")
				assert.Zero(t, saves, "the event was saved")
				assert.Nil(t, r.pending, "the event was kept as pending")
				assert.Zero(t, cat.stateReads, "the target was read for the pending save")
				assert.Zero(t, cat.renameCalls)
				assert.Equal(t, before, status.CheckpointOpTime)
				assert.Zero(t, status.EventsApplied)
				assert.Empty(t, r.recordedAt)
			})
		}
	}
}

func TestCollision_RedeliveredDropDatabaseKeepsNewerGeneration(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name        string
		resolver    sel.Resolver
		usedAt      bson.Timestamp
		cloneFinish bson.Timestamp
		want        sourceDropFacts
	}{
		{
			"newer use",
			sel.Resolver{},
			bson.Timestamp{T: 30},
			bson.Timestamp{T: 10},
			sourceDropFacts{"shop", true, true, true},
		},
		{
			"hidden newer use",
			includeResolver(t, "shop.orders"),
			bson.Timestamp{T: 30},
			bson.Timestamp{T: 10},
			sourceDropFacts{"shop", false, true, true},
		},
		{
			"equal use and clone finish",
			sel.Resolver{},
			bson.Timestamp{T: 20},
			bson.Timestamp{T: 20},
			sourceDropFacts{"shop", true, false, false},
		},
		{
			"prepared claim inside clone window",
			sel.Resolver{},
			bson.Timestamp{},
			bson.Timestamp{T: 30},
			sourceDropFacts{"shop", true, false, false},
		},
		{
			"older use",
			sel.Resolver{},
			bson.Timestamp{T: 19},
			bson.Timestamp{T: 10},
			sourceDropFacts{"shop", true, true, false},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cat := &mockCatalog{}
			r := &Repl{
				catalog: cat, resolver: tt.resolver, cloneFinishTS: tt.cloneFinish,
				recordedAt: map[string]bson.Timestamp{"shop": tt.usedAt},
			}
			drop := &ChangeEvent{
				OperationType: DropDatabase, Namespace: catalog.Namespace{Database: "shop"},
				ClusterTime: bson.Timestamp{T: 20},
			}
			require.NoError(t, r.applyDDLChange(t.Context(), drop, nil))
			require.Equal(t, []sourceDropFacts{tt.want}, cat.sourceDrops)
		})
	}
}

// includeResolver returns a resolver whose filter includes the given
// namespaces.
func includeResolver(t *testing.T, include ...string) sel.Resolver {
	t.Helper()

	resolver, err := sel.NewResolver(include, nil, nil)
	require.NoError(t, err)

	return resolver
}
