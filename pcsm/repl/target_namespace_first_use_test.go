package repl //nolint:testpackage // Exercises the DDL path of the dispatcher.

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

// A namespace the target can't hold under the mapping makes the mapping
// invalid: the migration fails at the first event that names one, before the
// event is accepted. That holds for a DDL event that creates nothing on the
// target too. In a source database whose target database the migration has not
// claimed, that target database would be checked first, and under dropDbs that
// check drops an occupied one. In a database the migration already uses, the
// event would be saved as pending and sent for the server to refuse.
//
// The collection came into the scope by a rename the dispatcher skips under
// dropDbs, so the catalog holds no entry. Source database a maps to a 30-byte
// name: a 225-byte collection is 227 bytes on the source and 256 on the
// target.
//
// Refused before it is accepted means: no database check, no read of the
// target for the pending save, no save, no command.
func TestApplyDDL_RefusesNamespaceTooLongBeforeFirstUse(t *testing.T) {
	t.Parallel()

	resolver, err := sel.NewResolver(nil, nil, map[string]string{"a": strings.Repeat("t", 30)})
	require.NoError(t, err)

	tooLong := strings.Repeat("c", 225)

	ns := func(db, coll string) bson.D { return bson.D{{"db", db}, {"coll", coll}} }
	renameOf := func(from, to string) bson.D {
		return bson.D{
			{"operationType", Rename},
			{"ns", ns("a", from)},
			{"operationDescription", bson.D{{"to", ns("a", to)}}},
		}
	}

	for _, tt := range []struct {
		name  string
		event bson.D
	}{
		{name: "rename onto a name too long", event: renameOf("short", tooLong)},
		{name: "rename from a name too long", event: renameOf(tooLong, "short")},
		{name: "drop", event: bson.D{{"operationType", Drop}, {"ns", ns("a", tooLong)}}},
		{
			name: "index drop",
			event: bson.D{
				{"operationType", DropIndexes},
				{"ns", ns("a", tooLong)},
				{"operationDescription", bson.D{{"indexes", bson.A{
					bson.D{{"v", 2}, {"key", bson.D{{"x", 1}}}, {"name", "x_1"}},
				}}}},
			},
		},
		{
			name: "collMod that sends a command",
			event: bson.D{
				{"operationType", Modify},
				{"ns", ns("a", tooLong)},
				{"operationDescription", bson.D{{"validationLevel", "moderate"}}},
			},
		},
	} {
		for _, recorded := range []bool{false, true} {
			name := tt.name + ", database not in use"
			if recorded {
				name = tt.name + ", database in use"
			}

			t.Run(name, func(t *testing.T) {
				t.Parallel()

				cat := &mockCatalog{resolution: catalog.CollisionDropDatabases}
				pool := makeTestPoolLiveWithParent(t, t.Context(), []bulkWriter{&mockBulkWriter{}},
					func() bulkWriter { return &mockBulkWriter{} })
				before := bson.Timestamp{T: 10}
				eventTS := bson.Timestamp{T: 20}
				r := &Repl{
					catalog: cat, pool: pool, resolver: resolver,
					checkpointOpTime: before, lastReplicatedOpTime: before,
					pauseCh: make(chan struct{}), doneCh: make(chan struct{}),
					recordedAt: map[string]bson.Timestamp{},
				}
				defer close(r.doneCh)

				if recorded {
					cat.recorded = map[string]struct{}{"a": {}}
					r.recordedAt["a"] = bson.Timestamp{}
				}

				saves := 0
				r.SetCheckpointSaver(func(context.Context) error {
					saves++

					return nil
				})

				raw, err := bson.Marshal(append(bson.D{{"clusterTime", eventTS}}, tt.event...))
				require.NoError(t, err)

				change := &ChangeEvent{RawData: raw}
				require.NoError(t, parseEventHeader(raw, &change.EventHeader))

				applied := r.applyDDL(t.Context(), change)
				status := r.Status()

				assert.Empty(t, cat.mappingChecks, "the gate must not be called")
				assert.Zero(t, cat.useDatabaseCalls, "the database check must not run")
				require.False(t, applied, "the event passed the dispatcher")
				require.ErrorContains(t, status.Err, "is 256 bytes long, the limit is 255")
				assert.Equal(t, before, status.CheckpointOpTime)
				assert.Zero(t, status.EventsApplied)
				assert.Zero(t, saves, "the refused event was saved")
				assert.Zero(t, cat.stateReads, "the target was read for the pending save of a refused event")
				assert.Zero(t, cat.renameCalls)
				assert.Zero(t, cat.dropCollectionCalls)
				assert.Empty(t, cat.droppedIndexes)
				assert.Zero(t, cat.modifyValidationCalls)
			})
		}
	}
}

// The control of the refusals above: the same events under names the target
// can hold are saved as pending, sent and saved as applied.
func TestApplyDDL_NamespaceThatFitsIsSavedAndSent(t *testing.T) {
	t.Parallel()

	resolver, err := sel.NewResolver(nil, nil, map[string]string{"a": strings.Repeat("t", 30)})
	require.NoError(t, err)

	fits := strings.Repeat("c", 224)

	ns := func(db, coll string) bson.D { return bson.D{{"db", db}, {"coll", coll}} }

	for _, tt := range []struct {
		name  string
		event bson.D
		sent  func(*mockCatalog) int
	}{
		{
			name: "rename onto the longest name that fits",
			event: bson.D{
				{"operationType", Rename},
				{"ns", ns("a", "short")},
				{"operationDescription", bson.D{{"to", ns("a", fits)}}},
			},
			sent: func(cat *mockCatalog) int { return cat.renameCalls },
		},
		{
			name: "rename from the longest name that fits",
			event: bson.D{
				{"operationType", Rename},
				{"ns", ns("a", fits)},
				{"operationDescription", bson.D{{"to", ns("a", "short")}}},
			},
			sent: func(cat *mockCatalog) int { return cat.renameCalls },
		},
		{
			name:  "drop",
			event: bson.D{{"operationType", Drop}, {"ns", ns("a", fits)}},
			sent:  func(cat *mockCatalog) int { return cat.dropCollectionCalls },
		},
		{
			name: "index drop",
			event: bson.D{
				{"operationType", DropIndexes},
				{"ns", ns("a", fits)},
				{"operationDescription", bson.D{{"indexes", bson.A{
					bson.D{{"v", 2}, {"key", bson.D{{"x", 1}}}, {"name", "x_1"}},
				}}}},
			},
			sent: func(cat *mockCatalog) int { return len(cat.droppedIndexes) },
		},
		{
			name: "collMod that sends a command",
			event: bson.D{
				{"operationType", Modify},
				{"ns", ns("a", fits)},
				{"operationDescription", bson.D{{"validationLevel", "moderate"}}},
			},
			sent: func(cat *mockCatalog) int { return cat.modifyValidationCalls },
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cat := &mockCatalog{resolution: catalog.CollisionDropDatabases, recorded: map[string]struct{}{"a": {}}}
			pool := makeTestPoolLiveWithParent(t, t.Context(), []bulkWriter{&mockBulkWriter{}},
				func() bulkWriter { return &mockBulkWriter{} })
			before := bson.Timestamp{T: 10}
			eventTS := bson.Timestamp{T: 20}
			r := &Repl{
				catalog: cat, pool: pool, resolver: resolver,
				checkpointOpTime: before, lastReplicatedOpTime: before,
				pauseCh: make(chan struct{}), doneCh: make(chan struct{}),
				recordedAt: map[string]bson.Timestamp{"a": {}},
			}

			saves := 0
			r.SetCheckpointSaver(func(context.Context) error {
				saves++

				return nil
			})

			raw, err := bson.Marshal(append(bson.D{{"clusterTime", eventTS}}, tt.event...))
			require.NoError(t, err)

			change := &ChangeEvent{RawData: raw}
			require.NoError(t, parseEventHeader(raw, &change.EventHeader))

			applied := r.applyDDL(t.Context(), change)
			status := r.Status()

			require.True(t, applied, "%v", status.Err)
			require.NoError(t, status.Err)
			assert.Equal(t, eventTS, status.CheckpointOpTime)
			assert.Equal(t, 2, saves, "saved as pending, then as applied")
			assert.Equal(t, 1, tt.sent(cat))
			assert.Zero(t, cat.useDatabaseCalls, "a database in use is not checked again")
			assert.Equal(t, map[string]bson.Timestamp{"a": {}}, r.recordedAt, "its stamp is unchanged")
		})
	}
}

// Every database of one event is checked for a mapping collision in one call,
// those already in use included, before the first is checked for occupancy:
// under dropDbs that check drops it. A collision fails the migration with
// nothing checked, read, saved or sent, and a database in use keeps its
// stamp. The collision is the one a catalog holding the same claims returns:
// its Owner is the source database the target is claimed for, or the one
// named first when there is no claim, and its Claimant the other one, which
// was about to use the target too.
func TestApplyDDL_ChecksEveryDatabaseForMappingCollisionFirst(t *testing.T) {
	t.Parallel()

	resolver, err := sel.NewResolver(nil, nil, map[string]string{"a": "b"})
	require.NoError(t, err)

	for _, tt := range []struct {
		recorded        []string
		owner, claimant string
	}{
		{nil, "a", "b"},
		{[]string{"a"}, "a", "b"},
		{[]string{"b"}, "b", "a"},
	} {
		recorded := tt.recorded

		t.Run(fmt.Sprintf("claimed for %v", recorded), func(t *testing.T) {
			t.Parallel()

			// No client: the catalog decides the collision from its claims.
			owners := map[string]string{}
			for _, db := range recorded {
				owners[resolver.Target(db)] = db
			}

			reference := catalog.NewCatalog(nil, nil, mdb.ServerVersion{}, catalog.CollisionDropDatabases, resolver)
			require.NoError(t, reference.Recover(&catalog.Checkpoint{TargetDatabases: owners}))

			collision := reference.UseDatabases(t.Context(), "a", "b")
			var mapping catalog.MappingCollisionError
			require.ErrorAs(t, collision, &mapping)
			require.Equal(t, catalog.MappingCollisionError{Owner: tt.owner, Claimant: tt.claimant, Target: "b"}, mapping)

			cat := &mockCatalog{
				resolution: catalog.CollisionDropDatabases, mappingCollisionErr: collision,
				recorded: map[string]struct{}{},
			}
			stamps := map[string]bson.Timestamp{}
			pool := makeTestPoolLiveWithParent(t, t.Context(), []bulkWriter{&mockBulkWriter{}},
				func() bulkWriter { return &mockBulkWriter{} })
			before := bson.Timestamp{T: 10}
			r := &Repl{
				catalog: cat, pool: pool, resolver: resolver,
				checkpointOpTime: before, lastReplicatedOpTime: before,
				pauseCh: make(chan struct{}), doneCh: make(chan struct{}),
				recordedAt: map[string]bson.Timestamp{},
			}
			defer close(r.doneCh)

			for _, db := range recorded {
				cat.recorded[db] = struct{}{}
				stamps[db] = bson.Timestamp{T: 5}
				r.recordedAt[db] = bson.Timestamp{T: 5}
			}

			saves := 0
			r.SetCheckpointSaver(func(context.Context) error {
				saves++

				return nil
			})

			raw, err := bson.Marshal(bson.D{
				{"clusterTime", bson.Timestamp{T: 20}},
				{"operationType", Rename},
				{"ns", bson.D{{"db", "a"}, {"coll", "c"}}},
				{"operationDescription", bson.D{{"to", bson.D{{"db", "b"}, {"coll", "c"}}}}},
			})
			require.NoError(t, err)

			change := &ChangeEvent{RawData: raw}
			require.NoError(t, parseEventHeader(raw, &change.EventHeader))

			applied := r.applyDDL(t.Context(), change)
			status := r.Status()

			require.False(t, applied)
			require.ErrorIs(t, status.Err, collision)
			require.EqualError(t, status.Err, collision.Error(), "a mapping collision does not name the operation")
			assert.Equal(t, [][]string{{"a", "b"}}, cat.mappingChecks)
			assert.Zero(t, cat.useDatabaseCalls, "a database was checked")
			assert.Zero(t, saves, "the event was saved")
			assert.Zero(t, cat.stateReads, "the target was read for the pending save")
			assert.Zero(t, cat.renameCalls)
			assert.Equal(t, before, status.CheckpointOpTime)
			assert.Equal(t, stamps, r.recordedAt, "a database in use keeps its stamp, no other gets one")
			assert.Len(t, cat.recorded, len(recorded), "a database was claimed")
		})
	}
}
