//go:build integration

package repl //nolint:testpackage // Exercises the real dispatcher and catalog together.

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

// countSaves makes the migration of f count every save it asks for from here
// on: a database or collection claim of the catalog, and a checkpoint of the
// dispatcher, which is how a DDL event is saved as pending and as applied.
func (f *mappedFixture) countSaves() *atomic.Int32 {
	var saves atomic.Int32

	count := func(context.Context) error {
		saves.Add(1)

		return nil
	}

	f.cat.SetRecordSaver(count)
	f.r.SetCheckpointSaver(count)

	return &saves
}

// Under dropDbs the check before the first use of a target database drops an
// occupied one. An event that creates nothing on the target still has its
// database checked before its command is sent. When such an event names a
// namespace the mapped target name makes too long for the target, nothing the
// migration replicates can live under that name: the migration fails on the
// event before any command addresses the target database, as it does on a
// create of the name, and the occupied target database is as it was. Nothing
// is saved for the event, and the target database named like the source
// database, the decoy, is as it was too.
//
// The collection comes into the namespace filter by a rename the filter
// hides by its old name, so the migration has not claimed the target
// database when the event arrives.
func testMappedFirstUseTooLong(ctx context.Context, t *testing.T, newCase mappedFactory) {
	t.Helper()

	for _, tt := range []struct {
		name string
		// setup brings the collection into the filter by a rename the filter
		// hides, which change replication must pass; event makes the source
		// event change replication must stop at. long is the collection name
		// that is one byte too long on the target.
		setup func(f *mappedFixture, long string)
		event func(f *mappedFixture, long string)
	}{
		{
			name:  "rename_onto_too_long",
			setup: func(f *mappedFixture, _ string) { f.rename(ctx, f.a, "hidden", f.a, "short") },
			event: func(f *mappedFixture, long string) { f.rename(ctx, f.a, "short", f.a, long) },
		},
		{
			name:  "rename_from_too_long",
			setup: func(f *mappedFixture, long string) { f.rename(ctx, f.a, "hidden", f.a, long) },
			event: func(f *mappedFixture, long string) { f.rename(ctx, f.a, long, f.a, "short") },
		},
		{
			name:  "drop_of_too_long",
			setup: func(f *mappedFixture, long string) { f.rename(ctx, f.a, "hidden", f.a, long) },
			event: func(f *mappedFixture, long string) {
				require.NoError(f.t, f.source.Database(f.a).Collection(long).Drop(ctx))
			},
		},
	} {
		t.Run(tt.name+"_dropDbs", func(t *testing.T) {
			f := newCase(t, catalog.CollisionDropDatabases)
			f.b = f.prefix + "_b_" + strings.Repeat("l", 40)

			long := strings.Repeat("c", sel.MaxNamespaceBytes-len(f.b))
			require.LessOrEqual(t, len(f.a)+1+len(long), sel.MaxNamespaceBytes)

			f.filter([]string{f.a + ".*", f.control + ".*"}, []string{f.a + ".hidden"})

			f.insert(ctx, f.source, f.a, "hidden", "doc")
			f.insert(ctx, f.admin, f.b, "occupied", "sentinel")
			occupied := f.data(ctx, f.b)
			decoy := f.decoy(ctx, "hidden", "short")

			f.start(ctx, f.anchor(ctx), bson.Timestamp{})
			saves := f.countSaves()
			from := f.mark(ctx, "started")

			// The hidden rename is none of the migration's: it passes, and
			// nothing is sent for it.
			tt.setup(f, long)
			require.True(t, f.settle(ctx, "setup"), "change replication stopped at the hidden rename: %v", f.r.Status().Err)
			require.Empty(t, addressing(f.window(from, f.commands()), f.b), "the hidden rename addressed target %s", f.b)

			// The marker is applied once every save of the events before it
			// has returned.
			f.mark(ctx, "armed")
			saved := saves.Load()

			tt.event(f, long)
			running := f.settle(ctx, "events")

			sent := f.window(from, f.commands())
			require.NotContains(t, schemaCommands(sent), wireCommand{Name: "dropDatabase", Database: f.b},
				"the occupied target database was dropped for a namespace the target can't hold")
			require.Equal(t, occupied, f.data(ctx, f.b))
			require.False(t, running, "change replication passed an event that names a namespace the target can't hold")
			require.ErrorContains(t, f.r.Status().Err, fmt.Sprintf("is %d bytes long, the limit is %d",
				sel.MaxNamespaceBytes+1, sel.MaxNamespaceBytes))
			require.Empty(t, addressing(sent, f.b), "a command addressed target %s", f.b)
			require.Equal(t, saved, saves.Load(), "a claim or the refused event was saved")
			require.Empty(t, addressing(sent, f.a), "a command addressed the decoy")
			require.Equal(t, decoy, f.data(ctx, f.a))
		})
	}
}

// A collection the migration created by a write alone has no catalog entry.
// A rename of it onto a name too long for the target is refused like any
// other event naming one, also in a database the migration already uses: the
// target is not read for it, and it is neither saved as pending nor sent for
// the server to refuse.
func testMappedRenameOfWriteCreatedTooLong(ctx context.Context, t *testing.T, newCase mappedFactory) {
	t.Helper()

	t.Run("rename_of_write_created_onto_too_long_dropColls", func(t *testing.T) {
		f := newCase(t, catalog.CollisionDropCollections)
		f.b = f.prefix + "_b_" + strings.Repeat("l", 40)

		long := strings.Repeat("c", sel.MaxNamespaceBytes-len(f.b))
		require.LessOrEqual(t, len(f.a)+1+len(long), sel.MaxNamespaceBytes)

		f.filter([]string{f.a + ".*", f.control + ".*"}, []string{f.a + ".hidden"})
		f.insert(ctx, f.source, f.a, "hidden", "doc")
		decoy := f.decoy(ctx, "short")

		f.start(ctx, f.anchor(ctx), bson.Timestamp{})
		saves := f.countSaves()
		f.mark(ctx, "started")

		// The rename into the filter is skipped; the write creates target
		// b.short and claims the database.
		f.rename(ctx, f.a, "hidden", f.a, "short")
		f.insert(ctx, f.source, f.a, "short", "written")
		require.True(t, f.settle(ctx, "written"), "%v", f.r.Status().Err)
		require.Equal(t, []any{"written"}, f.ids(ctx, f.b, "short"))
		f.owner(f.a)

		// The marker is applied once every save of the events before it has
		// returned.
		from := f.mark(ctx, "armed")
		saved := saves.Load()

		f.rename(ctx, f.a, "short", f.a, long)
		running := f.settle(ctx, "renamed")

		sent := f.window(from, f.commands())
		require.Empty(t, schemaCommands(addressing(sent, f.b)),
			"a rename onto a name the target can't hold was sent")
		require.False(t, running, "change replication passed an event that names a namespace the target can't hold")
		require.ErrorContains(t, f.r.Status().Err, fmt.Sprintf("is %d bytes long, the limit is %d",
			sel.MaxNamespaceBytes+1, sel.MaxNamespaceBytes))
		require.Empty(t, addressing(sent, f.b), "target %s was read for a refused rename", f.b)
		require.Equal(t, saved, saves.Load(), "the refused rename was saved as pending")
		require.Equal(t, []any{"written"}, f.ids(ctx, f.b, "short"))
		require.Empty(t, addressing(sent, f.a), "a command addressed the decoy")
		require.Equal(t, decoy, f.data(ctx, f.a))
	})
}

// A rename names two databases. The dispatcher checks each before the event
// is sent, and under dropDbs a check drops an occupied target database. When
// the two resolve to one target database the event is a mapping collision:
// it must be found before either database is checked, so nothing is listed,
// dropped or claimed for the first one. The same holds when one of them
// collides with a target database the migration already uses for another
// source database.
//
// No replica set emits this event (see testMappedCrossDatabaseRename); the
// dispatcher is given it directly.
func testMappedRenameEndpointsCheckedTogether(ctx context.Context, t *testing.T, newCase mappedFactory) {
	t.Helper()

	type outcome struct {
		applied                      bool
		err                          error
		sent                         []wireCommand
		recordSaves, checkpointSaves int
	}

	// dispatch gives the dispatcher of f a rename of fromDB.c to toDB.c.
	// used are the source databases the dispatcher knows as in use.
	dispatch := func(t *testing.T, f *mappedFixture, fromDB, toDB string, used ...string) outcome {
		t.Helper()

		raw, err := bson.Marshal(bson.D{
			{Key: "operationType", Value: Rename},
			{Key: "clusterTime", Value: f.anchor(ctx)},
			{Key: "ns", Value: bson.D{{Key: "db", Value: fromDB}, {Key: "coll", Value: "c"}}},
			{Key: "operationDescription", Value: bson.D{
				{Key: "to", Value: bson.D{{Key: "db", Value: toDB}, {Key: "coll", Value: "c"}}},
			}},
		})
		require.NoError(t, err)

		change := &ChangeEvent{RawData: raw}
		require.NoError(t, parseEventHeader(raw, &change.EventHeader))

		r := f.newRepl()
		r.pool = makeTestPoolLiveWithParent(t, ctx, []bulkWriter{&mockBulkWriter{}},
			func() bulkWriter { return &mockBulkWriter{} })

		r.recordedAt = map[string]bson.Timestamp{}
		for _, db := range used {
			r.recordedAt[db] = bson.Timestamp{}
		}

		var out outcome

		f.cat.SetRecordSaver(func(context.Context) error {
			out.recordSaves++

			return nil
		})
		r.SetCheckpointSaver(func(context.Context) error {
			out.checkpointSaves++

			return nil
		})

		sentBefore := f.commands()
		out.applied = r.applyDDL(ctx, change)
		out.sent = f.window(sentBefore, f.commands())
		out.err = r.Status().Err

		return out
	}

	// The two databases of the event collide with each other.
	for _, direction := range []string{"from_mapped", "to_mapped"} {
		t.Run("rename_endpoints_dropDbs_"+direction, func(t *testing.T) {
			f := newCase(t, catalog.CollisionDropDatabases)
			f.filter(nil, nil)

			f.insert(ctx, f.admin, f.b, "c", "foreign")
			owned := f.data(ctx, f.b)
			decoy := f.decoy(ctx, "c")

			from, to := f.a, f.b
			if direction == "to_mapped" {
				from, to = f.b, f.a
			}

			out := dispatch(t, f, from, to)

			require.Empty(t, out.sent, "the rename sent a command")
			require.Zero(t, out.recordSaves, "a database claim was saved")
			require.Zero(t, out.checkpointSaves, "the rename was saved as pending")
			require.Equal(t, owned, f.data(ctx, f.b))
			require.Equal(t, decoy, f.data(ctx, f.a))
			require.Empty(t, f.cat.RecordedDatabases())
			require.False(t, out.applied)
			f.requireMappingCollision(out.err, from, to)
		})
	}

	// The second database of the event collides with the claim, not with
	// the first one: target database b is source database a's by an earlier
	// use. The first database is one the migration has not used, and occupied.
	t.Run("rename_endpoints_dropDbs_fresh_onto_owned", func(t *testing.T) {
		f := newCase(t, catalog.CollisionDropDatabases)
		f.filter(nil, nil)
		f.prepare(ctx)

		fresh := f.prefix + "_fresh"
		f.insert(ctx, f.admin, fresh, "c", "foreign")
		occupied := f.data(ctx, fresh)
		owned := f.data(ctx, f.b)
		recorded := f.cat.RecordedDatabases()

		out := dispatch(t, f, fresh, f.b, f.a, f.control)

		require.Empty(t, out.sent, "the rename sent a command")
		require.Zero(t, out.recordSaves, "a database claim was saved")
		require.Zero(t, out.checkpointSaves, "the rename was saved as pending")
		require.Equal(t, occupied, f.data(ctx, fresh))
		require.Equal(t, owned, f.data(ctx, f.b))
		require.Equal(t, recorded, f.cat.RecordedDatabases())
		require.False(t, out.applied)
		f.requireMappingCollision(out.err, f.a, f.b)
	})
}

// A namespace too long for the target, met at the first use of its target
// database by an event that creates nothing.
//
//nolint:tparallel // The cases share one source: see withMappedClusters.
func TestRepl_MappedFirstUseTooLongIntegration(t *testing.T) {
	t.Parallel()

	withMappedClusters(t, func(ctx context.Context, newCase mappedFactory) {
		testMappedFirstUseTooLong(ctx, t, newCase)
	})
}

// A namespace too long for the target, in a database the migration already
// uses, as the destination of a rename the catalog knows nothing of.
//
//nolint:tparallel // The cases share one source: see withMappedClusters.
func TestRepl_MappedWriteCreatedTooLongIntegration(t *testing.T) {
	t.Parallel()

	withMappedClusters(t, func(ctx context.Context, newCase mappedFactory) {
		testMappedRenameOfWriteCreatedTooLong(ctx, t, newCase)
	})
}

// Both databases of a rename checked for a mapping collision before either
// is checked for occupancy.
//
//nolint:tparallel // The cases share one source: see withMappedClusters.
func TestRepl_MappedRenameEndpointsIntegration(t *testing.T) {
	t.Parallel()

	withMappedClusters(t, func(ctx context.Context, newCase mappedFactory) {
		testMappedRenameEndpointsCheckedTogether(ctx, t, newCase)
	})
}
