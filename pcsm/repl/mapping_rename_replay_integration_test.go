//go:build integration

package repl //nolint:testpackage // Restores the real dispatcher and catalog from a saved checkpoint.

import (
	"context"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
)

// guarded returns the guard of every command that carried one, in the order
// sent.
func (w *wireCommands) guarded() []wireGuard {
	w.lock.Lock()
	defer w.lock.Unlock()

	return slices.Clone(w.guards)
}

// A mapped failColls migration crashes after a rename inside source database
// a landed on the target, with only its pending save acknowledged. The
// migration restored from that save replays the rename against what the
// target holds: it sends no second rename, and the claim follows the rename
// under the target namespace, with the target UUID. The target database named
// like the source database, which holds collections of both names, stays as
// it was.
//
//nolint:tparallel // The case shares one source: see withMappedClusters.
func TestRepl_MappedFailCollsRenameReplayIntegration(t *testing.T) {
	t.Parallel()

	withMappedClusters(t, func(ctx context.Context, newCase mappedFactory) {
		t.Run("rename_replay_failColls", func(t *testing.T) {
			f := newCase(t, catalog.CollisionFailCollections)
			f.filter([]string{f.a + ".*"}, nil)

			decoy := f.decoy(ctx, "c", "d")
			f.prepare(ctx)

			f.copyCollection(ctx, "c", bson.D{{Key: "_id", Value: "one"}}, bson.D{{Key: "_id", Value: "two"}})
			copied := f.checkpoint().TargetCollections[f.b+".c"]
			require.NotNil(t, copied.UUID, "the copy is claimed under its target namespace")

			want := map[string][]bson.M{"d": {{"_id": "one"}, {"_id": "two"}}}
			snapshots := &snapshotLog{}

			f.r = f.newRepl()
			f.r.SetCheckpointSaver(snapshots.saver(t, f.cat, f.r))
			start := f.anchor(ctx)
			f.run(ctx, f.r, func(runCtx context.Context) error { return f.r.Start(runCtx, start, bson.Timestamp{}) })
			f.mark(ctx, "started")

			f.rename(ctx, f.a, "c", f.a, "d")
			f.mark(ctx, "renamed")
			f.pause(ctx)

			require.Equal(t, want, f.data(ctx, f.b))
			require.Equal(t, decoy, f.data(ctx, f.a))

			// The rename was guarded by the claim's UUID, and its destination,
			// which the migration has not claimed, by dropTarget false.
			var renames []wireGuard

			for _, guard := range f.sent.guarded() {
				if guard.Command.Name == "renameCollection" {
					renames = append(renames, guard)
				}
			}

			require.Len(t, renames, 1)
			require.Equal(t, []string{f.b + ".c", f.b + ".d"}, renames[0].Command.Namespaces)
			require.Equal(t, copied.UUID, renames[0].UUID)
			require.Equal(t, bson.TypeBoolean, renames[0].DropTarget.Type)
			require.False(t, renames[0].DropTarget.Boolean())

			saved, ok := snapshots.last(func(s savedRun) bool {
				p := s.repl.PendingDDL

				return p != nil && p.Op == Rename && p.DB == f.a && p.Coll == "c"
			})
			require.True(t, ok, "the rename was never saved as pending")
			require.Contains(t, saved.cat.TargetCollections, f.b+".c", "the pending save holds the claim on b.c")

			// The process crashes; a fresh catalog and change replication
			// restore the pending save.
			f.cat = catalog.NewCatalog(f.source, f.target, f.sourceVer, f.resolution, f.resolver)
			require.NoError(t, f.cat.Recover(saved.cat))
			f.r = f.newRepl()
			f.r.SetCheckpointSaver(snapshots.saver(t, f.cat, f.r))
			require.NoError(t, f.r.Recover(ctx, saved.repl))

			from := f.commands()
			guardsFrom := len(f.sent.guarded())
			f.run(ctx, f.r, func(runCtx context.Context) error { return f.r.Resume(runCtx, bson.Timestamp{}) })
			to := f.mark(ctx, "restored")
			f.pause(ctx)

			sent := f.window(from, to)
			require.Empty(t, addressing(sent, f.a), "commands addressed target database %s", f.a)
			require.Empty(t, f.sent.guarded()[guardsFrom:], "the restored migration sent a guarded command")

			for _, cmd := range sent {
				require.NotEqual(t, "renameCollection", cmd.Name, "the replayed rename was sent again")
			}

			require.Equal(t, want, f.data(ctx, f.b))
			require.Equal(t, decoy, f.data(ctx, f.a))

			specs, err := f.admin.Database(f.b).ListCollectionSpecifications(ctx, bson.D{{Key: "name", Value: "d"}})
			require.NoError(t, err)
			require.Len(t, specs, 1)

			records := f.checkpoint().TargetCollections
			require.NotContains(t, records, f.b+".c")
			require.Equal(t, specs[0].UUID, records[f.b+".d"].UUID, "the claim holds the target UUID")
			require.Equal(t, copied.UUID, records[f.b+".d"].UUID)
			require.NoError(t, f.r.Status().Err)
		})
	})
}
