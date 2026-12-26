//go:build integration

package clone_test

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/pcsm/clone"
	"github.com/percona/percona-clustersync-mongodb/sel"
	"github.com/percona/percona-clustersync-mongodb/util"
)

// TestClone_SourceRollsBackDrop drops a collection where its copy meets the
// drop, then takes the drop back, as a source failover does with a drop the
// secondaries never got (PCSM-408). No change event tells of either, so the
// clone must copy the collection: it waits until the drop is final before it
// takes the collection for gone.
//
// One node can't roll back. The test puts the collection back under its UUID
// once the clone sends that wait, where a real rollback would end.
//
//nolint:paralleltest // Drives the shared containers with a command monitor.
func TestClone_SourceRollsBackDrop(t *testing.T) {
	require.NoError(t, util.CtxWithTimeout(t.Context(), 2*time.Minute, func(ctx context.Context) error {
		admin := connect(ctx, t, sourceURI)
		defer func() { _ = admin.Disconnect(ctx) }()

		target := connect(ctx, t, targetURI)
		defer func() { _ = target.Disconnect(ctx) }()

		sourceVer, err := mdb.Version(ctx, admin)
		require.NoError(t, err)

		for _, tc := range []struct {
			name string
			coll string // that is dropped
			// drops reports the copy's command the drop comes right before.
			drops func(cmd *event.CommandStartedEvent) bool
		}{
			{name: "before its options are read", coll: "a", drops: readsOptionsOf("a")},
			{name: "before its documents are read", coll: "a", drops: secondCollStatsOf("a")},
			{name: "while its documents are read", coll: "a", drops: func(cmd *event.CommandStartedEvent) bool {
				return cmd.CommandName == "getMore" && cmd.Command.Lookup("collection").StringValue() == "a"
			}},
			{name: "view", coll: "v", drops: readsOptionsOf("v")},
		} {
			t.Run(tc.name, func(t *testing.T) {
				db := admin.Database(uniqueDB("rollback"))
				dropAfter(t, []*mongo.Client{admin, target}, db.Name()) //nolint:contextcheck // Cleanup outlives ctx.

				// More than one 16 MB cursor batch.
				seed := func() { seedPadded(ctx, t, db.Collection("a"), 20, 1<<20) }
				seed()
				require.NoError(t, db.CreateView(ctx, "v", "a", mongo.Pipeline{}))
				spec, err := mdb.GetCollectionSpec(ctx, admin, db.Name(), "a")
				require.NoError(t, err)

				restore := func() {
					if tc.coll == "v" {
						assert.NoError(t, db.CreateView(ctx, "v", "a", mongo.Pipeline{}))

						return
					}
					assert.NoError(t, admin.Database("admin").RunCommand(ctx, bson.D{{"applyOps", bson.A{bson.D{
						{"op", "c"}, {"ns", db.Name() + ".$cmd"}, {"ui", spec.UUID}, {"o", bson.D{{"create", "a"}}},
					}}}}).Err())
					seed()
				}

				var dropped, restored atomic.Bool
				source := connectWithMonitor(ctx, t, sourceURI, &event.CommandMonitor{
					Started: func(_ context.Context, cmd *event.CommandStartedEvent) {
						switch {
						case cmd.CommandName == "appendOplogNote" && dropped.Load():
							if restored.CompareAndSwap(false, true) {
								restore()
							}
						case cmd.DatabaseName == db.Name() && !dropped.Load() && tc.drops(cmd):
							assert.NoError(t, db.Collection(tc.coll).Drop(ctx))
							dropped.Store(true)
						}
					},
				})
				defer func() { _ = source.Disconnect(ctx) }()

				c := clone.NewClone(source, target,
					catalog.NewCatalog(source, target, sourceVer, catalog.CollisionFailDatabases, sel.Resolver{}),
					includeResolver(t, db.Name()+".*"), &clone.Options{Parallelism: 1}, false)
				require.NoError(t, c.Start(ctx))
				awaitClone(ctx, t, c.Done(), "clone did not finish")
				require.NoError(t, c.Status().Err)
				require.True(t, dropped.Load(), "the drop was never injected")

				assert.True(t, restored.Load(), "the clone took the collection for gone without a wait")
				names, err := target.Database(db.Name()).ListCollectionNames(ctx, bson.D{{"name", tc.coll}})
				require.NoError(t, err)
				assert.Equal(t, []string{tc.coll}, names)
				assert.Equal(t, int64(20), countDocs(ctx, t, target.Database(db.Name()).Collection("a")))
			})
		}

		return nil
	}))
}

// readsOptionsOf matches the lookup of coll's options that begins its copy.
func readsOptionsOf(coll string) func(cmd *event.CommandStartedEvent) bool {
	return func(cmd *event.CommandStartedEvent) bool {
		name, _ := cmd.Command.Lookup("filter", "name").StringValueOK()

		return cmd.CommandName == "listCollections" && name == coll
	}
}

// secondCollStatsOf matches the $collStats that begins the read of coll's
// documents. The first one sizes the inventory.
func secondCollStatsOf(coll string) func(cmd *event.CommandStartedEvent) bool {
	var seen atomic.Int32

	return func(cmd *event.CommandStartedEvent) bool {
		name, _ := cmd.Command.Lookup("aggregate").StringValueOK()

		return name == coll && strings.Contains(cmd.Command.Lookup("pipeline").String(), "$collStats") && seen.Add(1) == 2
	}
}
