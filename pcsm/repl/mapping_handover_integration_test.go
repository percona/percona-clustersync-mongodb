//go:build integration

package repl //nolint:testpackage // Exercises the real dispatcher and catalog together.

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/util"
)

// settle waits until change replication has applied every source event made
// so far, or has stopped, and reports whether it is still running.
//
// It creates a collection in the marker database on the source: a DDL event,
// which the dispatcher applies behind a worker barrier, after every earlier
// event. The filter of the case must select the marker database as a whole.
// Unlike mark it does not fail when change replication stopped on an earlier
// event.
func (f *mappedFixture) settle(parent context.Context, id string) bool {
	f.t.Helper()

	name := "settle_" + id
	require.NoError(f.t, f.source.Database(f.control).CreateCollection(parent, name))

	running := true

	require.NoError(f.t, util.CtxWithTimeout(parent, 20*time.Second, func(ctx context.Context) error {
		poll := time.NewTicker(20 * time.Millisecond)
		defer poll.Stop()

		for {
			names, err := f.admin.Database(f.control).ListCollectionNames(ctx, bson.D{{Key: "name", Value: name}})
			require.NoError(f.t, err)

			if len(names) == 1 {
				return nil
			}

			select {
			case <-f.r.Done():
				running = false

				return nil
			case <-ctx.Done():
				require.FailNow(f.t, "change replication neither settled nor stopped", "%s: repl=%v", name, f.r.Status().Err)
			case <-poll.C:
			}
		}
	}))

	return running
}

// listedNamespace is what the target lists under one name.
type listedNamespace struct {
	Type    string
	Options string
}

// listed returns what the target lists under db.name: its type and its
// options, which for a view are its definition. It is zero for an absent
// name.
func (f *mappedFixture) listed(ctx context.Context, db, name string) listedNamespace {
	f.t.Helper()

	specs, err := f.admin.Database(db).ListCollectionSpecifications(ctx, bson.D{{Key: "name", Value: name}})
	require.NoError(f.t, err)

	if len(specs) == 0 {
		return listedNamespace{}
	}

	return listedNamespace{Type: specs[0].Type, Options: specs[0].Options.String()}
}

// Under dropColls a source dropDatabase the filter hides, after the clone
// window, disowns the target database once the catalog holds no collection
// of the dropped source database. The disownment sends nothing, and the catalog
// knows neither a view nor a collection the migration created by a write
// alone, so the target database can still hold them. The next source
// database of the migration finds them as it finds any other content of a
// dropColls target database: a name it creates is dropped first, anything
// else stays.
//
// Each case also holds the target database named like source database a, the
// decoy, to what it held, and the commands that address target database b to
// the ones listed.
func testMappedHandoffUnderDropColls(ctx context.Context, t *testing.T, newCase mappedFactory) {
	t.Helper()

	// A view copied for source database a stays, and reads the collection
	// source database b creates under the name it is defined on.
	t.Run("dropColls_leftover_view_stays", func(t *testing.T) {
		f := newCase(t, catalog.CollisionDropCollections)
		f.filter([]string{f.a + ".v", f.b + ".*", f.control + ".*"}, nil)

		f.insert(ctx, f.source, f.a, "base", "of-a")
		require.NoError(t, f.source.Database(f.a).CreateView(ctx, "v", "base", mongo.Pipeline{}))

		f.prepare(ctx)
		// The view where a clone puts it: target database b.
		require.NoError(t, f.cat.CreateCollection(ctx, f.a, "v",
			&catalog.CreateCollectionOptions{ViewOn: "base", Pipeline: bson.A{}}))

		copied := f.listed(ctx, f.b, "v")
		require.Equal(t, "view", copied.Type)

		decoy := f.decoy(ctx, "base")

		f.start(ctx, f.anchor(ctx), bson.Timestamp{})
		started := f.mark(ctx, "started")

		// The filter names only a.v, so it hides the dropDatabase: the
		// disownment sends nothing.
		require.NoError(t, f.source.Database(f.a).Drop(ctx))
		require.True(t, f.settle(ctx, "dropped"), "%v", f.r.Status().Err)

		dropped := f.commands()
		require.Empty(t, addressing(f.window(started, dropped), f.b))
		f.owner("")
		require.Equal(t, copied, f.listed(ctx, f.b, "v"))

		f.insert(ctx, f.source, f.b, "base", "of-b")
		require.True(t, f.settle(ctx, "reused"), "%v", f.r.Status().Err)

		// Source database b creates base: only that name is replaced.
		reused := f.window(dropped, f.commands())
		require.Equal(t, []wireCommand{dropOf(f.b, "base"), createOf(f.b, "base")},
			schemaCommands(addressing(reused, f.b)))
		f.owner(f.b)
		require.Equal(t, []any{"of-b"}, f.ids(ctx, f.b, "base"))
		require.Equal(t, copied, f.listed(ctx, f.b, "v"), "the leftover view was changed")
		require.Equal(t, []any{"of-b"}, f.ids(ctx, f.b, "v"))

		require.Empty(t, addressing(f.window(started, f.commands()), f.a), "a command addressed the decoy")
		require.Equal(t, decoy, f.data(ctx, f.a))
	})

	// A collection the migration created by a write alone and renamed out of the
	// filter stays. Source database b then creates a collection under its
	// name, which replaces it.
	t.Run("dropColls_leftover_collection_is_replaced_at_create", func(t *testing.T) {
		f := newCase(t, catalog.CollisionDropCollections)
		f.filter([]string{f.a + ".orders", f.b + ".archive", f.control + ".*"}, nil)

		f.insert(ctx, f.source, f.a, "staging", "before-scope")

		decoy := f.decoy(ctx, "staging", "orders", "archive")

		f.start(ctx, f.anchor(ctx), bson.Timestamp{})
		started := f.mark(ctx, "started")

		// a.staging enters the filter as a.orders by a rename the filter
		// hides; its next write creates target b.orders with no catalog
		// entry. The rename to a.archive is selected by its old name.
		f.rename(ctx, f.a, "staging", f.a, "orders")
		f.insert(ctx, f.source, f.a, "orders", "of-a")
		f.rename(ctx, f.a, "orders", f.a, "archive")
		require.NoError(t, f.source.Database(f.a).Drop(ctx))
		require.True(t, f.settle(ctx, "dropped"), "%v", f.r.Status().Err)

		// The rename is the only schema command: the drops of a.archive and
		// of the database are hidden, and the disownment sends nothing.
		dropped := f.commands()
		require.Equal(t, []wireCommand{renameOf(f.b, "orders", f.b, "archive")},
			schemaCommands(addressing(f.window(started, dropped), f.b)))
		f.owner("")
		require.Equal(t, []any{"of-a"}, f.ids(ctx, f.b, "archive"))

		require.NoError(t, f.source.Database(f.b).CreateCollection(ctx, "archive"))
		f.insert(ctx, f.source, f.b, "archive", "of-b")
		require.True(t, f.settle(ctx, "reused"), "%v", f.r.Status().Err)

		reused := f.window(dropped, f.commands())
		require.Equal(t, []wireCommand{dropOf(f.b, "archive"), createOf(f.b, "archive")},
			schemaCommands(addressing(reused, f.b)))
		f.owner(f.b)
		require.Equal(t, []any{"of-b"}, f.ids(ctx, f.b, "archive"))

		require.Empty(t, addressing(f.window(started, f.commands()), f.a), "a command addressed the decoy")
		require.Equal(t, decoy, f.data(ctx, f.a))
	})

	// A target database that holds nothing after the hidden drop.
	t.Run("dropColls_empty_database_is_handed_over", func(t *testing.T) {
		f := newCase(t, catalog.CollisionDropCollections)
		f.filter([]string{f.a + ".orders", f.b + ".*", f.control + ".*"}, nil)

		decoy := f.decoy(ctx, "orders")

		f.prepare(ctx)
		f.copyCollection(ctx, "orders", bson.D{{Key: "_id", Value: "of-a"}})

		f.start(ctx, f.anchor(ctx), bson.Timestamp{})
		started := f.mark(ctx, "started")

		// The drop of a.orders is selected and replayed; the dropDatabase is
		// hidden and sends nothing.
		require.NoError(t, f.source.Database(f.a).Drop(ctx))
		require.True(t, f.settle(ctx, "dropped"), "%v", f.r.Status().Err)

		dropped := f.commands()
		require.Equal(t, []wireCommand{dropOf(f.b, "orders")},
			schemaCommands(addressing(f.window(started, dropped), f.b)))
		f.owner("")
		require.Empty(t, f.data(ctx, f.b))

		f.insert(ctx, f.source, f.b, "orders", "of-b")
		require.True(t, f.settle(ctx, "reused"), "%v", f.r.Status().Err)

		reused := f.window(dropped, f.commands())
		require.Equal(t, []wireCommand{dropOf(f.b, "orders"), createOf(f.b, "orders")},
			schemaCommands(addressing(reused, f.b)))
		require.Equal(t, []any{"of-b"}, f.ids(ctx, f.b, "orders"))
		f.owner(f.b)

		require.Empty(t, addressing(f.window(started, f.commands()), f.a), "a command addressed the decoy")
		require.Equal(t, decoy, f.data(ctx, f.a))
	})
}

// What a dropColls disownment leaves in the target database, and how the next
// source database of the migration meets it.
//
//nolint:tparallel // The cases share one source: see withMappedClusters.
func TestRepl_MappedHandoffIntegration(t *testing.T) {
	t.Parallel()

	withMappedClusters(t, func(ctx context.Context, newCase mappedFactory) {
		testMappedHandoffUnderDropColls(ctx, t, newCase)
	})
}
