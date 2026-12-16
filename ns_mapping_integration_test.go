//go:build integration

package main //nolint:testpackage // Restore a mapped migration through the real server controller.

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-clustersync-mongodb/config"
	"github.com/percona/percona-clustersync-mongodb/ha"
	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/pcsm"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
)

// A migration started with a namespace mapping keeps it for as long as it lives: on
// the pipeline that started it across a pause, and on every pipeline a later
// tenure restores from the saved checkpoint, whether that one restores the
// migration as running or as paused. Each time, a document inserted into the source
// afterwards arrives in the resolved target database. The target holds a
// database with the source database's name too: a pipeline that lost the
// mapping would write there. Under failColls the claim on the collection is
// saved, and restored, under its target namespace.
func TestMappedRunKeepsMappingAcrossPauseAndRestore(t *testing.T) {
	t.Parallel()

	for _, resolution := range []catalog.CollisionResolution{
		catalog.CollisionFailDatabases, catalog.CollisionFailCollections,
	} {
		t.Run(string(resolution), func(t *testing.T) {
			t.Parallel()

			testMappedRunKeepsMappingAcrossPauseAndRestore(t, resolution)
		})
	}
}

func testMappedRunKeepsMappingAcrossPauseAndRestore(t *testing.T, resolution catalog.CollisionResolution) {
	t.Helper()

	_, source := checkpointFaultMongo(t)
	_, target := checkpointFaultMongo(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()

	const (
		srcDB = "pcsm403src"
		dstDB = "pcsm403dst"
		coll  = "orders"

		arrival = 30 * time.Second
		tick    = 50 * time.Millisecond
	)
	mapping := map[string]string{srcDB: dstDB}
	// The periodic checkpoint interval exceeds the test deadline, so only
	// state-change and explicit saves determine what a PCSM failover restores.
	cfg := &config.Config{RecoveryCheckpointInterval: time.Hour}
	sourceVer, err := mdb.Version(ctx, source)
	require.NoError(t, err)

	sourceColl := source.Database(srcDB).Collection(coll)
	mapped := target.Database(dstDB).Collection(coll)
	sourceNamed := target.Database(srcDB)
	_, err = sourceColl.InsertOne(ctx, bson.D{{"_id", "cloned"}})
	require.NoError(t, err)
	_, err = sourceNamed.Collection(coll).InsertOne(ctx, bson.D{{"_id", "decoy"}})
	require.NoError(t, err)

	// requireSourceNamedUntouched requires the target database named after
	// the source database to hold the decoy and nothing else.
	requireSourceNamedUntouched := func() {
		t.Helper()

		names, err := sourceNamed.ListCollectionNames(ctx, bson.D{})
		require.NoError(t, err)
		require.Equal(t, []string{coll}, names)

		cursor, err := sourceNamed.Collection(coll).Find(ctx, bson.D{})
		require.NoError(t, err)
		var docs []bson.D
		require.NoError(t, cursor.All(ctx, &docs))
		require.Equal(t, []bson.D{{{"_id", "decoy"}}}, docs)
	}
	// requireArrived requires every one of the source documents ids to
	// arrive in the resolved target database, and only there. Each is polled
	// for: the arrival of one proves nothing about another, whose key can
	// belong to another worker.
	requireArrived := func(pipeline *pcsm.PCSM, ids ...string) {
		t.Helper()

		require.EventuallyWithT(t, func(c *assert.CollectT) {
			require.NoError(c, pipeline.Status(ctx).Error)

			for _, id := range ids {
				count, err := mapped.CountDocuments(ctx, bson.D{{"_id", id}})
				require.NoError(c, err)
				require.Equal(c, int64(1), count, "%q is not in %s", id, dstDB)
			}
		}, arrival, tick, "%q did not arrive in %s", ids, dstDB)
		requireSourceNamedUntouched()
	}
	// requireReplicated inserts a document into the source and requires it
	// to arrive in the resolved target database, and only there.
	requireReplicated := func(pipeline *pcsm.PCSM, id string) {
		t.Helper()

		_, err := sourceColl.InsertOne(ctx, bson.D{{"_id", id}})
		require.NoError(t, err)
		requireArrived(pipeline, id)
	}
	requireState := func(pipeline *pcsm.PCSM, want pcsm.State) {
		t.Helper()

		require.EventuallyWithT(t, func(c *assert.CollectT) {
			status := pipeline.Status(ctx)
			require.NoError(c, status.Error)
			require.Equal(c, want, status.State)
		}, arrival, tick)
	}
	// requireSaved requires the saved checkpoint, which the next tenure
	// restores, to contain the mapped migration in state: its mapping, its
	// catalog under the source name, its claim on the target database for the
	// source database and, under failColls, its claim on the target collection.
	requireSaved := func(state pcsm.State) {
		t.Helper()

		require.EventuallyWithT(t, func(c *assert.CollectT) {
			data := readCheckpoint(t, ctx, target).Data
			stored, _ := data.Lookup("state").StringValueOK()
			require.Equal(c, string(state), stored)
			stored, _ = data.Lookup("nsMapping", srcDB).StringValueOK()
			require.Equal(c, dstDB, stored, "the saved checkpoint lost the mapping")
			stored, _ = data.Lookup("catalog", "targetDatabases", dstDB).StringValueOK()
			require.Equal(c, srcDB, stored)
			require.False(c, data.Lookup("catalog", "catalog", srcDB, "collections", coll).IsZero())
			require.True(c, data.Lookup("catalog", "catalog", dstDB).IsZero())

			record := data.Lookup("catalog", "targetCollections", dstDB+"."+coll)
			if resolution == catalog.CollisionFailCollections {
				doc, ok := record.DocumentOK()
				require.True(c, ok, "no claim on %s.%s under its target namespace", dstDB, coll)
				subtype, uuid, ok := doc.Lookup("uuid").BinaryOK()
				require.True(c, ok, "the claim on %s.%s holds no UUID", dstDB, coll)
				require.Equal(c, bson.TypeBinaryUUID, subtype)
				specs, err := mapped.Database().ListCollectionSpecifications(ctx, bson.D{{"name", coll}})
				require.NoError(c, err)
				require.Len(c, specs, 1)
				require.Equal(c, specs[0].UUID.Data, uuid, "the claim does not hold the target collection's UUID")
				require.True(c, data.Lookup("catalog", "targetCollections", srcDB+"."+coll).IsZero(),
					"a claim under the source namespace")
			} else {
				require.True(c, record.IsZero())
			}
		}, arrival, tick)
	}
	// failOver opens a tenure at the given lease term on a new server, which restores a new
	// pipeline from the saved checkpoint.
	failOver := func(term ha.LeaseTerm) (*server, *tenure) {
		t.Helper()

		s := &server{
			cfg: cfg, sourceCluster: source, targetCluster: target, sourceVersion: sourceVer,
			instance: &ha.Instance{},
		}
		t.Cleanup(func() { closeTenure(context.WithoutCancel(ctx), s) })
		s.observeHolding(ctx, ha.Holding{Held: true, Term: term})

		return s, awaitTenure(t, ctx, s)
	}

	// Given a mapped migration that finished its clone and replicates.
	first, started := failOver(1)
	require.NoError(t, started.pipeline.Start(pcsm.WithTenure(ctx, started.ctx), &pcsm.StartOptions{
		IncludeNamespaces:     []string{srcDB + ".*"},
		NamespaceMapping:      mapping,
		NSCollisionResolution: resolution,
	}))
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		status := started.pipeline.Status(ctx)
		require.NoError(c, status.Error)
		require.True(c, status.Clone.IsFinished())
	}, arrival, tick)
	count, err := mapped.CountDocuments(ctx, bson.D{{"_id", "cloned"}})
	require.NoError(t, err)
	require.Equal(t, int64(1), count, "the clone did not copy into %s", dstDB)
	requireReplicated(started.pipeline, "after-clone")

	// When it is paused and resumed on the pipeline that started it.
	require.NoError(t, started.pipeline.Pause(ctx))
	requireState(started.pipeline, pcsm.StatePaused)
	_, err = sourceColl.InsertOne(ctx, bson.D{{"_id", "while-paused"}})
	require.NoError(t, err)
	require.NoError(t, started.pipeline.Resume(pcsm.WithTenure(ctx, started.ctx), pcsm.ResumeOptions{}))
	requireReplicated(started.pipeline, "after-resume")
	// The document made during the pause is waited for on its own.
	requireArrived(started.pipeline, "while-paused", "after-resume")

	// When the next tenure restores it as running from the saved checkpoint.
	requireSaved(pcsm.StateRunning)
	first.observeHolding(ctx, ha.Holding{})
	second, restored := failOver(2)
	require.NotSame(t, started.pipeline, restored.pipeline)
	status := restored.pipeline.Status(ctx)
	require.NoError(t, status.Error)
	require.Equal(t, pcsm.State(pcsm.StateRunning), status.State)
	require.Equal(t, mapping, status.NamespaceMapping)
	requireReplicated(restored.pipeline, "after-restore")

	// When a third tenure restores it as paused and it is resumed there.
	require.NoError(t, restored.pipeline.Pause(ctx))
	requireState(restored.pipeline, pcsm.StatePaused)
	requireSaved(pcsm.StatePaused)
	second.observeHolding(ctx, ha.Holding{})
	_, resumed := failOver(3)
	require.NotSame(t, restored.pipeline, resumed.pipeline)
	status = resumed.pipeline.Status(ctx)
	require.NoError(t, status.Error)
	require.Equal(t, pcsm.State(pcsm.StatePaused), status.State)
	require.Equal(t, mapping, status.NamespaceMapping)
	require.NoError(t, resumed.pipeline.Resume(pcsm.WithTenure(ctx, resumed.ctx), pcsm.ResumeOptions{}))
	requireReplicated(resumed.pipeline, "after-restored-resume")

	// Then every later checkpoint still holds the mapping, and the target
	// database holds every document: each was waited for above, and a
	// restored migration that applies one again replaces it in place.
	requireSaved(pcsm.StateRunning)
	requireArrived(resumed.pipeline,
		"cloned", "after-clone", "while-paused", "after-resume", "after-restore", "after-restored-resume")
	count, err = mapped.CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	require.Equal(t, int64(6), count)
}
