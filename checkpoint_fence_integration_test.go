//go:build integration

package main //nolint:testpackage // Exercise the checkpoint fence against the real document.

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/percona/percona-clustersync-mongodb/config"
	"github.com/percona/percona-clustersync-mongodb/ha"
	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/pcsm"
)

// A tenure whose fence finds the checkpoint fenced at a newer lease term ends
// without restoring anything, and the lease the instance still holds is
// advanced above the tenure's lease term for the tenure that follows.
//
//nolint:paralleltest // The recovery integration suite shares one checkpoint document.
func TestTenureFencedByNewerCheckpointEnds(t *testing.T) {
	target := recoveryTestClient(t)
	defer func() { require.NoError(t, target.Disconnect(t.Context())) }()

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	leaseColl := target.Database(config.PCSMDatabase).Collection(config.LeaseCollection)
	require.NoError(t, leaseColl.Drop(ctx))
	require.NoError(t, recoveryColl(target).Drop(ctx))

	// Given: a checkpoint fenced at lease term 5.
	other := pcsm.New(ctx, target, target, mdb.ServerVersion{}, false, false)
	failed, err := bson.Marshal(bson.D{{"state", pcsm.StateFailed}})
	require.NoError(t, err)
	require.NoError(t, other.Recover(ctx, failed))
	require.ErrorIs(t, Restore(ctx, target, other, 5, "pcsm-other"), errNoCheckpoint)
	require.NoError(t, DoCheckpoint(ctx, target, other, 5, "pcsm-other"))

	// And: this instance takes the lease, at lease term 1. Its checkpoint fences go
	// through a client that holds the first one until the tenure is captured.
	monitor, release := holdFirstFence(t, nil)
	claiming, err := mongo.Connect(options.Client().ApplyURI(recoveryMongo(t)).SetMonitor(monitor))
	require.NoError(t, err)
	defer func() { require.NoError(t, claiming.Disconnect(t.Context())) }()

	instance, err := ha.JoinGroup(ctx, target, ha.InstanceOptions{InstanceID: "pcsm-fenced", Group: "g"})
	require.NoError(t, err)
	defer func() { require.NoError(t, instance.Stop(t.Context())) }()
	s := &server{
		cfg:           &config.Config{RecoveryCheckpointInterval: time.Hour},
		sourceCluster: claiming,
		targetCluster: claiming,
		instance:      instance,
	}
	observe := s.holdingObserver(ctx)
	defer closeTenure(ctx, s)
	defer release()

	// When: the first lease tick opens a tenure at lease term 1, whose fence is
	// rejected by the stored lease term.
	instance.FirstLeaseTick(ctx, observe)
	fenced := currentTenure(s)
	require.NotNil(t, fenced, "holding at lease term 1 must open a tenure")
	require.Equal(t, ha.LeaseTerm(1), fenced.term)
	release()

	select {
	case <-fenced.ctx.Done():
	case <-ctx.Done():
		require.FailNow(t, "the fenced tenure did not end", "%v", ctx.Err())
	}

	// Then: the tenure is over without a restore, and the instance is STANDBY.
	require.Nil(t, currentTenure(s), "a fenced tenure must end")
	require.Equal(t, pcsm.State(pcsm.StateIdle), fenced.pipeline.Status(ctx).State)
	role, _ := instance.CurrentRole()
	require.Equal(t, ha.RoleStandby, role)
	require.Equal(t, ha.LeaseTerm(2), s.minTerm)
	require.Equal(t, int64(5), readCheckpoint(t, ctx, target).Term, "a rejected fence must not touch the document")

	// And: the next lease attempt, which still holds the lease at lease term 1,
	// advances it for the next tenure and opens nothing.
	instance.FirstLeaseTick(ctx, observe)
	require.Nil(t, currentTenure(s), "holding below minTerm must not open a tenure")

	var lease ha.Lease
	require.NoError(t, leaseColl.FindOne(ctx, bson.D{{"_id", ha.LeaseID}}).Decode(&lease))
	require.Equal(t, "pcsm-fenced", lease.InstanceID)
	require.Equal(t, ha.LeaseTerm(2), lease.Term, "the lease term must move above the fenced tenure's")
}

// The fence orders a write of the ended tenure's lease term that is still on the
// wire. The write is the newest checkpoint of its lease term, since the writer that
// issued it never issued another: landing before the fence, it is the
// checkpoint the next tenure restores; landing after it, it is rejected. Either
// way the next tenure's restore and the stored checkpoint agree.
//
//nolint:paralleltest // The recovery integration suite shares one checkpoint document.
func TestFenceOrdersLateWriteOfEndedTerm(t *testing.T) {
	target := recoveryTestClient(t)
	defer func() { require.NoError(t, target.Disconnect(t.Context())) }()

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	snapshotOf := func(state pcsm.State) bson.Raw {
		t.Helper()

		pipeline := pcsm.New(ctx, target, target, mdb.ServerVersion{}, false, false)
		data, err := bson.Marshal(bson.D{{"state", state}})
		require.NoError(t, err)
		require.NoError(t, pipeline.Recover(ctx, data))

		snapshot, err := pipeline.Checkpoint(ctx)
		require.NoError(t, err)

		return snapshot
	}
	storedState := func() string {
		return readCheckpoint(t, ctx, target).Data.Lookup("state").StringValue()
	}

	tests := []struct {
		name        string
		landsBefore bool
		wantState   pcsm.State
	}{
		{name: "lands before the fence and is restored", landsBefore: true, wantState: pcsm.StateFinalized},
		{name: "lands after the fence and is rejected", landsBefore: false, wantState: pcsm.StateFinalizing},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.NoError(t, recoveryColl(target).Drop(ctx))

			// Given: the checkpoint is fenced at lease term 1 and saves finalizing.
			// Model an ended tenure's next write, saving finalized, by issuing
			// it before or after the next tenure's fence below.
			saved := staticRecoverable{data: snapshotOf(pcsm.StateFinalizing)}
			require.ErrorIs(t, Restore(ctx, target, saved, 1, "pcsm-old"), errNoCheckpoint)
			require.NoError(t, DoCheckpoint(ctx, target, saved, 1, "pcsm-old"))
			late := staticRecoverable{data: snapshotOf(pcsm.StateFinalized)}

			if tt.landsBefore {
				require.NoError(t, DoCheckpoint(ctx, target, late, 1, "pcsm-old"))
			}

			// When: the tenure at lease term 2 fences the checkpoint and restores it.
			next := pcsm.New(ctx, target, target, mdb.ServerVersion{}, false, false)
			require.NoError(t, Restore(ctx, target, next, 2, "pcsm-new"))

			if !tt.landsBefore {
				require.ErrorIs(t, DoCheckpoint(ctx, target, late, 1, "pcsm-old"), errCheckpointFenced,
					"a write of the ended lease term landing after the fence must be rejected")
			}

			// Then: the stored checkpoint is what the tenure at lease term 2 restored.
			require.Equal(t, tt.wantState, next.Status(ctx).State)
			require.Equal(t, string(tt.wantState), storedState())
			cp := readCheckpoint(t, ctx, target)
			require.Equal(t, int64(2), cp.Term)
			require.Equal(t, "pcsm-new", cp.InstanceID)
		})
	}
}
