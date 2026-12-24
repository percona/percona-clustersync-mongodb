//go:build integration

package ha //nolint:testpackage

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/percona/percona-clustersync-mongodb/config"
)

func leaseCollection(client *mongo.Client) *mongo.Collection {
	return client.Database(config.PCSMDatabase).Collection(config.LeaseCollection)
}

// cleanLease drops the lease collection so each test starts from a known baseline.
func cleanLease(t *testing.T, ctx context.Context, client *mongo.Client) {
	t.Helper()

	require.NoError(t, leaseCollection(client).Drop(ctx))
}

// newLeaseInstanceForTest joins the PCSM group for instanceID, mirroring production
// wiring. The refresh loop is stopped on test cleanup.
func newLeaseInstanceForTest(t *testing.T, ctx context.Context, client *mongo.Client, instanceID string) *Instance {
	t.Helper()

	m, err := JoinGroup(ctx, client, InstanceOptions{InstanceID: instanceID, Group: "group-a"})
	require.NoError(t, err)
	t.Cleanup(func() { _ = m.Stop(ctx) })

	return m
}

// forceExpireLease moves expiresAt into the past so the lease is immediately
// acquirable, keeping PCSM failover tests deterministic without sleeping a full TTL.
func forceExpireLease(t *testing.T, ctx context.Context, client *mongo.Client) {
	t.Helper()

	res, err := leaseCollection(client).UpdateOne(
		ctx,
		bson.D{{"_id", LeaseID}},
		mongo.Pipeline{
			{{"$set", bson.D{{"expiresAt", bson.D{{"$subtract", bson.A{"$$NOW", config.LeaseTTL.Milliseconds()}}}}}}},
		},
	)
	require.NoError(t, err)
	require.Equal(t, int64(1), res.MatchedCount, "lease document should exist to expire")
}

func readLease(t *testing.T, ctx context.Context, client *mongo.Client) Lease {
	t.Helper()

	var lease Lease
	err := leaseCollection(client).FindOne(ctx, bson.D{{"_id", LeaseID}}).Decode(&lease)
	require.NoError(t, err)

	return lease
}

func TestLeaseSingleAcquirer(t *testing.T) {
	ctx := t.Context()
	client := connectToMongoDB(t)
	defer func() { _ = client.Disconnect(ctx) }()

	cleanLease(t, ctx, client)

	m := newLeaseInstanceForTest(t, ctx, client, "pcsm-solo")

	att, err := m.tryAcquireOrRenew(ctx)
	require.NoError(t, err)
	assert.True(t, att.Acquired, "the only instance should win the lease")
	assert.Equal(t, LeaseTerm(1), att.Term, "first acquisition should be lease term 1")

	lease := readLease(t, ctx, client)
	assert.Equal(t, "pcsm-solo", lease.InstanceID)
	assert.Equal(t, "group-a", lease.Group)
	assert.Equal(t, LeaseTerm(1), lease.Term)
	assert.False(t, lease.ExpiresAt.IsZero(), "expiresAt should be stamped by the server")
}

func TestLeaseRenewKeepsTerm(t *testing.T) {
	ctx := t.Context()
	client := connectToMongoDB(t)
	defer func() { _ = client.Disconnect(ctx) }()

	cleanLease(t, ctx, client)

	m := newLeaseInstanceForTest(t, ctx, client, "pcsm-renew")

	att, err := m.tryAcquireOrRenew(ctx)
	require.NoError(t, err)
	require.True(t, att.Acquired)
	require.Equal(t, LeaseTerm(1), att.Term)

	first := readLease(t, ctx, client)

	for range 3 {
		att, err = m.tryAcquireOrRenew(ctx)
		require.NoError(t, err)
		assert.True(t, att.Acquired, "the holder should keep renewing")
		assert.Equal(t, LeaseTerm(1), att.Term, "renewal must not bump the lease term")
	}

	latest := readLease(t, ctx, client)
	assert.Equal(t, first.ElectionDate, latest.ElectionDate, "electionDate is preserved across renewals")
	assert.False(t, latest.ExpiresAt.Before(first.ExpiresAt), "expiresAt should advance on renewal")
}

//nolint:paralleltest // The HA integration suite shares one lease document.
func TestLeaseConfiguredTTLExpiry(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	client := connectToMongoDB(t)
	defer func() { require.NoError(t, client.Disconnect(t.Context())) }()
	cleanLease(t, ctx, client)

	m, err := JoinGroup(ctx, client, InstanceOptions{InstanceID: "ttl-owner", LeaseTTL: time.Minute})
	require.NoError(t, err)
	defer func() { require.NoError(t, m.Stop(t.Context())) }()

	require.NoError(t, m.tryInsertLease(ctx))
	bootstrap := readLease(t, ctx, client)
	require.Equal(t, time.Minute, bootstrap.ExpiresAt.Sub(bootstrap.ElectionDate))

	att, err := m.tryAcquireOrRenew(ctx)
	require.NoError(t, err)
	require.True(t, att.Acquired)
	cursor, err := leaseCollection(client).Aggregate(ctx, mongo.Pipeline{
		{{"$project", bson.D{{"remaining", bson.D{{"$subtract", bson.A{"$expiresAt", "$$NOW"}}}}}}},
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, cursor.Close(ctx)) }()
	require.True(t, cursor.Next(ctx))
	var remaining struct {
		Milliseconds int64 `bson:"remaining"`
	}
	require.NoError(t, cursor.Decode(&remaining))
	require.InDelta(t, int64(60000), remaining.Milliseconds, 3000)
}

//nolint:paralleltest // Both cases exercise the suite's shared lease document.
func TestLeaseMixedTTLStoredExpiry(t *testing.T) {
	for _, tc := range []struct {
		name    string
		holder  time.Duration
		standby time.Duration
	}{
		{name: "long holder short standby", holder: time.Minute, standby: 10 * time.Second},
		{name: "short holder long standby", holder: 10 * time.Second, standby: time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), tc.holder+15*time.Second)
			defer cancel()
			client := connectToMongoDB(t)
			defer func() { require.NoError(t, client.Disconnect(t.Context())) }()
			cleanLease(t, ctx, client)

			holder, err := JoinGroup(ctx, client, InstanceOptions{InstanceID: "owner", LeaseTTL: tc.holder})
			require.NoError(t, err)
			defer func() { require.NoError(t, holder.Stop(t.Context())) }()
			standby, err := JoinGroup(ctx, client, InstanceOptions{InstanceID: "standby", LeaseTTL: tc.standby})
			require.NoError(t, err)
			defer func() { require.NoError(t, standby.Stop(t.Context())) }()
			att, err := holder.tryAcquireOrRenew(ctx)
			require.NoError(t, err)
			require.True(t, att.Acquired)
			original := readLease(t, ctx, client)

			att, err = standby.tryAcquireOrRenew(ctx)
			require.NoError(t, err)
			require.False(t, att.Acquired, "an unexpired lease cannot be taken")
			require.EventuallyWithT(t, func(c *assert.CollectT) {
				att, err := standby.tryAcquireOrRenew(ctx)
				require.NoError(c, err)
				require.True(c, att.Acquired)
			}, tc.holder+5*time.Second, 100*time.Millisecond)

			taken := readLease(t, ctx, client)
			require.Equal(t, "standby", taken.InstanceID)
			require.Equal(t, original.Term+1, taken.Term)
			require.False(t, taken.ElectionDate.Before(original.ExpiresAt),
				"the new holder's server timestamp must not precede the stored expiry")
			require.Equal(t, tc.standby, taken.ExpiresAt.Sub(taken.ElectionDate))
		})
	}
}

// AdvanceTerm changes the lease term only for the holder. It can raise the
// lease term but not lower it, and renewal preserves the new value.
func TestAdvanceTermOnlyForHolder(t *testing.T) {
	ctx := t.Context()
	client := connectToMongoDB(t)
	defer func() { _ = client.Disconnect(ctx) }()

	cleanLease(t, ctx, client)

	holder := newLeaseInstanceForTest(t, ctx, client, "pcsm-owner")
	other := newLeaseInstanceForTest(t, ctx, client, "pcsm-other")

	advanced, err := holder.AdvanceTerm(ctx, 5)
	require.NoError(t, err)
	assert.False(t, advanced, "no lease to advance before the first acquisition")

	att, err := holder.tryAcquireOrRenew(ctx)
	require.NoError(t, err)
	require.True(t, att.Acquired)
	require.Equal(t, LeaseTerm(1), att.Term)

	advanced, err = other.AdvanceTerm(ctx, 5)
	require.NoError(t, err)
	assert.False(t, advanced, "a non-holder must not advance the lease")
	assert.Equal(t, LeaseTerm(1), readLease(t, ctx, client).Term)

	advanced, err = holder.AdvanceTerm(ctx, 5)
	require.NoError(t, err)
	assert.True(t, advanced)
	assert.Equal(t, LeaseTerm(5), readLease(t, ctx, client).Term)

	advanced, err = holder.AdvanceTerm(ctx, 3)
	require.NoError(t, err)
	assert.True(t, advanced, "already at or past the floor still counts as held at that lease term")
	assert.Equal(t, LeaseTerm(5), readLease(t, ctx, client).Term, "the lease term never goes backwards")

	att, err = holder.tryAcquireOrRenew(ctx)
	require.NoError(t, err)
	assert.True(t, att.Acquired)
	assert.Equal(t, LeaseTerm(5), att.Term, "the holder renews at the advanced lease term")
}

func TestLeaseContentionExactlyOneActive(t *testing.T) {
	ctx := t.Context()
	client := connectToMongoDB(t)
	defer func() { _ = client.Disconnect(ctx) }()

	cleanLease(t, ctx, client)

	const n = 5

	winners := 0
	for i := range n {
		m := newLeaseInstanceForTest(t, ctx, client, "pcsm-contender-"+string(rune('a'+i)))

		att, err := m.tryAcquireOrRenew(ctx)
		require.NoError(t, err)
		if att.Acquired {
			winners++
		}
	}

	assert.Equal(t, 1, winners, "exactly one contender should hold the lease")

	lease := readLease(t, ctx, client)
	assert.Equal(t, LeaseTerm(1), lease.Term, "a single contested acquisition is lease term 1")
}

func TestLeaseFailoverBumpsTerm(t *testing.T) {
	ctx := t.Context()
	client := connectToMongoDB(t)
	defer func() { _ = client.Disconnect(ctx) }()

	cleanLease(t, ctx, client)

	active := newLeaseInstanceForTest(t, ctx, client, "pcsm-active")
	standby := newLeaseInstanceForTest(t, ctx, client, "pcsm-standby")

	att, err := active.tryAcquireOrRenew(ctx)
	require.NoError(t, err)
	require.True(t, att.Acquired)
	require.Equal(t, LeaseTerm(1), att.Term)

	// While the holder's lease is valid, the contender cannot acquire it.
	att, err = standby.tryAcquireOrRenew(ctx)
	require.NoError(t, err)
	require.False(t, att.Acquired, "standby must not win while the lease is valid")

	// Simulate the holder dying: force the lease to expire, then the contender
	// acquires it with an incremented lease term.
	forceExpireLease(t, ctx, client)

	att, err = standby.tryAcquireOrRenew(ctx)
	require.NoError(t, err)
	assert.True(t, att.Acquired, "standby should win after the lease expires")
	assert.Equal(t, LeaseTerm(2), att.Term, "a PCSM failover must bump the lease term")

	lease := readLease(t, ctx, client)
	assert.Equal(t, "pcsm-standby", lease.InstanceID)
}

func TestLeaseReleaseFreesPromptly(t *testing.T) {
	ctx := t.Context()
	client := connectToMongoDB(t)
	defer func() { _ = client.Disconnect(ctx) }()

	cleanLease(t, ctx, client)

	active := newLeaseInstanceForTest(t, ctx, client, "pcsm-active")
	standby := newLeaseInstanceForTest(t, ctx, client, "pcsm-standby")

	att, err := active.tryAcquireOrRenew(ctx)
	require.NoError(t, err)
	require.True(t, att.Acquired)

	require.NoError(t, active.Release(ctx))

	// After release the lease is immediately acquirable without waiting TTL.
	att, err = standby.tryAcquireOrRenew(ctx)
	require.NoError(t, err)
	assert.True(t, att.Acquired, "standby should win immediately after the active releases")
	assert.Equal(t, LeaseTerm(2), att.Term, "the post-release acquisition is a fresh win")
}

func TestLeaseLosingContenderDoesNotAcquire(t *testing.T) {
	ctx := t.Context()
	client := connectToMongoDB(t)
	defer func() { _ = client.Disconnect(ctx) }()

	cleanLease(t, ctx, client)

	// Another instance holds an unexpired lease.
	holder := newLeaseInstanceForTest(t, ctx, client, "pcsm-owner")
	att, err := holder.tryAcquireOrRenew(ctx)
	require.NoError(t, err)
	require.True(t, att.Acquired)

	// A contender that reached the re-renew step sees no match: the lease is
	// held by another instance and unexpired.
	contender := newLeaseInstanceForTest(t, ctx, client, "pcsm-contender")
	att, matched, err := contender.tryTakeOrRenewExisting(ctx)
	require.NoError(t, err)
	assert.False(t, matched, "foreign unexpired lease must not match the take/renew filter")
	assert.False(t, att.Acquired, "not-matched must report not-acquired")

	// End-to-end: the contender loses and reports not-acquired with no error.
	att, err = contender.tryAcquireOrRenew(ctx)
	require.NoError(t, err)
	assert.False(t, att.Acquired, "a losing contender must report not-acquired")

	// The holder keeps the lease.
	lease := readLease(t, ctx, client)
	assert.Equal(t, "pcsm-owner", lease.InstanceID)
}

func TestLeaseFirstTickReportsHolding(t *testing.T) {
	ctx := t.Context()
	client := connectToMongoDB(t)
	defer func() { _ = client.Disconnect(ctx) }()

	cleanLease(t, ctx, client)

	m := newLeaseInstanceForTest(t, ctx, client, "pcsm-run")

	// FirstLeaseTick settles holding synchronously, as at startup.
	var reports []Holding
	m.FirstLeaseTick(ctx, func(o Holding) { reports = append(reports, o) })

	assert.Equal(t, []Holding{{Held: true, Term: 1}}, reports, "the sole instance holds the lease at lease term 1")
	assert.True(t, m.held)
}
