package ha //nolint:testpackage // Drives the unexported leaseTick.

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/drivertest"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/xoptions"

	"github.com/percona/percona-clustersync-mongodb/config"
	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/log"
)

// recorder collects the holding a lease attempt reported.
type recorder struct {
	reports []Holding
}

func (r *recorder) observe(o Holding) { r.reports = append(r.reports, o) }

func TestLeaseTickErrorGrace(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		held    bool
		expired bool
		want    []Holding
	}{
		{name: "held within deadline", held: true, want: nil},
		{name: "held past deadline", held: true, expired: true, want: []Holding{{}}},
		{name: "not held", want: []Holding{{}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			m := newTestLeaseInstance()
			m.held = tt.held
			m.leaseDeadline = time.Now().Add(time.Hour)
			if tt.expired {
				m.leaseDeadline = time.Unix(1, 0)
			}
			deadline := m.leaseDeadline
			m.acquire = func(context.Context) (leaseAttempt, error) {
				return leaseAttempt{}, errors.New("target unavailable")
			}

			var rec recorder
			m.leaseTick(t.Context(), testLogger(), rec.observe)

			assert.Equal(t, tt.want, rec.reports)
			assert.Equal(t, deadline, m.leaseDeadline, "errors must not extend the deadline")
			assert.Equal(t, len(tt.want) == 0 && tt.held, m.held)
		})
	}
}

func TestLeaseTickBoundsHeldAttempt(t *testing.T) {
	t.Parallel()

	m := newTestLeaseInstance()
	m.held = true
	m.leaseDeadline = time.Now().Add(time.Hour)
	called := false
	m.acquire = func(ctx context.Context) (leaseAttempt, error) {
		called = true
		deadline, ok := ctx.Deadline()
		require.True(t, ok, "an attempt while holding the lease must carry a deadline")
		assert.False(t, deadline.After(m.leaseDeadline))

		return leaseAttempt{}, errors.New("target unavailable")
	}

	var rec recorder
	m.leaseTick(t.Context(), testLogger(), rec.observe)
	assert.True(t, called)
	assert.Empty(t, rec.reports)
}

func TestLeaseTickSuccessfulAttemptAdvancesDeadline(t *testing.T) {
	t.Parallel()

	for _, held := range []bool{false, true} {
		t.Run(map[bool]string{false: "not held", true: "held"}[held], func(t *testing.T) {
			t.Parallel()

			m := newTestLeaseInstance()
			m.held = held
			m.leaseDeadline = time.Now().Add(config.LeaseTTL / 2)
			previous := m.leaseDeadline
			var receivedAt time.Time
			m.acquire = func(context.Context) (leaseAttempt, error) {
				receivedAt = time.Now()

				return leaseAttempt{Acquired: true, Term: 7}, nil
			}

			var rec recorder
			before := time.Now()
			m.FirstLeaseTick(t.Context(), rec.observe)

			assert.Equal(t, []Holding{{Held: true, Term: 7}}, rec.reports)
			assert.True(t, m.held)
			assert.True(t, m.leaseDeadline.After(previous))
			assert.False(t, m.leaseDeadline.Before(before.Add(config.LeaseTTL)))
			assert.False(t, m.leaseDeadline.After(receivedAt.Add(config.LeaseTTL)))
		})
	}
}

func TestLeaseTTLNormalizationAndDeadline(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		ttl     time.Duration
		want    time.Duration
		wantErr bool
	}{
		{name: "default", want: 10 * time.Second},
		{name: "configured", ttl: time.Minute, want: time.Minute},
		{name: "truncated", ttl: 10*time.Second + 900*time.Microsecond, want: 10 * time.Second},
		{name: "negative rejected", ttl: -time.Second, wantErr: true},
		{name: "sub-millisecond rejected", ttl: 500 * time.Microsecond, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				reply := bson.D{{"ok", 1}, {"n", 1}}
				opts := options.Client()
				require.NoError(t, xoptions.SetInternalClientOptions(opts, "deployment",
					drivertest.NewMockDeployment(reply, reply)))
				client, err := mongo.Connect(opts)
				require.NoError(t, err)
				defer func() { require.NoError(t, client.Disconnect(t.Context())) }()

				m, err := JoinGroup(t.Context(), client, InstanceOptions{LeaseTTL: tc.ttl})
				if tc.wantErr {
					require.ErrorContains(t, err, "below the minimum 10s")

					return
				}
				require.NoError(t, err)
				require.NoError(t, m.Stop(t.Context()))
				require.Equal(t, tc.want, m.leaseTTL)
				m.acquire = func(context.Context) (leaseAttempt, error) {
					return leaseAttempt{Acquired: true, Term: 1}, nil
				}
				started := time.Now()
				m.FirstLeaseTick(t.Context(), func(Holding) {})
				require.Equal(t, started.Add(tc.want), m.leaseDeadline)
			})
		})
	}
}

func TestLeaseTickLostLeaseReportsAtOnce(t *testing.T) {
	t.Parallel()

	m := newTestLeaseInstance()
	m.held = true
	m.leaseDeadline = time.Now().Add(time.Hour)

	var rec recorder
	m.leaseTick(t.Context(), testLogger(), rec.observe)

	assert.Equal(t, []Holding{{}}, rec.reports, "a lost lease is reported before the deadline")
	assert.False(t, m.held)
}

func TestLeaseTickExpiredAttemptCannotAcquire(t *testing.T) {
	t.Parallel()

	m := newTestLeaseInstance()
	m.held = true
	m.leaseDeadline = time.Unix(1, 0)
	m.acquire = func(ctx context.Context) (leaseAttempt, error) {
		require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)

		return leaseAttempt{Acquired: true, Term: 7}, nil
	}

	var rec recorder
	m.leaseTick(t.Context(), testLogger(), rec.observe)

	assert.Equal(t, []Holding{{}}, rec.reports, "an attempt past the deadline cannot establish holding")
	assert.False(t, m.held)
}

func TestLeaseTickCanceledReportsNothing(t *testing.T) {
	t.Parallel()

	m := newTestLeaseInstance()
	m.held = true
	m.leaseDeadline = time.Now().Add(time.Hour)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	var rec recorder
	m.leaseTick(ctx, testLogger(), rec.observe)

	assert.Empty(t, rec.reports, "cancellation is shutdown, not a loss")
	assert.True(t, m.held)
}

func TestLeaseTickReportsEveryAttempt(t *testing.T) {
	t.Parallel()

	m := newTestLeaseInstance()
	m.acquire = func(context.Context) (leaseAttempt, error) {
		return leaseAttempt{Acquired: true, Term: 1}, nil
	}

	var rec recorder
	for range 3 {
		m.leaseTick(t.Context(), testLogger(), rec.observe)
	}

	assert.Equal(t, []Holding{{Held: true, Term: 1}, {Held: true, Term: 1}, {Held: true, Term: 1}}, rec.reports,
		"holding is a level: every attempt reports it, unchanged or not")
}

func TestRunLeaseExpiresWithoutRenewal(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		m := newTestLeaseInstance()
		m.held = true
		m.leaseDeadline = time.Unix(1, 0)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		reports := make(chan Holding, 1)
		started := time.Now()
		go func() {
			defer close(done)
			m.RunLease(ctx, func(o Holding) { reports <- o })
		}()
		t.Cleanup(func() {
			cancel()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Error("lease loop did not stop after cancellation")
			}
		})

		select {
		case o := <-reports:
			assert.Equal(t, Holding{}, o)
			assert.Equal(t, started, time.Now(), "expiry must not wait for the renewal ticker")
		case <-time.After(5 * time.Second):
			t.Fatal("lease deadline did not report the lease lost")
		}
	})
}

func TestInstanceInfoDefaultRole(t *testing.T) {
	t.Parallel()

	m := newTestLeaseInstance()

	role, term := m.CurrentRole()
	assert.Equal(t, RoleStandby, role, "default role should be STANDBY")
	assert.Equal(t, LeaseTerm(0), term, "default lease term should be 0")
}

// newTestLeaseInstance builds an in-memory Instance for lease logic. It does
// not touch MongoDB and never starts the loop.
func newTestLeaseInstance() *Instance {
	m := newTestInstance()
	m.instanceID = "pcsm-test"
	m.group = "group-a"
	m.leaseTTL = config.LeaseTTL
	m.acquire = func(context.Context) (leaseAttempt, error) {
		return leaseAttempt{}, nil
	}

	return m
}

func testLogger() log.Logger {
	return log.New("ha:lease:test")
}
