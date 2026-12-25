package ha

import (
	"context"
	"os"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/percona/percona-clustersync-mongodb/config"
	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/log"
	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/metrics"
)

// InstanceOptions configures this instance's participation in the PCSM group.
type InstanceOptions struct {
	// InstanceID uniquely identifies this PCSM process. If empty, a random
	// UUID is generated.
	InstanceID string
	// Host is the host the instance is reachable on (advisory; used for the
	// instance list).
	Host string
	// Port is the HTTP server port (advisory; used for the instance list).
	Port int
	// PCSMVersion is the build version reported in the liveness document.
	PCSMVersion string
	// Group is an advisory label for the PCSM group this instance joins.
	Group string
	// LeaseTTL is the lease validity duration. Zero uses config.LeaseTTL.
	LeaseTTL time.Duration
}

// Instance is this instance's participation in the PCSM group. It owns the
// instance identity, refreshes the instance's liveness document on a timer so
// other instances can discover it and detect liveness, and runs the lease
// loop that reports holding to its observer. The role it advertises is the
// one the observer derived from that holding; Instance never decides it.
type Instance struct {
	target     *mongo.Client
	instanceID string
	host       string
	port       int
	version    string
	group      string
	leaseTTL   time.Duration
	startedAt  time.Time
	cancel     context.CancelFunc

	// mu guards role, term, and leaseCancel.
	mu sync.Mutex
	// leaseCancel cancels the lease loop started by RunLease.
	leaseCancel context.CancelFunc
	// role and term are the advertised role and lease term; see SetRole.
	role Role
	term LeaseTerm

	// held is whether the last reported holding held the lease, and
	// leaseDeadline a conservative, monotonic bound on that holding. Only the
	// lease loop (and FirstLeaseTick before it starts) accesses them.
	held          bool
	leaseDeadline time.Time
	// acquire is set before the lease loop starts; tests inject an in-memory attempt.
	acquire func(context.Context) (leaseAttempt, error)

	// beatNow signals the refresh loop to write an immediate heartbeat so a
	// role change lands in the liveness document without waiting for the next tick.
	beatNow chan struct{}
}

// NewInstanceID returns a fresh random instance identifier.
func NewInstanceID() string {
	return "pcsm-" + uuid.NewString()
}

// JoinGroup writes the initial liveness document and starts the periodic
// refresh loop, joining this instance to the PCSM group. The returned Instance's
// Stop method cancels the loop and removes the liveness document.
func JoinGroup(ctx context.Context, target *mongo.Client, opts InstanceOptions) (*Instance, error) {
	instanceID := opts.InstanceID
	if instanceID == "" {
		instanceID = NewInstanceID()
	}

	host := opts.Host
	if host == "" {
		host, _ = os.Hostname()
	}

	leaseTTL := opts.LeaseTTL
	if leaseTTL == 0 {
		leaseTTL = config.LeaseTTL
	}
	if leaseTTL < config.LeaseTTL {
		return nil, errors.Errorf("lease TTL %s is below the minimum %s", leaseTTL, config.LeaseTTL)
	}
	// One millisecond-granular value for both clocks: the local deadline adds
	// the duration, the stored expiry adds its millisecond count.

	m := &Instance{
		target:     target,
		instanceID: instanceID,
		host:       host,
		port:       opts.Port,
		version:    opts.PCSMVersion,
		group:      opts.Group,
		leaseTTL:   leaseTTL.Truncate(time.Millisecond),
		startedAt:  time.Now().UTC(),
		role:       RoleStandby,
		term:       0,
		beatNow:    make(chan struct{}, 1),
	}
	m.acquire = m.tryAcquireOrRenew

	err := m.beat(ctx)
	if err != nil {
		return nil, errors.Wrap(err, "initial heartbeat")
	}

	loopCtx, cancel := context.WithCancel(ctx)
	m.cancel = cancel

	go m.run(loopCtx)

	log.New("ha:instance").With(log.String("instanceId", instanceID)).Info("Joined PCSM group")

	return m, nil
}

// InstanceID returns this instance's identifier.
func (m *Instance) InstanceID() string { return m.instanceID }

// Group returns the name of the PCSM group this instance joined.
func (m *Instance) Group() string { return m.group }

// LeaseTTL returns the effective lease validity duration, in whole milliseconds.
func (m *Instance) LeaseTTL() time.Duration { return m.leaseTTL }

// SetRole updates the advertised role and lease term, signals a heartbeat to
// publish them in the liveness document, and updates the HA gauges under the lock so the
// gauges never report a transition out of the order it was recorded. It
// returns true when the role changed, which is what the transition counter
// counts. The observer of lease holding is the only caller that decides
// a role; Instance only advertises it.
func (m *Instance) SetRole(role Role, term LeaseTerm) bool {
	m.mu.Lock()
	transitioned := m.role != role
	m.role = role
	m.term = term

	metrics.SetHARoleAndTerm(role == RoleActive, int64(term))
	if transitioned {
		metrics.IncHARoleTransitions()
	}
	m.mu.Unlock()

	// Non-blocking nudge; if a beat is already pending, this is a no-op.
	select {
	case m.beatNow <- struct{}{}:
	default:
	}

	return transitioned
}

// CurrentRole returns the role and lease term this instance currently advertises.
func (m *Instance) CurrentRole() (Role, LeaseTerm) {
	return m.currentRole()
}

// RunLease runs the lease loop, through which this instance competes for the
// lease, until ctx is canceled or Release is called. The holding each
// attempt establishes is reported to observe.
func (m *Instance) RunLease(ctx context.Context, observe Observer) {
	loopCtx, cancel := context.WithCancel(ctx)

	m.mu.Lock()
	m.leaseCancel = cancel
	m.mu.Unlock()

	m.runLease(loopCtx, observe)
}

// Release stops the lease loop and best-effort releases the lease (if held)
// so a STANDBY can become ACTIVE without waiting for the TTL. Use it on shutdown;
// the instance no longer competes afterwards.
func (m *Instance) Release(ctx context.Context) error {
	m.mu.Lock()
	cancel := m.leaseCancel
	m.mu.Unlock()

	if cancel != nil {
		cancel()
	}

	return m.releaseLease(ctx)
}

// RelinquishLease gives up the lease (if held) without stopping the lease
// loop, so the instance keeps competing. Use it when an instance cannot
// currently act as ACTIVE (e.g. failed to restore after becoming ACTIVE) but should
// remain a viable STANDBY. The next attempt reports the resulting holding.
func (m *Instance) RelinquishLease(ctx context.Context) error {
	return m.releaseLease(ctx)
}

func (m *Instance) currentRole() (Role, LeaseTerm) {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.role, m.term
}

func (m *Instance) run(ctx context.Context) {
	lg := log.New("ha:instance")

	ticker := time.NewTicker(config.InstanceHeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			lg.Info("Instance heartbeat canceled")

			return

		case <-ticker.C:
		case <-m.beatNow:
		}

		err := m.beat(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return
			}

			lg.Error(err, "beat")
		}
	}
}

// beat upserts this instance's liveness document, stamping lastHeartbeat with the
// server clock ($$NOW) so staleness checks do not depend on client clocks.
func (m *Instance) beat(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, config.HAOperationTimeout)
	defer cancel()

	role, term := m.currentRole()

	// Aggregation-pipeline update so $$NOW resolves on the server.
	update := mongo.Pipeline{
		{{"$set", bson.D{
			{fieldGroup, m.group},
			{"host", m.host},
			{"port", m.port},
			{"role", role},
			{fieldTerm, term},
			{"pcsmVersion", m.version},
			{"startedAt", m.startedAt},
			{fieldLastHeartbeat, aggNow},
		}}},
	}

	err := mdb.RunWithRetry(ctx, func(ctx context.Context) error {
		_, err := instancesColl(m.target).UpdateOne(ctx,
			bson.D{{"_id", m.instanceID}},
			update,
			options.UpdateOne().SetUpsert(true),
		)

		return err //nolint:wrapcheck // Wrapped below, after the retries.
	}, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)

	return errors.Wrap(err, "heartbeat")
}

// Stop cancels the refresh loop and removes this instance's liveness document,
// leaving the PCSM group.
func (m *Instance) Stop(ctx context.Context) error {
	if m.cancel != nil {
		m.cancel()
	}

	err := mdb.RunWithRetry(ctx, func(ctx context.Context) error {
		_, err := instancesColl(m.target).DeleteOne(ctx, bson.D{{"_id", m.instanceID}})

		return err //nolint:wrapcheck // Wrapped below, after the retries.
	}, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)

	return errors.Wrap(err, "delete instance")
}

// Instances returns the live instances: documents whose lastHeartbeat is within the
// stale threshold, evaluated against the server clock ($$NOW).
func Instances(ctx context.Context, target *mongo.Client) ([]InstanceInfo, error) {
	pipeline := mongo.Pipeline{
		{{"$match", bson.D{
			{"$expr", bson.D{
				{"$gte", bson.A{
					"$" + fieldLastHeartbeat,
					bson.D{{"$subtract", bson.A{aggNow, config.StaleInstanceDuration.Milliseconds()}}},
				}},
			}},
		}}},
	}

	instances, err := mdb.RunWithRetryVal(ctx, func(ctx context.Context) ([]InstanceInfo, error) {
		cur, err := instancesColl(target).Aggregate(ctx, pipeline)
		if err != nil {
			return nil, errors.Wrap(err, "aggregate instances")
		}

		var out []InstanceInfo
		err = cur.All(ctx, &out)
		if err != nil {
			return nil, errors.Wrap(err, "decode instances")
		}

		return out, nil
	}, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)

	return instances, errors.Wrap(err, "list instances")
}

func instancesColl(target *mongo.Client) *mongo.Collection {
	return target.Database(config.PCSMDatabase).Collection(config.InstancesCollection)
}

// DeleteInstances removes all liveness documents and drops the collection an
// earlier version kept them in (config.LegacyMembersCollection). Used by
// reset.
func DeleteInstances(ctx context.Context, target *mongo.Client) error {
	err := mdb.RunWithRetry(ctx, func(ctx context.Context) error {
		_, err := instancesColl(target).DeleteMany(ctx, bson.D{})

		return err //nolint:wrapcheck // Wrapped below, after the retries.
	}, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)
	if err != nil {
		return errors.Wrap(err, "delete instances")
	}

	legacy := target.Database(config.PCSMDatabase).Collection(config.LegacyMembersCollection)
	err = mdb.RunWithRetry(ctx, func(ctx context.Context) error {
		return legacy.Drop(ctx)
	}, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)

	return errors.Wrap(err, "drop legacy members collection")
}
