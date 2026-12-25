package ha

import (
	"context"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/percona/percona-clustersync-mongodb/config"
	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/log"
	"github.com/percona/percona-clustersync-mongodb/mdb"
)

// Holding is what one lease attempt established: whether this instance
// holds the lease and, when it does, at which lease term. The lease loop reports it
// after every attempt that settles it, as a level, not a transition: an
// observer reconciles against the latest holding and never depends on
// having seen every change. A canceled attempt, or a failed one while the
// lease is held within its deadline, settles nothing and reports nothing.
type Holding struct {
	Held bool
	Term LeaseTerm
}

// Observer receives the holding each lease attempt established. The lease
// loop calls it synchronously, so the next attempt waits for it to return and
// an observer that ends work on a loss has done so before the next renewal.
type Observer func(Holding)

// runLease tries to acquire or renew the lease on every tick and reports the
// resulting holding, until ctx is canceled. The observer decides whether
// holding opens an ACTIVE tenure. MongoDB uses its server clock ($$NOW) for lease expiry.
// A local monotonic deadline bounds how long a holder can tolerate renewal
// errors before it reports the lease lost.
func (m *Instance) runLease(ctx context.Context, observe Observer) {
	lg := log.New("ha:lease").With(log.String("instanceId", m.instanceID))

	ticker := time.NewTicker(config.LeaseRenewInterval)
	defer ticker.Stop()

	expiry := time.NewTimer(0)
	defer expiry.Stop()

	for {
		var expiryCh <-chan time.Time
		if m.held {
			expiry.Reset(time.Until(m.leaseDeadline))
			expiryCh = expiry.C
		}

		select {
		case <-ctx.Done():
			lg.Info("Lease loop canceled")

			return

		case <-ticker.C:
			m.leaseTick(ctx, lg, observe)

		case <-expiryCh:
			lg.Warn("Lease deadline passed without a successful renewal")
			m.report(Holding{}, observe)
		}
	}
}

// FirstLeaseTick performs one synchronous acquire/renew attempt and reports
// its outcome. Called once at startup, before the HTTP server serves requests,
// so the observer can open a tenure before requests arrive. Without it a sole
// instance with an available lease would briefly report STANDBY and reject
// lifecycle requests. Subsequent attempts
// run in RunLease.
func (m *Instance) FirstLeaseTick(ctx context.Context, observe Observer) {
	lg := log.New("ha:lease").With(log.String("instanceId", m.instanceID))
	m.leaseTick(ctx, lg, observe)
}

// leaseAttempt is the outcome of a single acquire/renew attempt. Term is
// meaningful only when Acquired is true.
type leaseAttempt struct {
	Acquired bool
	Term     LeaseTerm
}

// leaseTick performs one acquire/renew attempt and reports the holding it
// established. A failed attempt while the lease is held and the local deadline
// has not passed reports nothing: holding is unchanged until the deadline.
func (m *Instance) leaseTick(ctx context.Context, lg log.Logger, observe Observer) {
	if m.held {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, m.leaseDeadline)
		defer cancel()
	}

	// Starting before the RPC makes this bound no later than server expiry,
	// without comparing the local wall clock to the server clock.
	sentAt := time.Now()
	att, err := m.acquire(ctx)
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}

		if m.held && time.Now().Before(m.leaseDeadline) {
			lg.With(log.String("error", err.Error()),
				log.String("leaseDeadline", m.leaseDeadline.Format(time.RFC3339Nano))).
				Warn("acquire or renew lease; retaining the lease within its deadline")

			return
		}

		lg.Error(err, "acquire or renew lease")
		m.report(Holding{}, observe)

		return
	}

	if att.Acquired {
		m.leaseDeadline = sentAt.Add(m.leaseTTL)
		m.report(Holding{Held: true, Term: att.Term}, observe)

		return
	}

	m.report(Holding{}, observe)
}

// report records the holding the lease loop established and hands it to
// the observer. Only the lease loop (and FirstLeaseTick before it starts)
// calls it.
func (m *Instance) report(o Holding, observe Observer) {
	m.held = o.Held
	observe(o)
}

// tryAcquireOrRenew acquires or renews the lease. Losing to another instance's
// unexpired lease is a non-acquired attempt with a nil error.
//
// Two steps, because MongoDB forbids $expr in an upsert predicate:
//  1. Take/renew an existing lease with a non-upsert update whose server-clock
//     $expr filter is "I hold it OR it has expired".
//  2. If nothing matched, bootstrap with an insert. Insert (not upsert) is
//     deliberate: a duplicate-key error is how a losing contender is detected,
//     without overwriting the current holder's lease.
func (m *Instance) tryAcquireOrRenew(ctx context.Context) (leaseAttempt, error) {
	ctx, cancel := context.WithTimeout(ctx, config.HAOperationTimeout)
	defer cancel()

	// Step 1 (common path): take or renew an existing lease.
	att, matched, err := m.tryTakeOrRenewExisting(ctx)
	if err != nil {
		return leaseAttempt{}, err
	}
	if matched {
		return att, nil
	}

	// Step 2: the lease is absent (bootstrap it) or held by another instance
	// (duplicate key -> we lose).
	err = m.tryInsertLease(ctx)
	if err != nil {
		if mongo.IsDuplicateKeyError(err) {
			return leaseAttempt{}, nil
		}

		return leaseAttempt{}, errors.Wrap(err, "bootstrap lease")
	}

	// Re-renew the freshly bootstrapped lease to finalize it with server-clock
	// timestamps; not acquiring means another instance took it in the meantime.
	att, matched, err = m.tryTakeOrRenewExisting(ctx)
	if err != nil {
		return leaseAttempt{}, err
	}
	if !matched {
		return leaseAttempt{}, nil
	}

	return att, nil
}

// tryInsertLease creates the lease document at lease term 1. A duplicate-key error
// (returned unwrapped) means the lease document already exists: a loss. The
// client-clock timestamps are provisional; the caller re-renews immediately to
// re-stamp them with the server clock.
func (m *Instance) tryInsertLease(ctx context.Context) error {
	now := time.Now().UTC()

	// A duplicate-key error is not transient: returned immediately, unwrapped.
	err := mdb.RunWithRetry(ctx, func(ctx context.Context) error {
		_, err := m.leaseColl().InsertOne(ctx, bson.D{
			{"_id", LeaseID},
			{fieldGroup, m.group},
			{fieldInstanceID, m.instanceID},
			{fieldTerm, int64(1)},
			{fieldElectionDate, now},
			{fieldExpiresAt, now.Add(m.leaseTTL)},
		})

		return err //nolint:wrapcheck // The caller checks for a duplicate key, then wraps.
	}, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)

	return err //nolint:wrapcheck // caller inspects for duplicate-key
}

// tryTakeOrRenewExisting updates an existing lease when this instance holds it
// or it has expired (per the server clock). matched=false means the lease is
// absent or held by another instance; the caller disambiguates. A match
// renews the lease for the same instance ID or acquires it for a different one.
func (m *Instance) tryTakeOrRenewExisting(ctx context.Context) (leaseAttempt, bool, error) {
	// Filter without upsert may use $expr/$$NOW: take when we hold it or it expired.
	filter := bson.D{{"_id", LeaseID}, {"$expr", bson.D{{"$or", bson.A{
		bson.D{{"$eq", bson.A{"$" + fieldInstanceID, m.instanceID}}},
		bson.D{{"$lte", bson.A{"$" + fieldExpiresAt, aggNow}}},
	}}}}}

	var (
		updatedLease Lease
		matched      bool
	)

	// ErrNoDocuments is the normal "filter did not match" outcome, not an error
	// to retry, so it is absorbed inside the closure.
	err := mdb.RunWithRetry(ctx, func(ctx context.Context) error {
		decodeErr := m.leaseColl().FindOneAndUpdate(
			ctx, filter, m.leaseUpdate(),
			options.FindOneAndUpdate().SetReturnDocument(options.After),
		).Decode(&updatedLease)
		if errors.Is(decodeErr, mongo.ErrNoDocuments) {
			matched = false

			return nil
		}
		if decodeErr != nil {
			return decodeErr //nolint:wrapcheck // Wrapped below, after the retries.
		}

		matched = true

		return nil
	}, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)
	if err != nil {
		return leaseAttempt{}, false, errors.Wrap(err, "take or renew lease")
	}

	if !matched {
		return leaseAttempt{}, false, nil
	}

	return leaseAttempt{Acquired: true, Term: updatedLease.Term}, true, nil
}

// leaseUpdate returns the update that takes the lease, or renews it when this
// instance already holds it.
func (m *Instance) leaseUpdate() mongo.Pipeline {
	ttlMS := m.leaseTTL.Milliseconds()

	// isRenew is true when this instance already holds the lease in the pre-image.
	isRenew := bson.D{{"$eq", bson.A{"$" + fieldInstanceID, m.instanceID}}}

	return mongo.Pipeline{
		{{"$set", bson.D{
			{fieldGroup, m.group},
			{fieldInstanceID, m.instanceID},
			{fieldExpiresAt, bson.D{{aggAdd, bson.A{aggNow, ttlMS}}}},
			{fieldElectionDate, bson.D{{"$cond", bson.D{
				{"if", isRenew},
				{"then", bson.D{{aggIfNull, bson.A{"$" + fieldElectionDate, aggNow}}}},
				{"else", aggNow},
			}}}},
			{fieldTerm, bson.D{{"$cond", bson.D{
				{"if", isRenew},
				{"then", bson.D{{aggIfNull, bson.A{"$" + fieldTerm, int64(0)}}}},
				{"else", bson.D{{aggAdd, bson.A{
					bson.D{{aggIfNull, bson.A{"$" + fieldTerm, int64(0)}}},
					int64(1),
				}}}},
			}}}},
		}}},
	}
}

// releaseLease expires the lease (only if this instance still holds it) so a
// STANDBY can become ACTIVE without waiting for the TTL.
func (m *Instance) releaseLease(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, config.HAOperationTimeout)
	defer cancel()

	err := mdb.RunWithRetry(ctx, func(ctx context.Context) error {
		_, err := m.leaseColl().UpdateOne(
			ctx,
			bson.D{{"_id", LeaseID}, {fieldInstanceID, m.instanceID}},
			mongo.Pipeline{
				{{"$set", bson.D{{fieldExpiresAt, aggNow}}}},
			},
		)

		return err //nolint:wrapcheck // Wrapped below, after the retries.
	}, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)

	return errors.Wrap(err, "release lease")
}

// AdvanceTerm raises the lease term to at least `to` while the lease document
// names this instance as holder, and reports whether it still does at such a
// lease term. It does not check or renew expiry. The next renewal returns the
// new lease term. A lease held by another instance is
// left untouched.
//
// It gives a new ACTIVE tenure a lease term no earlier tenure used: a renewal
// after a loss keeps the lease term when nobody else took the lease in
// between, which would otherwise let two tenures write under one lease term.
func (m *Instance) AdvanceTerm(ctx context.Context, to LeaseTerm) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, config.HAOperationTimeout)
	defer cancel()

	var lease Lease

	err := mdb.RunWithRetry(ctx, func(ctx context.Context) error {
		err := m.leaseColl().FindOneAndUpdate(
			ctx,
			bson.D{{"_id", LeaseID}, {fieldInstanceID, m.instanceID}},
			mongo.Pipeline{
				{{"$set", bson.D{{fieldTerm, bson.D{{aggMax, bson.A{
					bson.D{{aggIfNull, bson.A{"$" + fieldTerm, int64(0)}}},
					int64(to),
				}}}}}}},
			},
			options.FindOneAndUpdate().SetReturnDocument(options.After),
		).Decode(&lease)
		if errors.Is(err, mongo.ErrNoDocuments) {
			// Not the holder: nothing to advance.
			lease = Lease{}

			return nil
		}

		return err //nolint:wrapcheck // RunWithRetry classifies the raw driver error
	}, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)
	if err != nil {
		return false, errors.Wrap(err, "advance lease term")
	}

	return lease.InstanceID == m.instanceID && lease.Term >= to, nil
}

func (m *Instance) leaseColl() *mongo.Collection {
	return m.target.Database(config.PCSMDatabase).Collection(config.LeaseCollection)
}

// DeleteLease clears the lease collection. Used by reset.
func DeleteLease(ctx context.Context, target *mongo.Client) error {
	err := mdb.RunWithRetry(ctx, func(ctx context.Context) error {
		_, err := target.Database(config.PCSMDatabase).
			Collection(config.LeaseCollection).
			DeleteMany(ctx, bson.D{})

		return err //nolint:wrapcheck // Wrapped below, after the retries.
	}, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)

	return errors.Wrap(err, "delete lease")
}
