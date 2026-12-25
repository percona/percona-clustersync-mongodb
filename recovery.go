package main

import (
	"context"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/percona/percona-clustersync-mongodb/config"
	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/log"
)

type checkpointTriggers struct {
	stateChanged <-chan struct{}
	transition   <-chan transitionCheckpoint
}

var (
	errNoCheckpointCaptured = errors.New("no checkpoint captured")
	// errCheckpointFenced is returned when a checkpoint fence or write is
	// rejected because the document is fenced at a newer lease term. It prevents
	// an ended tenure from replacing a newer tenure's checkpoint.
	errCheckpointFenced = errors.New("checkpoint fenced by newer lease term")
	// errNoCheckpoint is returned by Restore when the fenced checkpoint holds
	// no saved migration state: the tenure's fresh pipeline stays idle, for a /start.
	errNoCheckpoint = errors.New("no checkpoint to restore")
)

const (
	recoveryID = "pcsm"

	fieldTerm       = "term"
	fieldInstanceID = "instanceId"
)

type Recoverable interface {
	Checkpoint(ctx context.Context) ([]byte, error)
	Recover(ctx context.Context, data []byte) error
}

// checkpoint is the recovery document. Its lease term orders everything written
// to it: a tenure fences the document at its lease term before restoring the
// saved migration state, and a write is accepted only at a lease term no older
// than the stored one. PCSM gives each process a fresh instance ID. Acquisitions
// by another instance ID advance the lease term, and each process opens tenures
// above its own earlier lease terms. Thus no two tenures share a lease term
// between full resets. Within a tenure one writer saves checkpoints one at a
// time and stops at the first unsettled write.
// The saved state is therefore the newest checkpoint written at or below the
// stored lease term. An older lease term's write still on the wire either lands
// before the next fence and is available to restore, or is rejected.
//
// This ordering covers restarts, PCSM failover, lease expiry and uncertain write
// outcomes. It assumes lease terms are not reused while a checkpoint survives:
// reset the lease and checkpoint together, with every instance stopped and
// its outstanding operations finished. Live resets and manual deletion of HA
// state are operator errors, not recovery paths this protocol repairs.
type checkpoint struct {
	ID string `bson:"_id"`
	// TS is a client-clock diagnostic timestamp: document creation or the last
	// checkpoint write. Fences on an existing document leave it unchanged.
	// It is not used to order checkpoints, fence writes or decide recovery.
	TS time.Time `bson:"_ts"`
	// Data is the saved migration state; absent on a document fenced before its first
	// write.
	Data bson.Raw `bson:"data,omitempty"`
	// Term is the fencing token: the lease term of the tenure that fenced the
	// document. A missing field decodes as 0 (the pre-HA baseline).
	Term int64 `bson:"term,omitempty"`
	// InstanceID identifies the last fencing tenure or writer for diagnostics only.
	// A fence updates it without replacing Data, so it need not identify the
	// process that captured the checkpoint. Neither fencing nor recovery checks
	// this field; Term alone decides whether a fence or write is accepted.
	InstanceID string `bson:"instanceId,omitempty"`
}

// Restore fences the checkpoint for a tenure at the given lease term and recovers
// rec from the saved migration state it holds. The fence stamps the document with term, creating it
// when absent, before anything is restored: from then on every write of an
// older lease term is fenced, so a write a previous tenure left on the wire either
// landed before the fence, and is available to restore, or is rejected. A
// document fenced at a newer lease term rejects the fence (errCheckpointFenced); a
// fenced document without saved migration state is errNoCheckpoint, and the tenure's
// fresh pipeline stays idle, for a /start.
func Restore(ctx context.Context, m *mongo.Client, rec Recoverable, term int64, instanceID string) error {
	lg := log.New("recovery").With(log.Int64("term", term))

	lg.Infof("Fencing the checkpoint for %q", recoveryID)

	cp, err := fenceCheckpoint(ctx, recoveryCollection(m), term, instanceID)
	if err != nil {
		if errors.Is(err, errCheckpointFenced) {
			lg.Warn("Checkpoint is fenced at a newer lease term")
		}

		return err
	}

	if len(cp.Data) == 0 {
		lg.Info("No checkpoint to restore")

		return errNoCheckpoint
	}

	lg.Info("Found a checkpoint. Restoring...")

	err = rec.Recover(ctx, cp.Data)
	if err != nil {
		return errors.Wrap(err, "recover")
	}

	lg.Info("Successfully recovered")

	return nil
}

// fenceCheckpoint stamps the checkpoint document with term and returns it as
// stamped. Two steps, because MongoDB forbids $expr in an upsert predicate: a
// lease-term-gated update, then a bootstrap insert when no document exists.
// The insert is not an upsert: a duplicate key is how a document created
// meanwhile is detected, which by itself says nothing about its lease term (an
// older lease term's late bootstrap must not read as a newer holder), so the gated
// update decides once more. Matching nothing then means the document is fenced
// at a newer lease term: errCheckpointFenced.
func fenceCheckpoint(ctx context.Context, coll *mongo.Collection, term int64, instanceID string) (checkpoint, error) {
	stamp := bson.D{{"$set", bson.D{{fieldTerm, term}, {fieldInstanceID, instanceID}}}}
	stamped := options.FindOneAndUpdate().SetReturnDocument(options.After)

	var cp checkpoint

	err := coll.FindOneAndUpdate(ctx, fencedAtOrBelow(term), stamp, stamped).Decode(&cp)
	if err == nil {
		return cp, nil
	}
	if !errors.Is(err, mongo.ErrNoDocuments) {
		return checkpoint{}, errors.Wrap(err, "fence checkpoint")
	}

	_, err = coll.InsertOne(ctx, bson.D{
		{"_id", recoveryID},
		{"_ts", time.Now()},
		{fieldTerm, term},
		{fieldInstanceID, instanceID},
	})
	switch {
	case err == nil:
		return checkpoint{ID: recoveryID, Term: term, InstanceID: instanceID}, nil

	case !mongo.IsDuplicateKeyError(err):
		return checkpoint{}, errors.Wrap(err, "bootstrap checkpoint")
	}

	err = coll.FindOneAndUpdate(ctx, fencedAtOrBelow(term), stamp, stamped).Decode(&cp)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return checkpoint{}, errCheckpointFenced
	}

	return cp, errors.Wrap(err, "fence checkpoint")
}

// RunCheckpointing persists the checkpoint every interval, on a state-change
// signal, and on a transition request. It is the only checkpoint writer of
// one ACTIVE tenure, and it saves one checkpoint at a time, so the checkpoints of
// the tenure reach the document in capture order. That holds only while every
// write's outcome is known: the first write that is fenced, or whose error is
// treated as unsettled (every other error is, whether or not the write could
// have applied), ends the writer and is returned, so no later checkpoint of
// this lease term is ever written and a write still on the wire can only be
// the newest of the lease term. The tenure ends with its writer. A canceled ctx returns
// nil.
//
// Driver retries belong to the same logical write and may succeed without
// ending the tenure. Once an error reaches this loop, do not capture another
// checkpoint at this lease term: recovering through a new fence orders any write
// whose result was lost. Treating even definite failures this way keeps one
// recovery policy rather than relying on error-specific retry assumptions.
func RunCheckpointing(
	ctx context.Context,
	m *mongo.Client,
	rec Recoverable,
	term int64,
	instanceID string,
	interval time.Duration,
	triggers checkpointTriggers,
) error {
	lg := log.New("checkpointing").With(log.Int64("term", term))

	if interval <= 0 {
		interval = config.RecoveryCheckpointingInternal
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		var err error
		select {
		case <-ctx.Done():
			return nil

		case <-ticker.C:
			err = DoCheckpoint(ctx, m, rec, term, instanceID)
		case <-triggers.stateChanged:
			err = DoCheckpoint(ctx, m, rec, term, instanceID)
		case req := <-triggers.transition:
			err = req.save(ctx, func(ctx context.Context, data []byte) error {
				writeErr := saveCheckpoint(ctx, m, term, instanceID, data)
				logCheckpointResult(lg, writeErr)

				return writeErr
			})
		}

		switch {
		case err == nil, errors.Is(err, errNoCheckpointCaptured):

		case ctx.Err() != nil:
			return nil

		default:
			lg.Warn("Stopping checkpointing")

			return err
		}
	}
}

// DoCheckpoint persists the current checkpoint, stamped with term. The write
// is fenced: a document fenced at a newer lease term rejects it with
// errCheckpointFenced. Any other error is treated as an unsettled outcome:
// the write may still apply.
//
// Outcomes are logged here; callers only handle control flow.
func DoCheckpoint(ctx context.Context, m *mongo.Client, rec Recoverable, term int64, instanceID string) error {
	err := doCheckpoint(ctx, m, rec, term, instanceID)
	logCheckpointResult(log.New("checkpointing").With(log.Int64("term", term)), err)

	return err
}

func doCheckpoint(ctx context.Context, m *mongo.Client, rec Recoverable, term int64, instanceID string) error {
	data, err := rec.Checkpoint(ctx)
	if err != nil {
		return errors.Wrap(err, "checkpoint")
	}
	if len(data) == 0 {
		return errNoCheckpointCaptured
	}

	return saveCheckpoint(ctx, m, term, instanceID, data)
}

func DeleteCheckpoint(ctx context.Context, m *mongo.Client) error {
	_, err := recoveryCollection(m).DeleteOne(ctx, bson.D{{"_id", recoveryID}})

	return err //nolint:wrapcheck // resetState wraps it; 'reset recovery' reports it as it is.
}

func recoveryCollection(m *mongo.Client) *mongo.Collection {
	return m.Database(config.PCSMDatabase).Collection(config.RecoveryCollection)
}

// fencedAtOrBelow matches a checkpoint fenced no higher than the given lease term.
// A missing lease term is treated as 0.
func fencedAtOrBelow(term int64) bson.D {
	return bson.D{{"_id", recoveryID}, {"$expr", bson.D{
		{"$lte", bson.A{bson.D{{"$ifNull", bson.A{"$" + fieldTerm, int64(0)}}}, term}},
	}}}
}

func saveCheckpoint(ctx context.Context, m *mongo.Client, term int64, instanceID string, data []byte) error {
	// The document exists: the tenure fenced it in Restore. One that matches
	// nothing is fenced at a newer lease term now (or is gone, which only a reset
	// under a running instance produces); either way this tenure no longer
	// can write the checkpoint. Store data as bson.Raw so it lands as an embedded
	// document (inspectable in the shell) rather than BSON Binary.
	update := bson.D{{"$set", bson.D{
		{"_ts", time.Now()},
		{fieldTerm, term},
		{fieldInstanceID, instanceID},
		{"data", bson.Raw(data)},
	}}}

	err := recoveryCollection(m).FindOneAndUpdate(ctx, fencedAtOrBelow(term), update,
		options.FindOneAndUpdate().SetProjection(bson.D{{"_id", 1}})).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return errCheckpointFenced
	}

	return errors.Wrap(err, "save checkpoint")
}

func logCheckpointResult(lg log.Logger, err error) {
	switch {
	case err == nil:
		lg.Debug("Checkpoint saved")

	case errors.Is(err, errCheckpointFenced):
		// Expected for a tenure fenced by a newer lease term.
		lg.Debug("Checkpoint fenced by a newer lease term")

	case errors.Is(err, errNoCheckpointCaptured), errors.Is(err, context.Canceled):
		// Nothing to persist yet, or shutting down.

	default:
		lg.Error(err, "Failed to save a checkpoint")
	}
}
