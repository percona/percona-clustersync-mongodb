package pcsm

import (
	"context"
	"time"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/log"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
)

// failFinalization fails the migration on a finalization error that is not an index
// outcome: a namespace collision or a failed guard on the target. Finalize is
// not complete; an interrupted finalization is not a failure.
//
// The failure is published together with releasing finalization, under one
// lock: a /finalize admitted in between would otherwise start a retry that
// this execution then marks failed.
func (p *PCSM) failFinalization(ctx context.Context, err error, lg log.Logger) {
	p.lock.Lock()
	p.finalizeActive = false

	if ctx.Err() != nil {
		p.lock.Unlock()
		lg.Warn("Finalization interrupted; reissue /finalize once ACTIVE")

		return
	}

	err = errors.Wrap(err, "finalize")
	p.state = StateFailed
	p.err = err
	go p.onStateChanged(StateFailed)
	p.lock.Unlock()

	log.New("pcsm").Error(err, "Cluster Replication has failed")
}

func (p *PCSM) completeFinalization(ctx context.Context, unsuccessful []catalog.UnsuccessfulIndex, lg log.Logger) {
	p.lock.Lock()
	if ctx.Err() != nil {
		p.finalizeActive = false
		p.lock.Unlock()
		lg.Warn("Finalization interrupted; reissue /finalize once ACTIVE")

		return
	}

	save := p.saveTransition
	if save == nil {
		p.publishFinalizedLocked(unsuccessful, lg)
		p.lock.Unlock()

		return
	}

	data, err := p.checkpointLocked(StateFinalized)
	if err != nil {
		// There was no write. Leave finalization incomplete and allow a retry.
		p.finalizeActive = false
		p.lock.Unlock()
		lg.Error(err, "Build finalized checkpoint")

		return
	}
	p.lock.Unlock()

	err = save(ctx, data, func(saved bool) error {
		p.lock.Lock()
		defer p.lock.Unlock()

		if !saved {
			return nil
		}
		if ctx.Err() != nil {
			p.finalizeActive = false

			return ErrNotActive
		}

		p.publishFinalizedLocked(unsuccessful, lg)

		return nil
	})
	if err != nil && ctx.Err() != nil {
		p.lock.Lock()
		p.finalizeActive = false
		p.lock.Unlock()
		lg.Warn("Finalization interrupted; reissue /finalize once ACTIVE")
	}
}

func (p *PCSM) publishFinalizedLocked(unsuccessful []catalog.UnsuccessfulIndex, lg log.Logger) {
	p.finalizeStatus.UnsuccessfulIndexes = unsuccessful
	p.finalizeStatus.CompletedAt = time.Now()
	p.finalizeStatus.Completed = true
	p.finalizeActive = false
	p.state = StateFinalized

	lg.With(log.Elapsed(time.Since(p.finalizeStatus.StartedAt))).Info("Finalization is completed")
	go p.onStateChanged(StateFinalized)
}
