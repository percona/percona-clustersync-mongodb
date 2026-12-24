package pcsm

import (
	"context"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/log"
)

var (
	errStartPending = errors.New("a start is waiting for its checkpoint")
	errStartSaved   = errors.New("start checkpoint saved but not launched here; check /status on ACTIVE before retrying")
)

// Start starts a migration once its initial checkpoint is acknowledged.
func (p *PCSM) Start(ctx context.Context, options *StartOptions) error {
	err := p.lockAfterRun(ctx, false)
	if err != nil {
		return err
	}

	err = p.checkStartStateLocked()
	if err != nil {
		p.lock.Unlock()
		log.New("pcsm:start").Error(err, "")

		return err
	}

	parent, err := p.executionParent(ctx)
	if err != nil {
		p.lock.Unlock()

		return err
	}

	var opts StartOptions
	if options != nil {
		opts = *options
	}

	settings, err := newMigrationSettings(&opts)
	if err != nil {
		p.lock.Unlock()

		return err
	}

	save := p.saveTransition
	if save == nil {
		defer p.lock.Unlock()

		return p.launchStartLocked(parent, settings, opts.PauseOnInitialSync)
	}

	// A new migration has no catalog entries, clone progress or change replication progress.
	data, err := bson.Marshal(settings.checkpoint(StateRunning, opts.PauseOnInitialSync))
	if err != nil {
		p.lock.Unlock()

		return errors.Wrap(err, "build start checkpoint")
	}

	p.startPending = true
	p.lock.Unlock()

	return save(ctx, data, func(saved bool) error {
		return p.finishStart(parent, settings, opts.PauseOnInitialSync, saved)
	})
}

// finishStart ends a start after the save of its checkpoint, and launches the
// migration when it was saved.
func (p *PCSM) finishStart(parent context.Context, settings migrationSettings, pauseOnInitialSync, saved bool) error {
	p.lock.Lock()
	defer p.lock.Unlock()

	p.startPending = false
	if !saved {
		return nil
	}
	launchErr := p.launchStartLocked(parent, settings, pauseOnInitialSync)
	if launchErr != nil {
		// The next ACTIVE tenure can restore this migration even though
		// it cannot launch in the tenure that saved it.
		return errStartSaved
	}

	return nil
}

func (p *PCSM) checkStartStateLocked() error {
	if p.startPending {
		return errStartPending
	}
	switch p.state {
	case StateRunning, StatePausing, StateFinalizing:
		return errors.New("already running")
	case StateFailed:
		// Re-clone only if the clone never finished. A change replication failure
		// must be recovered with resume --from-failure.
		if p.clone != nil {
			status := p.clone.Status()
			if status.IsFinished() {
				return errors.New("already running")
			}
		}
	case StatePaused:
		return errors.New("paused")
	}

	return nil
}

func (p *PCSM) launchStartLocked(parent context.Context, settings migrationSettings, pauseOnInitialSync bool) error {
	execCtx, execution, err := p.admitExecution(parent, &p.runExec)
	if err != nil {
		return err
	}

	p.err = nil
	p.settings = settings
	p.pauseOnInitialSync = pauseOnInitialSync
	p.catalog, p.clone, p.repl = p.newComponents(&settings)
	p.finalizeStatus = nil
	p.state = StateRunning
	p.startRun(execCtx, execution)
	go p.onStateChanged(StateRunning)

	return nil
}
