package main

import (
	"context"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/pcsm"
)

type transitionCheckpoint struct {
	data []byte
	// capture, when set, replaces data: the writer captures the checkpoint at
	// the write, so it is never older than a checkpoint written before it.
	capture  func(context.Context) ([]byte, error)
	canceled <-chan struct{}
	settle   func(saved bool) error
	result   chan error
}

// transitionCheckpoints uses an unbuffered handoff: if the caller exits
// before handing off, the writer cannot have accepted its checkpoint.
type transitionCheckpoints struct {
	requests chan transitionCheckpoint
	stopped  chan struct{}
}

func newTransitionCheckpoints() transitionCheckpoints {
	return transitionCheckpoints{
		requests: make(chan transitionCheckpoint),
		stopped:  make(chan struct{}),
	}
}

func (c transitionCheckpoints) submit(
	ctx context.Context, data []byte, settle func(saved bool) error,
) error {
	return c.submitRequest(ctx, transitionCheckpoint{data: data, settle: settle})
}

// current returns a saver that has the writer save rec's checkpoint as of the
// write and waits for the outcome like submit. Unlike a transition checkpoint,
// which is built before it is published, this one may be overtaken by a
// concurrent state change, such as an accepted pause; capturing it on the
// writer keeps it from overwriting a newer checkpoint already written.
func (c transitionCheckpoints) current(rec Recoverable) pcsm.CheckpointSaver {
	return func(ctx context.Context) error {
		return c.submitRequest(ctx, transitionCheckpoint{
			capture: rec.Checkpoint,
			settle:  func(bool) error { return nil },
		})
	}
}

func (c transitionCheckpoints) submitRequest(ctx context.Context, req transitionCheckpoint) error {
	settle := req.settle
	result := make(chan error, 1)
	req.canceled = ctx.Done()
	req.result = result

	select {
	case <-ctx.Done():
		return errors.Join(errors.Wrap(ctx.Err(), "checkpoint not submitted"), settle(false))
	case <-c.stopped:
		return errors.Join(pcsm.ErrNotActive, settle(false))
	case c.requests <- req:
	}

	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		// If the writer has a verdict already, report it instead of guessing.
		select {
		case err := <-result:
			return err
		default:
			return pcsm.ErrCheckpointUnconfirmed
		}
	}
}

// save runs on the checkpoint writer. After issuing the write, only ctx (the
// tenure context) bounds it, not the requester's deadline. The waiter can
// leave independently. Send the verdict before the writer reports its exit
// to the tenure controller, which can join a finalizer awaiting this save.
func (r transitionCheckpoint) save(ctx context.Context, persist func(context.Context, []byte) error) error {
	select {
	case <-ctx.Done():
		r.result <- errors.Join(pcsm.ErrNotActive, r.settle(false))

		return nil
	case <-r.canceled:
		r.result <- errors.Join(errTransitionCanceled, r.settle(false))

		return nil
	default:
	}

	data, err := r.capturedData(ctx)
	if err != nil {
		// Nothing was written. As for a periodic checkpoint, a failed
		// capture ends the writer; no data only skips the write.
		r.result <- errors.Join(err, r.settle(false))

		return errors.Wrap(err, "checkpoint")
	}

	err = persist(ctx, data)
	switch {
	case err == nil:
		// Publish before the writer can take its next periodic checkpoint.
		// If publication fails, stop rather than overwrite a committed transition.
		err = r.settle(true)
		r.result <- err
	case errors.Is(err, errCheckpointFenced):
		r.result <- pcsm.ErrNotActive
	default:
		r.result <- pcsm.ErrCheckpointUnconfirmed
	}

	return err
}

// capturedData returns the checkpoint to save: the one given, or a capture.
func (r transitionCheckpoint) capturedData(ctx context.Context) ([]byte, error) {
	if r.capture == nil {
		return r.data, nil
	}

	data, err := r.capture(ctx)
	if err == nil && len(data) == 0 {
		err = errNoCheckpointCaptured
	}

	return data, err
}

var errTransitionCanceled = errors.New("checkpoint request canceled before the write")
