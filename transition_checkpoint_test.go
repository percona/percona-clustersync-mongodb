package main //nolint:testpackage // Exercise cancellation after the writer receives a request.

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

type mutableRecoverable struct {
	mu   sync.Mutex
	data []byte
}

func (r *mutableRecoverable) set(data string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.data = []byte(data)
}

func (r *mutableRecoverable) Checkpoint(context.Context) ([]byte, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.data, nil
}

func (r *mutableRecoverable) Recover(context.Context, []byte) error { return nil }

// A state change after a checkpoint save was submitted, but before the writer
// reaches it, is in the checkpoint written: the save cannot overwrite a newer
// state with an older one.
func TestCurrentCheckpointIsCapturedAtTheWrite(t *testing.T) {
	t.Parallel()

	queue := newTransitionCheckpoints()
	rec := &mutableRecoverable{}
	rec.set("running")

	done := make(chan error, 1)
	go func() { done <- queue.current(rec)(t.Context()) }()

	req := <-queue.requests
	rec.set("paused")
	var written []byte
	err := req.save(t.Context(), func(_ context.Context, data []byte) error {
		written = data

		return nil
	})
	require.NoError(t, err)
	require.Equal(t, "paused", string(written))
	require.NoError(t, <-done)
}

// Nothing to capture writes nothing and does not end the writer.
func TestEmptyCurrentCheckpointWritesNothing(t *testing.T) {
	t.Parallel()

	queue := newTransitionCheckpoints()
	done := make(chan error, 1)
	go func() { done <- queue.current(&mutableRecoverable{})(t.Context()) }()

	req := <-queue.requests
	wrote := false
	err := req.save(t.Context(), func(context.Context, []byte) error {
		wrote = true

		return nil
	})
	require.ErrorIs(t, err, errNoCheckpointCaptured)
	require.False(t, wrote)
	require.ErrorIs(t, <-done, errNoCheckpointCaptured)
}

func TestCanceledTransitionDoesNotIssueCheckpoint(t *testing.T) {
	t.Parallel()

	queue := newTransitionCheckpoints()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	settled := make(chan bool, 1)
	done := make(chan error, 1)
	go func() {
		done <- queue.submit(ctx, nil, func(saved bool) error {
			settled <- saved

			return nil
		})
	}()

	req := <-queue.requests
	cancel()
	wrote := false
	err := req.save(t.Context(), func(context.Context, []byte) error {
		wrote = true

		return nil
	})
	require.NoError(t, err)
	require.False(t, wrote)
	require.Len(t, settled, 1)
	require.False(t, <-settled)
	require.Error(t, <-done)
}
