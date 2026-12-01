package clone //nolint:testpackage // Holds the unexported start reservation.

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStartRejectsConcurrentStartBeforePreparing(t *testing.T) {
	t.Parallel()

	// No clients: a Start that went on to prepare would dereference nil.
	c := NewClone(nil, nil, nil, nil, &Options{}, false)
	c.starting = true

	require.ErrorContains(t, c.Start(t.Context()), "already starting")

	assert.True(t, c.startTS.IsZero())
	assert.Nil(t, c.namespaces)
	assert.True(t, c.starting, "a rejected Start must not release the running reservation")
}
