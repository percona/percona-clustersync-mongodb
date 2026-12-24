//go:build integration

package clone_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/event"

	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/pcsm/clone"
	"github.com/percona/percona-clustersync-mongodb/sel"
	"github.com/percona/percona-clustersync-mongodb/util"
)

// TestClone_CancellationPreservesInterruptedCheckpoint guards PCSM-352: a clone
// canceled after it started is left interrupted, neither failed nor finished.
func TestClone_CancellationPreservesInterruptedCheckpoint(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var armed atomic.Bool
	source := connectWithMonitor(ctx, t, sourceURI, &event.CommandMonitor{
		Started: func(_ context.Context, e *event.CommandStartedEvent) {
			// The first ping after Start's inventory is the clone's finish
			// timestamp request. Cancel there, after the copy has started.
			if armed.Load() && e.CommandName == "ping" {
				cancel()
			}
		},
	})

	sourceVer, err := mdb.Version(t.Context(), source)
	require.NoError(t, err)

	// The filter selects nothing and dropColls checks no target database, so
	// the clone needs no target.
	c := clone.NewClone(source, nil,
		catalog.NewCatalog(source, nil, sourceVer, catalog.CollisionDropCollections, sel.Resolver{}),
		includeResolver(t, "pcsm352_selects_nothing.c"), &clone.Options{}, false)
	done := c.Done()

	armed.Store(true)
	require.NoError(t, c.Start(ctx))
	require.NoError(t, util.CtxWithTimeout(t.Context(), 10*time.Second, func(waitCtx context.Context) error {
		awaitClone(waitCtx, t, done, "canceled clone did not close Done")

		return nil
	}))

	status := c.Status()
	assert.True(t, status.IsStarted())
	assert.False(t, status.StartTS.IsZero())
	require.NoError(t, status.Err)
	assert.True(t, status.FinishTime.IsZero())
	assert.False(t, status.IsFinished())

	cp := c.Checkpoint()
	require.NotNil(t, cp)
	assert.Empty(t, cp.Error)
	assert.True(t, cp.FinishTime.IsZero())

	restored := &clone.Clone{}
	require.NoError(t, restored.Recover(cp))
	recoveredStatus := restored.Status()
	require.NoError(t, recoveredStatus.Err)
	assert.True(t, recoveredStatus.IsRunning(), "recovery must recognize an interrupted clone")
	assert.False(t, recoveredStatus.IsFinished())
}
