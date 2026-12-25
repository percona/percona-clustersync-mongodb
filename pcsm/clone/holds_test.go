package clone //nolint:testpackage // Tests the unexported name holds.

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
)

func TestNameClaims_OneTaskPerTargetName(t *testing.T) {
	t.Parallel()

	var holds nameHolds
	orders := catalog.Namespace{Database: "shop", Collection: "orders"}
	other := catalog.Namespace{Database: "shop", Collection: "other"}

	release, err := holds.hold(t.Context(), orders)
	require.NoError(t, err)

	releaseOther, err := holds.hold(t.Context(), other)
	require.NoError(t, err, "another name is free")
	releaseOther()

	got := make(chan struct{})
	go func() {
		second, holdErr := holds.hold(t.Context(), orders)
		assert.NoError(t, holdErr)
		close(got)
		second()
	}()

	select {
	case <-got:
		require.FailNow(t, "a held name was claimed again")
	case <-time.After(50 * time.Millisecond):
	}

	release()
	release() // a release is idempotent

	select {
	case <-got:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "the waiting task never got the released name")
	}

	ctx, cancel := context.WithCancel(t.Context())
	held, err := holds.hold(t.Context(), orders)
	require.NoError(t, err)
	defer held()
	cancel()
	_, err = holds.hold(ctx, orders)
	require.ErrorIs(t, err, context.Canceled)
}
