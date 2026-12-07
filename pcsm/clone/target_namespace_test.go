package clone //nolint:testpackage // Holds the unexported inventory check.

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

// The inventory is checked against the namespace limits of the target, under
// the mapping, before any target database is prepared. The source is asked
// whether a collection is sharded only when that decides the verdict.
func TestCheckTargetNamespaces(t *testing.T) {
	t.Parallel()

	resolver, err := sel.NewResolver(nil, nil, map[string]string{"a": strings.Repeat("t", 30)})
	require.NoError(t, err)

	// 30 + 1 + 210 = 241 bytes on the target: over the sharded limit only.
	shardedOnly := namespaceInfo{Database: "a", Collection: strings.Repeat("c", 210)}
	// 30 + 1 + 225 = 256 bytes on the target: over both limits.
	overBoth := namespaceInfo{Database: "a", Collection: strings.Repeat("c", 225)}
	short := namespaceInfo{Database: "a", Collection: "c"}
	unmapped := namespaceInfo{Database: "u", Collection: strings.Repeat("c", 250)}

	errSharding := errors.New("sharding info unavailable")

	for _, tt := range []struct {
		name          string
		targetSharded bool
		namespaces    []namespaceInfo
		sharded       bool
		shardingErr   error
		wantErr       string
		wantAsked     []catalog.Namespace
	}{
		{
			name:       "unsharded target, within the limit",
			namespaces: []namespaceInfo{short, shardedOnly, unmapped},
		},
		{
			name:       "unsharded target, over the limit",
			namespaces: []namespaceInfo{short, overBoth},
			wantErr:    "is 256 bytes long, the limit is 255",
		},
		{
			name:          "sharded target, over the sharded limit, sharded on the source",
			targetSharded: true,
			namespaces:    []namespaceInfo{short, unmapped, shardedOnly},
			sharded:       true,
			wantErr:       "is 241 bytes long, the limit is 235",
			wantAsked:     []catalog.Namespace{shardedOnly.Namespace},
		},
		{
			name:          "sharded target, over the sharded limit, unsharded on the source",
			targetSharded: true,
			namespaces:    []namespaceInfo{shardedOnly},
			wantAsked:     []catalog.Namespace{shardedOnly.Namespace},
		},
		{
			name:          "sharded target, over both limits",
			targetSharded: true,
			namespaces:    []namespaceInfo{overBoth},
			wantErr:       "is 256 bytes long, the limit is 255",
		},
		{
			name:          "sharded target, sharding info unavailable",
			targetSharded: true,
			namespaces:    []namespaceInfo{shardedOnly},
			shardingErr:   errSharding,
			wantErr:       errSharding.Error(),
			wantAsked:     []catalog.Namespace{shardedOnly.Namespace},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			c := NewClone(nil, nil, nil, resolver, &Options{}, tt.targetSharded)

			var asked []catalog.Namespace
			isSharded := func(_ context.Context, ns catalog.Namespace) (bool, error) {
				asked = append(asked, ns)

				return tt.sharded, tt.shardingErr
			}

			err := c.checkTargetNamespaces(t.Context(), tt.namespaces, isSharded)
			if tt.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tt.wantErr)
			}

			assert.Equal(t, tt.wantAsked, asked)
		})
	}
}
