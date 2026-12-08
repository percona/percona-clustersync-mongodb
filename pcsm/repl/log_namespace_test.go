package repl //nolint:testpackage // Drives the unexported claim of a first write.

import (
	"bytes"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

// The claim of a first write under failColls logs through a logger the
// dispatcher scoped to the write's namespace: one ns, the source namespace,
// and one targetNs when the database has another name on the target. The
// lines are read raw: a decoded map hides a repeated key.
func TestClaimCollection_LogLineNamesTheNamespaceOnce(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name     string
		mapping  map[string]string
		targetNs string
	}{
		{name: "mapped", mapping: map[string]string{"a": "b"}, targetNs: "b.orders"},
		{name: "unmapped"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			resolver, err := sel.NewResolver(nil, nil, tt.mapping)
			require.NoError(t, err)

			cat := &mockCatalog{resolution: catalog.CollisionFailCollections}
			pool := makeTestPoolLiveWithParent(t, t.Context(), []bulkWriter{&mockBulkWriter{}},
				func() bulkWriter { return &mockBulkWriter{} })
			r := &Repl{
				catalog: cat, pool: pool, resolver: resolver,
				pauseCh: make(chan struct{}), doneCh: make(chan struct{}),
			}

			var output bytes.Buffer
			ctx := zerolog.New(&output).WithContext(t.Context())

			require.True(t, r.claimCollection(ctx, catalog.Namespace{Database: "a", Collection: "orders"}))

			line := output.String()
			require.Contains(t, line, "for its first write")
			assert.Equal(t, 1, strings.Count(line, `"ns":"a.orders"`), line)
			assert.Equal(t, 1, strings.Count(line, `"ns"`), line)

			if tt.targetNs == "" {
				assert.NotContains(t, line, `"targetNs"`)

				return
			}

			assert.Equal(t, 1, strings.Count(line, `"targetNs":"`+tt.targetNs+`"`), line)
			assert.Equal(t, 1, strings.Count(line, `"targetNs"`), line)
		})
	}
}
