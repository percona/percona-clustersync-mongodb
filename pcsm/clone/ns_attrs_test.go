//nolint:testpackage // tests the unexported nsAttrs
package clone

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/percona/percona-clustersync-mongodb/log"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

// A clone log line always names the source namespace as ns, and names the
// target namespace as targetNs only when the database has another name there.
func TestNSAttrs(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name    string
		mapping map[string]string
		ns      catalog.Namespace
		want    map[string]any
	}{
		{
			name: "no mapping",
			ns:   catalog.Namespace{Database: "src", Collection: "c"},
			want: map[string]any{"ns": "src.c"},
		},
		{
			name:    "mapped database",
			mapping: map[string]string{"src": "dst"},
			ns:      catalog.Namespace{Database: "src", Collection: "c"},
			want:    map[string]any{"ns": "src.c", "targetNs": "dst.c"},
		},
		{
			name:    "database mapped to itself",
			mapping: map[string]string{"src": "src"},
			ns:      catalog.Namespace{Database: "src", Collection: "c"},
			want:    map[string]any{"ns": "src.c"},
		},
		{
			name:    "another database of a mapped migration",
			mapping: map[string]string{"src": "dst"},
			ns:      catalog.Namespace{Database: "other", Collection: "c"},
			want:    map[string]any{"ns": "other.c"},
		},
		{
			// One hop: a source database named like a mapping's target is
			// resolved by its own entry only.
			name:    "source database named like a target",
			mapping: map[string]string{"src": "dst"},
			ns:      catalog.Namespace{Database: "dst", Collection: "c"},
			want:    map[string]any{"ns": "dst.c"},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			resolver, err := sel.NewResolver(nil, nil, tt.mapping)
			require.NoError(t, err)

			var output bytes.Buffer
			base := zerolog.New(&output)
			logger := log.Ctx(base.WithContext(t.Context())).With(nsAttrs(resolver, tt.ns)...)

			logger.Info("line")

			var entry map[string]any
			require.NoError(t, json.Unmarshal(output.Bytes(), &entry))
			delete(entry, "level")
			delete(entry, "message")
			assert.Equal(t, tt.want, entry)
		})
	}
}
