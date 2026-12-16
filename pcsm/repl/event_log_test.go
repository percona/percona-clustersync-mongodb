package repl //nolint:testpackage // Drives the unexported event loggers and the invalidate handler.

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-clustersync-mongodb/log"
	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

// Every log line of a change event names the event's source namespace as ns,
// and the target namespace as targetNs only when the event's database has
// another name on the target: the event logger of a replayed DDL, the trace
// of a skipped redelivery, and both invalidate logs.
//
//nolint:paralleltest // Replaces the process-wide default logger and log level.
func TestEventLogLinesNameTargetNamespace(t *testing.T) {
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
			name:    "database event of a mapped database",
			mapping: map[string]string{"src": "dst"},
			ns:      catalog.Namespace{Database: "src"},
			want:    map[string]any{"ns": "src", "targetNs": "dst"},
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
		{
			name:    "event without a namespace",
			mapping: map[string]string{"src": "dst"},
			want:    map[string]any{"ns": ""},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			resolver, err := sel.NewResolver(nil, nil, tt.mapping)
			require.NoError(t, err)

			var output bytes.Buffer

			base := zerolog.New(&output)
			previous, previousLevel := zerolog.DefaultContextLogger, zerolog.GlobalLevel()
			zerolog.DefaultContextLogger = &base
			// The skipped redelivery is logged at trace level.
			zerolog.SetGlobalLevel(zerolog.TraceLevel)
			t.Cleanup(func() {
				zerolog.DefaultContextLogger = previous
				zerolog.SetGlobalLevel(previousLevel)
			})

			change := &ChangeEvent{
				OperationType: Drop,
				Namespace:     tt.ns,
				ClusterTime:   bson.Timestamp{T: 123, I: 1},
			}

			// The event logger and the logger it puts into the context of
			// the catalog call.
			r := newInvalidateTestRepl(true, mdb.ServerVersion{8, 0, 0, 0})
			r.resolver = resolver
			lg := r.loggerForEvent(change)
			lg.Info("event logger")
			log.Ctx(lg.WithContext(t.Context())).Info("event context logger")

			r.traceReplaySkipped(log.New("repl"), change)

			// A mongos source expecting the invalidate of a movePrimary.
			r.armExpectedMovePrimaryInvalidate()
			require.NoError(t, r.handleInvalidate(t.Context(), change, &mockPool{}))

			// An invalidate nothing announced fails closed. The failure asks
			// for a pause from a goroutine that logs first: taking the request
			// joins that log line.
			r = &Repl{resolver: resolver, pauseCh: make(chan struct{}), doneCh: make(chan struct{})}
			require.Error(t, r.handleInvalidate(t.Context(), change, &mockPool{}))
			<-r.pauseCh

			var messages []string

			for line := range bytes.Lines(output.Bytes()) {
				var entry map[string]any
				require.NoError(t, json.Unmarshal(line, &entry))

				message, _ := entry["message"].(string)
				if _, named := entry["ns"]; !named {
					// The failure and its pause request name no namespace.
					assert.Contains(t, []string{"Invalidate event", "Change Replication is pausing"}, message)

					continue
				}

				messages = append(messages, message)
				got := map[string]any{"ns": entry["ns"]}

				if target, ok := entry["targetNs"]; ok {
					got["targetNs"] = target
				}

				assert.Equal(t, tt.want, got, message)
			}

			assert.Equal(t, []string{
				"event logger",
				"event context logger",
				"replayed event skipped",
				"expected movePrimary invalidate; will reconnect with startAfter the invalidate token",
				"unexpected change stream invalidate; failing closed",
			}, messages)
		})
	}
}
