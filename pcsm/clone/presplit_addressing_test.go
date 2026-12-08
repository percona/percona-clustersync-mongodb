//nolint:testpackage // drives the unexported presplit through the driver's wire mock
package clone

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/drivertest"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/xoptions"

	"github.com/percona/percona-clustersync-mongodb/log"
	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

// wireCommand is what a command sent to a mock deployment addressed.
type wireCommand struct {
	// DB is the database the command was sent to.
	DB string
	// Name is the command name.
	Name string
	// Arg is the command's own value when it is a string: the namespace of
	// split, moveChunk and dataSize, the collection of find.
	Arg string
	// ID is the _id a find filters by, when it is a string.
	ID string
}

// wireLog records every command a client sends.
type wireLog struct {
	lock sync.Mutex
	sent []wireCommand
}

func (w *wireLog) started(_ context.Context, e *event.CommandStartedEvent) {
	arg, _ := e.Command.Lookup(e.CommandName).StringValueOK()
	id, _ := e.Command.Lookup("filter", "_id").StringValueOK()

	w.lock.Lock()
	defer w.lock.Unlock()

	w.sent = append(w.sent, wireCommand{DB: e.DatabaseName, Name: e.CommandName, Arg: arg, ID: id})
}

func (w *wireLog) all() []wireCommand {
	w.lock.Lock()
	defer w.lock.Unlock()

	return slices.Clone(w.sent)
}

// newWireMockClient returns a client of the driver's mock deployment, which
// answers with responses in order, and the record of every command sent to
// it. A command beyond the responses fails. The mock serves one command at a
// time.
func newWireMockClient(t *testing.T, responses ...bson.D) (*mongo.Client, *wireLog) {
	t.Helper()

	sent := &wireLog{}
	opts := options.Client().SetMonitor(&event.CommandMonitor{Started: sent.started})
	require.NoError(t, xoptions.SetInternalClientOptions(opts, "deployment", drivertest.NewMockDeployment(responses...)))
	client, err := mongo.Connect(opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })

	return client, sent
}

func mockOK() bson.D {
	return bson.D{{"ok", 1}}
}

func mockListShards(shards ...string) bson.D {
	list := make(bson.A, len(shards))
	for i, shard := range shards {
		list[i] = bson.D{{"_id", shard}}
	}

	return bson.D{{"ok", 1}, {"shards", list}}
}

func mockCursor(ns string, docs ...bson.D) bson.D {
	batch := make(bson.A, len(docs))
	for i, doc := range docs {
		batch[i] = doc
	}

	return bson.D{
		{"ok", 1},
		{"cursor", bson.D{{"id", int64(0)}, {"ns", ns}, {"firstBatch", batch}}},
	}
}

// mockShardedCollection is the target's config.collections entry. The mock
// answers whatever is asked, so its _id is not what a test asserts.
func mockShardedCollection() bson.D {
	return mockCursor("config.collections", bson.D{
		{"_id", "any.c"},
		{"key", bson.D{{"_id", 1}}},
		{"uuid", bson.Binary{Subtype: bson.TypeBinaryUUID, Data: make([]byte, 16)}},
	})
}

func mockChunks(chunks ...mdb.ChunkInfo) bson.D {
	docs := make([]bson.D, len(chunks))
	for i, chunk := range chunks {
		docs[i] = bson.D{{"shard", chunk.Shard}, {"min", chunk.Min}, {"max", chunk.Max}}
	}

	return mockCursor("config.chunks", docs...)
}

var presplitAddressingCases = []struct { //nolint:gochecknoglobals // Shared by the presplit addressing tests.
	name    string
	mapping map[string]string
	// wantTarget is the namespace the target commands must name.
	wantTarget string
}{
	{"no mapping", nil, "src.c"},
	{"mapped database", map[string]string{"src": "dst"}, "dst.c"},
}

// Mirroring a ranged layout names the resolved target namespace in split, in
// the target's config.collections lookup and in moveChunk. The source is only
// asked for its shards.
func TestPresplit_TargetCommandsNameResolvedDatabase(t *testing.T) {
	t.Parallel()

	for _, tt := range presplitAddressingCases {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			lower := mdb.ChunkInfo{Min: bson.D{{"_id", bson.MinKey{}}}, Max: bson.D{{"_id", 10}}}
			upper := mdb.ChunkInfo{Min: bson.D{{"_id", 10}}, Max: bson.D{{"_id", bson.MaxKey{}}}}

			source, sourceSent := newWireMockClient(t, mockListShards("s0", "s1"))
			// After the split both chunks are on t0; the second belongs on t1.
			target, targetSent := newWireMockClient(t,
				mockListShards("t0", "t1"),
				mockOK(),
				mockShardedCollection(),
				mockChunks(
					mdb.ChunkInfo{Shard: "t0", Min: lower.Min, Max: lower.Max},
					mdb.ChunkInfo{Shard: "t0", Min: upper.Min, Max: upper.Max},
				),
				mockOK(),
			)

			resolver, err := sel.NewResolver(nil, nil, tt.mapping)
			require.NoError(t, err)

			shInfo := &mdb.ShardingInfo{
				ShardKey: bson.D{{"_id", int32(1)}},
				Chunks: []mdb.ChunkInfo{
					{Shard: "s0", Min: lower.Min, Max: lower.Max},
					{Shard: "s1", Min: upper.Min, Max: upper.Max},
				},
			}
			ns := catalog.Namespace{Database: "src", Collection: "c"}

			// presplit logs through the clone task's logger, which names the
			// task's namespace.
			var logged bytes.Buffer
			base := zerolog.New(&logged).WithContext(t.Context())
			ctx := log.Ctx(base).With(nsAttrs(resolver, ns)...).WithContext(base)

			require.NoError(t, presplit(ctx, source, target, resolver, ns, shInfo, newShardSizes()))

			assert.Equal(t, []wireCommand{
				{DB: "admin", Name: "listShards"},
				{DB: "admin", Name: "split", Arg: tt.wantTarget},
				{DB: "config", Name: "find", Arg: "collections", ID: tt.wantTarget},
				{DB: "config", Name: "find", Arg: "chunks"},
				{DB: "admin", Name: "moveChunk", Arg: tt.wantTarget},
			}, targetSent.all())
			assert.Equal(t, []wireCommand{{DB: "admin", Name: "listShards"}}, sourceSent.all())

			// The line presplit logs keeps the source namespace as ns, and
			// names each namespace once.
			var entry map[string]any
			require.NoError(t, json.Unmarshal(logged.Bytes(), &entry))
			assert.Equal(t, "src.c", entry["ns"])
			assert.Equal(t, 1, strings.Count(logged.String(), `"ns"`), logged.String())
			if tt.mapping == nil {
				assert.NotContains(t, entry, "targetNs")
			} else {
				assert.Equal(t, tt.wantTarget, entry["targetNs"])
				assert.Equal(t, 1, strings.Count(logged.String(), `"targetNs"`), logged.String())
			}
		})
	}
}

// Size-weighted placement names the resolved target namespace on the target,
// while the source size estimate and the placement ledger keep the source
// namespace. One chunk keeps the estimate to one command at a time.
func TestPresplitRangedUneven_SourceAndLedgerKeepSourceNamespace(t *testing.T) {
	t.Parallel()

	for _, tt := range presplitAddressingCases {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			const chunkSize = int64(1000)

			chunk := mdb.ChunkInfo{Min: bson.D{{"_id", bson.MinKey{}}}, Max: bson.D{{"_id", bson.MaxKey{}}}}

			source, sourceSent := newWireMockClient(t, bson.D{{"ok", 1}, {"size", chunkSize}})
			// The chunk is on t1; an empty ledger places it on t0.
			target, targetSent := newWireMockClient(t,
				mockShardedCollection(),
				mockChunks(mdb.ChunkInfo{Shard: "t1", Min: chunk.Min, Max: chunk.Max}),
				mockOK(),
			)

			resolver, err := sel.NewResolver(nil, nil, tt.mapping)
			require.NoError(t, err)

			shInfo := &mdb.ShardingInfo{
				ShardKey: bson.D{{"_id", int32(1)}},
				Chunks:   []mdb.ChunkInfo{{Shard: "s0", Min: chunk.Min, Max: chunk.Max}},
			}
			ns := catalog.Namespace{Database: "src", Collection: "c"}
			ledger := newShardSizes()

			require.NoError(t, presplitRangedUneven(
				t.Context(), source, target, resolver, ns, shInfo, []string{"t0", "t1"}, ledger,
			))

			assert.Equal(t, []wireCommand{{DB: "admin", Name: "dataSize", Arg: "src.c"}}, sourceSent.all())
			assert.Equal(t, []wireCommand{
				{DB: "config", Name: "find", Arg: "collections", ID: tt.wantTarget},
				{DB: "config", Name: "find", Arg: "chunks"},
				{DB: "admin", Name: "moveChunk", Arg: tt.wantTarget},
			}, targetSent.all())

			assert.Equal(t, []string{"src.c"}, slices.Collect(maps.Keys(ledger.held)),
				"the placement ledger is keyed by source namespace")
			assert.Equal(t, chunkSize, ledger.sizes["t0"])

			ledger.release(ns.String())
			assert.Zero(t, ledger.sizes["t0"], "the source namespace releases the charge")
		})
	}
}
