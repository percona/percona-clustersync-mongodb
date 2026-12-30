package catalog //nolint:testpackage // Exercises catalog sends through the driver's wire mock.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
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
	"github.com/percona/percona-clustersync-mongodb/sel"
)

// shardCollection and renameCollection are sent to admin: the target database
// is only in their payload.
func TestAdminCommandsNameResolvedTarget(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name    string
		mapping map[string]string
		// wantA and wantB are the target databases of source databases a
		// and b.
		wantA, wantB string
	}{
		{"no mapping", nil, "a", "b"},
		{"source a mapped", map[string]string{"a": "x"}, "x", "b"},
		{"both mapped", map[string]string{"a": "x", "b": "y"}, "x", "y"},
		{"chain resolves one hop", map[string]string{"a": "b", "b": "c"}, "b", "c"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cat, sent := newMockDocumentCatalog(t, mappedResolver(t, tt.mapping), 4)
			shardKey := bson.D{{"region", 1}}

			require.NoError(t, cat.ShardCollection(t.Context(), "a", "items", shardKey, false))
			require.NoError(t, cat.ShardCollection(t.Context(), "b", "items", shardKey, true))
			// The catalog stays keyed by the source database.
			assert.True(t, cat.Databases["a"].Collections["items"].Sharded)
			assert.True(t, cat.Databases["b"].Collections["items"].Sharded)
			require.NoError(t, cat.Rename(t.Context(), "a", "items", "b", "moved"))
			require.NoError(t, cat.Rename(t.Context(), "b", "items", "b", "kept"))

			commands := sent.all()
			require.Len(t, commands, 4)
			for _, command := range commands {
				assert.Equal(t, "admin", command.Lookup("$db").StringValue())
			}

			assert.Equal(t, tt.wantA+".items", commands[0].Lookup("shardCollection").StringValue())
			assert.Equal(t, bson.Raw(mustMarshalDocument(t, shardKey)), commands[0].Lookup("key").Document())
			_, err := commands[0].LookupErr("unique")
			require.Error(t, err, "a non-unique shard key sends no unique")
			assert.Equal(t, tt.wantB+".items", commands[1].Lookup("shardCollection").StringValue())
			assert.True(t, commands[1].Lookup("unique").Boolean())

			assert.Equal(t, tt.wantA+".items", commands[2].Lookup("renameCollection").StringValue())
			assert.Equal(t, tt.wantB+".moved", commands[2].Lookup("to").StringValue())
			assert.Equal(t, tt.wantB+".items", commands[3].Lookup("renameCollection").StringValue())
			assert.Equal(t, tt.wantB+".kept", commands[3].Lookup("to").StringValue())

			// The claims are keyed by target database, their values are source
			// databases.
			assert.Equal(t, map[string]string{tt.wantA: "a", tt.wantB: "b"}, collisionCheckpoint(t, cat).TargetDatabases)
		})
	}
}

// Every database command of a gated method addresses the target database its
// source database resolves to.
func TestGatedSendsAddressResolvedTarget(t *testing.T) {
	t.Parallel()

	keys := mustMarshalDocument(t, bson.D{{"value", 1}})
	size := int64(4096)
	level := "moderate"
	ttl := int64(60)

	for _, tt := range []struct {
		command string
		send    func(ctx context.Context, cat *Catalog, db string) error
	}{
		{"create", func(ctx context.Context, cat *Catalog, db string) error {
			return cat.CreateCollection(ctx, db, "items", &CreateCollectionOptions{})
		}},
		{"create", func(ctx context.Context, cat *Catalog, db string) error {
			return cat.CreateCollection(ctx, db, "view", &CreateCollectionOptions{ViewOn: "items", Pipeline: bson.A{}})
		}},
		{"drop", func(ctx context.Context, cat *Catalog, db string) error {
			return cat.DropCollection(ctx, db, "items")
		}},
		{"createIndexes", func(ctx context.Context, cat *Catalog, db string) error {
			return cat.CreateIndexes(ctx, db, "items",
				[]*mdb.IndexSpecification{{Name: "value_1", KeysDocument: keys, Version: 2}})
		}},
		{"collMod", func(ctx context.Context, cat *Catalog, db string) error {
			return cat.ModifyCappedCollection(ctx, db, "items", &size, nil)
		}},
		{"collMod", func(ctx context.Context, cat *Catalog, db string) error {
			return cat.ModifyView(ctx, db, "view", "items", bson.A{})
		}},
		{"collMod", func(ctx context.Context, cat *Catalog, db string) error {
			return cat.ModifyChangeStreamPreAndPostImages(ctx, db, "items", true)
		}},
		{"collMod", func(ctx context.Context, cat *Catalog, db string) error {
			return cat.ModifyValidation(ctx, db, "items", nil, &level, nil)
		}},
		{"collMod", func(ctx context.Context, cat *Catalog, db string) error {
			return cat.ModifyIndex(ctx, db, "items", &ModifyIndexOption{Name: "value_1", ExpireAfterSeconds: &ttl})
		}},
		{"dropIndexes", func(ctx context.Context, cat *Catalog, db string) error {
			return cat.DropIndex(ctx, db, "items", "value_1")
		}},
	} {
		for _, mapped := range []bool{true, false} {
			name := tt.command + "/unmapped"
			if mapped {
				name = tt.command + "/mapped"
			}

			t.Run(name, func(t *testing.T) {
				t.Parallel()

				want, mapping := "src", map[string]string(nil)
				if mapped {
					want, mapping = "dst", map[string]string{"src": "dst"}
				}
				cat, sent := newMockDocumentCatalog(t, mappedResolver(t, mapping), 1)

				require.NoError(t, tt.send(t.Context(), cat, "src"))

				commands := sent.all()
				require.Len(t, commands, 1)
				elements, err := commands[0].Elements()
				require.NoError(t, err)
				assert.Equal(t, tt.command, elements[0].Key())
				assert.Equal(t, want, commands[0].Lookup("$db").StringValue())
				assert.Equal(t, map[string]string{want: "src"}, collisionCheckpoint(t, cat).TargetDatabases)
			})
		}
	}
}

func TestTargetIndexSpec(t *testing.T) {
	t.Parallel()

	mappedPair := databasePair{source: "src", target: "dst"}
	samePair := databasePair{source: "src", target: "src"}

	t.Run("a named specification is sent as a copy naming the target", func(t *testing.T) {
		t.Parallel()

		unique := true
		spec := &mdb.IndexSpecification{Name: "value_1", Namespace: "src.items", Version: 2, Unique: &unique}

		sent := mappedPair.targetIndexSpec(spec, "items")

		assert.NotSame(t, spec, sent)
		assert.Equal(t, "dst.items", sent.Namespace)
		assert.Equal(t, "src.items", spec.Namespace, "the stored specification is not changed")
		sent.Namespace, sent.Collation = spec.Namespace, spec.Collation
		assert.Equal(t, spec, sent, "nothing but the namespace and the collation differs")
	})

	t.Run("the target namespace is the collection sent to", func(t *testing.T) {
		t.Parallel()

		spec := &mdb.IndexSpecification{Name: "value_1", Namespace: "src.before_rename"}

		assert.Equal(t, "dst.items", mappedPair.targetIndexSpec(spec, "items").Namespace)
	})

	t.Run("an empty namespace stays empty", func(t *testing.T) {
		t.Parallel()

		spec := &mdb.IndexSpecification{Name: "value_1"}

		assert.Empty(t, mappedPair.targetIndexSpec(spec, "items").Namespace)
	})

	t.Run("a database that keeps its name sends the namespace as it is", func(t *testing.T) {
		t.Parallel()

		spec := &mdb.IndexSpecification{Name: "value_1", Namespace: "src.before_rename"}

		assert.Equal(t, "src.before_rename", samePair.targetIndexSpec(spec, "items").Namespace)
	})

	simple := bson.Raw(mustMarshalDocument(t, bson.D{{"locale", "simple"}}))
	french := bson.Raw(mustMarshalDocument(t, bson.D{{"locale", "fr"}}))

	for _, tt := range []struct {
		name string
		spec mdb.IndexSpecification
		want bson.Raw
	}{
		{"no collation is sent as the simple one", mdb.IndexSpecification{Version: 2}, simple},
		{"a collation is kept", mdb.IndexSpecification{Version: 2, Collation: french}, french},
		{"a version 1 index has none", mdb.IndexSpecification{Version: 1}, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stored := tt.spec

			assert.Equal(t, tt.want, samePair.targetIndexSpec(&tt.spec, "items").Collation)
			assert.Equal(t, stored, tt.spec, "the stored specification is not changed")
		})
	}
}

func TestPairTargetNSForReport(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "dst.items", databasePair{source: "src", target: "dst"}.targetNSForReport("items"))
	assert.Empty(t, databasePair{source: "src", target: "src"}.targetNSForReport("items"))
}

// A target namespace is shown as a [Namespace] of the same names is, in the
// text of an error and of a log line. The key of its claim is not what is
// shown: without a collection it keeps the dot.
func TestTargetNamespace(t *testing.T) {
	t.Parallel()

	cat := NewCatalog(nil, nil, mdb.ServerVersion{}, CollisionFailCollections,
		mappedResolver(t, map[string]string{"src": "dst"}))

	for _, tt := range []struct {
		name   string
		source Namespace
		// want holds the names of the target namespace.
		want Namespace
		key  string
	}{
		{
			name:   "mapped",
			source: Namespace{Database: "src", Collection: "items"},
			want:   Namespace{Database: "dst", Collection: "items"},
			key:    "dst.items",
		},
		{
			name:   "unmapped",
			source: Namespace{Database: "other", Collection: "items"},
			want:   Namespace{Database: "other", Collection: "items"},
			key:    "other.items",
		},
		{
			name:   "dotted collection",
			source: Namespace{Database: "src", Collection: "system.views"},
			want:   Namespace{Database: "dst", Collection: "system.views"},
			key:    "dst.system.views",
		},
		{
			name:   "no collection",
			source: Namespace{Database: "src"},
			want:   Namespace{Database: "dst"},
			key:    "dst.",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			target := cat.targetNS(tt.source)

			assert.Equal(t, tt.want.String(), target.String())
			assert.Equal(t, fmt.Sprintf("%s %q", tt.want, tt.want), fmt.Sprintf("%s %q", target, target))
			assert.Equal(t, tt.key, claimKey(target))
		})
	}
}

// A catalog log line names the target namespace only when the source
// database has another name on the target.
func TestCatalogLogLineNamesTargetNamespace(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name    string
		mapping map[string]string
		want    any
	}{
		{"mapped", map[string]string{"src": "dst"}, "dst.items"},
		{"unmapped", nil, nil},
		{"another database mapped", map[string]string{"other": "dst"}, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var output bytes.Buffer
			base := zerolog.New(&output)
			ctx := base.WithContext(t.Context())
			cat := NewCatalog(nil, nil, mdb.ServerVersion{}, CollisionDropCollections, mappedResolver(t, tt.mapping))

			cat.nsLogger(ctx, "src", "items").With(log.NS("src", "items")).Info("line")

			var entry map[string]any
			require.NoError(t, json.Unmarshal(output.Bytes(), &entry))
			assert.Equal(t, "src.items", entry["ns"])
			assert.Equal(t, tt.want, entry["targetNs"])
		})
	}
}

// sentDocuments records the full document of every command a client sends.
type sentDocuments struct {
	lock sync.Mutex
	raw  []bson.Raw
}

func (s *sentDocuments) started(_ context.Context, e *event.CommandStartedEvent) {
	s.lock.Lock()
	defer s.lock.Unlock()

	s.raw = append(s.raw, append(bson.Raw(nil), e.Command...))
}

func (s *sentDocuments) all() []bson.Raw {
	s.lock.Lock()
	defer s.lock.Unlock()

	return append([]bson.Raw(nil), s.raw...)
}

// newMockDocumentCatalog returns a catalog under [CollisionDropCollections],
// which checks no database, whose target is the driver's mock deployment
// answering ok to commands commands, and the record of the documents sent.
func newMockDocumentCatalog(t *testing.T, resolver sel.Resolver, commands int) (*Catalog, *sentDocuments) {
	t.Helper()

	responses := make([]bson.D, commands)
	for i := range responses {
		responses[i] = bson.D{{"ok", 1}}
	}

	sent := &sentDocuments{}
	opts := options.Client().SetMonitor(&event.CommandMonitor{Started: sent.started})
	require.NoError(t, xoptions.SetInternalClientOptions(opts, "deployment", drivertest.NewMockDeployment(responses...)))
	client, err := mongo.Connect(opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })

	return NewCatalog(nil, client, mdb.ServerVersion{}, CollisionDropCollections, resolver), sent
}

func mustMarshalDocument(t *testing.T, v any) []byte {
	t.Helper()

	raw, err := bson.Marshal(v)
	require.NoError(t, err)

	return raw
}
