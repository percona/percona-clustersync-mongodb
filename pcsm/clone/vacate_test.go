package clone //nolint:testpackage // Drives the unexported vacate of another task's copy.

import (
	"bytes"
	"context"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-clustersync-mongodb/log"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

// vacateCatalog holds the copies of a clone by source namespace. Every other
// method of Catalog is nil and panics: vacate must not call it.
type vacateCatalog struct {
	Catalog

	uuids   map[string]*bson.Binary
	sharded map[string]bool
	dropped []string
	renamed []string
}

func (v *vacateCatalog) CollectionUUID(db, coll string) (*bson.Binary, bool) {
	uuid, ok := v.uuids[db+"."+coll]

	return uuid, ok
}

func (v *vacateCatalog) CollectionExists(db, coll string) bool {
	_, ok := v.uuids[db+"."+coll]

	return ok
}

func (v *vacateCatalog) CollectionSharded(db, coll string) (bool, bool) {
	_, ok := v.uuids[db+"."+coll]

	return v.sharded[db+"."+coll], ok
}

func (*vacateCatalog) CollisionResolution() catalog.CollisionResolution {
	return catalog.CollisionDropDatabases
}

// DropCollection and Rename log through the context's logger, as the catalog's
// entry points do.
func (v *vacateCatalog) DropCollection(ctx context.Context, db, coll string) error {
	log.Ctx(ctx).Infof("catalog drop %s.%s", db, coll)
	v.dropped = append(v.dropped, db+"."+coll)
	delete(v.uuids, db+"."+coll)

	return nil
}

func (v *vacateCatalog) Rename(ctx context.Context, db, coll, toDB, toColl string) error {
	from, to := db+"."+coll, toDB+"."+toColl
	log.Ctx(ctx).Infof("catalog rename %s -> %s", from, to)
	v.renamed = append(v.renamed, from+" -> "+to)
	v.uuids[to] = v.uuids[from]
	v.sharded[to] = v.sharded[from]
	delete(v.uuids, from)
	delete(v.sharded, from)

	return nil
}

// A copy that follows its source collection to a new name is moved there only
// when the target can hold that name under the mapping. The check comes
// before anything is dropped or moved, the copy in the way at the new name
// included. The limit is the copy's: the source is asked for nothing but the
// name, which it can have given up again by then. Source database a maps to a
// 30-byte name.
func TestVacate_ChecksTheTargetNamespaceOfTheMove(t *testing.T) {
	t.Parallel()

	resolver, err := sel.NewResolver(nil, nil, map[string]string{"a": strings.Repeat("t", 30)})
	require.NoError(t, err)

	task, moved, inTheWay := testUUID(1), testUUID(2), testUUID(3)
	shardedOnly := strings.Repeat("c", 210) // 241 bytes on the target
	overBoth := strings.Repeat("c", 225)    // 256 bytes on the target

	for _, tt := range []struct {
		name          string
		targetSharded bool
		// copies are the catalog's copies by source namespace, each with
		// whether the migration sharded it.
		copies map[string]*bson.Binary
		shard  map[string]bool
		// lookups are the source's answers, in order: to the lookup of the moved
		// collection, then to that of the one in the way.
		lookups     []bson.D
		wantErr     string
		wantRenamed []string
	}{
		{
			name:    "a copy in the way at a name too long for the target",
			copies:  map[string]*bson.Binary{"a.c": moved, "a." + overBoth: inTheWay},
			lookups: append(mockSettledName(overBoth, moved), mockSettledName("", nil)...),
			wantErr: "is 256 bytes long, the limit is 255",
		},
		{
			name:          "a sharded copy at a name over the sharded limit",
			targetSharded: true,
			copies:        map[string]*bson.Binary{"a.c": moved},
			shard:         map[string]bool{"a.c": true},
			lookups:       mockSettledName(shardedOnly, moved),
			wantErr:       "is 241 bytes long, the limit is 235",
		},
		{
			name:          "an unsharded copy at the same name",
			targetSharded: true,
			copies:        map[string]*bson.Binary{"a.c": moved},
			lookups:       mockSettledName(shardedOnly, moved),
			wantRenamed:   []string{"a.c -> a." + shardedOnly},
		},
		{
			name:        "a sharded copy on a replica set target",
			copies:      map[string]*bson.Binary{"a.c": moved},
			shard:       map[string]bool{"a.c": true},
			lookups:     mockSettledName(shardedOnly, moved),
			wantRenamed: []string{"a.c -> a." + shardedOnly},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source, sent := newWireMockClient(t, tt.lookups...)
			cat := &vacateCatalog{uuids: tt.copies, sharded: map[string]bool{}}
			maps.Copy(cat.sharded, tt.shard)

			c := NewClone(source, nil, cat, resolver, &Options{}, tt.targetSharded)

			err := c.vacateForeignCopy(t.Context(), catalog.Namespace{Database: "a", Collection: "c"}, task)

			var asked []string
			for _, cmd := range sent.all() {
				asked = append(asked, cmd.Name)
			}
			require.Equal(t, []string{"listCollections", "appendOplogNote", "listCollections"}, asked,
				"the source is asked for the settled name of the moved collection only")

			if tt.wantErr == "" {
				require.NoError(t, err)
				assert.Equal(t, tt.wantRenamed, cat.renamed)
				assert.Empty(t, cat.dropped)

				return
			}

			require.ErrorContains(t, err, "check target namespaces: invalid namespace mapping")
			require.ErrorContains(t, err, tt.wantErr)
			assert.Empty(t, cat.dropped, "a copy was dropped")
			assert.Empty(t, cat.renamed, "a copy was moved")
		})
	}
}

// The source lookup of a hop logs its retries under that hop's copy too. The
// second hop's lookup fails with an error PCSM retries and the driver
// doesn't; the deadline ends the backoff.
//
//nolint:paralleltest // swaps the process logger
func TestVacate_LookupRetryLogsItsHop(t *testing.T) {
	output := captureProcessLog(t)

	resolver, err := sel.NewResolver(nil, nil, map[string]string{"a": "b"})
	require.NoError(t, err)

	task, moved, inTheWay := testUUID(1), testUUID(2), testUUID(3)
	source, _ := newWireMockClient(t, append(mockSettledName("d", moved), bson.D{
		{"ok", 0}, {"code", 117}, {"codeName", "ConflictingOperationInProgress"}, {"errmsg", "conflicting"},
	})...)
	cat := &vacateCatalog{
		uuids:   map[string]*bson.Binary{"a.c": moved, "a.d": inTheWay},
		sharded: map[string]bool{},
	}
	c := NewClone(source, nil, cat, resolver, &Options{}, false)

	taskNS := catalog.Namespace{Database: "a", Collection: "c"}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	ctx = log.New("clone").With(nsAttrs(resolver, taskNS)...).WithContext(ctx)

	require.Error(t, c.vacateForeignCopy(ctx, taskNS, task))
	assert.Empty(t, cat.dropped)
	assert.Empty(t, cat.renamed)

	var retries []string

	for line := range strings.Lines(output.String()) {
		if strings.Contains(line, "Transient error") {
			retries = append(retries, line)
		}
	}

	require.Len(t, retries, 1, output.String())
	assert.Contains(t, retries[0], `"ns":"a.d","targetNs":"b.d"`)
	assert.Equal(t, 1, strings.Count(retries[0], `"ns"`), retries[0])
	assert.Equal(t, 1, strings.Count(retries[0], `"targetNs"`), retries[0])
}

// Each hop of a vacate chain logs, and has the catalog log, under the copy it
// acts on, scoped from the clone's logger: never under the task's collection
// or the previous hop's. Task a.c clears a.c, whose copy belongs under a.d,
// where a copy of a collection the source dropped is in the way. The lines
// are read raw: a decoded map hides a repeated key.
//
//nolint:paralleltest // swaps the process logger
func TestVacate_EachHopLogsItsOwnNamespace(t *testing.T) {
	output := captureProcessLog(t)

	resolver, err := sel.NewResolver(nil, nil, map[string]string{"a": "b"})
	require.NoError(t, err)

	task, moved, inTheWay := testUUID(1), testUUID(2), testUUID(3)
	source, _ := newWireMockClient(t, append(append(mockSettledName("d", moved), mockSettledName("", nil)...),
		mockCursor("config.databases"))...) // a.d is gone, and no movePrimary ran
	cat := &vacateCatalog{
		uuids:   map[string]*bson.Binary{"a.c": moved, "a.d": inTheWay},
		sharded: map[string]bool{},
	}
	c := NewClone(source, nil, cat, resolver, &Options{}, false)

	// The task's own logger names its collection.
	taskNS := catalog.Namespace{Database: "a", Collection: "c"}
	ctx := log.New("clone").With(nsAttrs(resolver, taskNS)...).WithContext(t.Context())

	require.NoError(t, c.vacateForeignCopy(ctx, taskNS, task))
	require.Equal(t, []string{"a.d"}, cat.dropped)
	require.Equal(t, []string{"a.c -> a.d"}, cat.renamed)

	want := map[string]string{
		`removed from \"a.d\"`:             `"ns":"a.d","targetNs":"b.d"`,
		"catalog drop a.d":                 `"ns":"a.d","targetNs":"b.d"`,
		`follows its source collection to`: `"ns":"a.c","targetNs":"b.c"`,
		"catalog rename a.c -> a.d":        `"ns":"a.c","targetNs":"b.c"`,
	}
	found := map[string]bool{}

	for line := range strings.Lines(output.String()) {
		for message, fields := range want {
			if !strings.Contains(line, message) {
				continue
			}

			found[message] = true

			assert.Contains(t, line, fields)
			assert.Equal(t, 1, strings.Count(line, `"ns"`), line)
			assert.Equal(t, 1, strings.Count(line, `"targetNs"`), line)
		}
	}

	for message := range want {
		assert.True(t, found[message], "no line %q in:\n%s", message, output.String())
	}
}

func testUUID(b byte) *bson.Binary {
	data := make([]byte, 16)
	data[15] = b

	return &bson.Binary{Subtype: bson.TypeBinaryUUID, Data: data}
}

// mockSettledName is the source's answers to a lookup that settles: the same
// name before and after the wait for open writes.
func mockSettledName(name string, uuid *bson.Binary) []bson.D {
	return []bson.D{mockCollectionNamed(name, uuid), mockOK(), mockCollectionNamed(name, uuid)}
}

// mockCollectionNamed is the source's answer to a lookup of a collection by
// UUID: the collection's current name, or no collection when name is empty.
func mockCollectionNamed(name string, uuid *bson.Binary) bson.D {
	if name == "" {
		return mockCursor("a.$cmd.listCollections")
	}

	return mockCursor("a.$cmd.listCollections", bson.D{
		{"name", name},
		{"type", "collection"},
		{"options", bson.D{}},
		{"info", bson.D{{"readOnly", false}, {"uuid", *uuid}}},
	})
}

// captureProcessLog sends the process logger, which log.New scopes, to the
// returned buffer until the test ends. The test must not run in parallel.
func captureProcessLog(t *testing.T) *bytes.Buffer {
	t.Helper()

	var output bytes.Buffer

	base := zerolog.New(&output)
	previous, previousLevel := zerolog.DefaultContextLogger, zerolog.GlobalLevel()
	zerolog.DefaultContextLogger = &base
	zerolog.SetGlobalLevel(zerolog.DebugLevel)
	t.Cleanup(func() {
		zerolog.DefaultContextLogger = previous
		zerolog.SetGlobalLevel(previousLevel)
	})

	return &output
}
