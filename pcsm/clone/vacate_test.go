package clone //nolint:testpackage // Drives the unexported vacate of another task's copy.

import (
	"context"
	"maps"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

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

func (v *vacateCatalog) DropCollection(_ context.Context, db, coll string) error {
	v.dropped = append(v.dropped, db+"."+coll)
	delete(v.uuids, db+"."+coll)

	return nil
}

func (v *vacateCatalog) Rename(_ context.Context, db, coll, toDB, toColl string) error {
	from, to := db+"."+coll, toDB+"."+toColl
	v.renamed = append(v.renamed, from+" -> "+to)
	v.uuids[to] = v.uuids[from]
	v.sharded[to] = v.sharded[from]
	delete(v.uuids, from)
	delete(v.sharded, from)

	return nil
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

	uuid := func(b byte) *bson.Binary {
		return &bson.Binary{Subtype: bson.TypeBinaryUUID, Data: bytes16(b)}
	}
	task, moved, inTheWay := uuid(1), uuid(2), uuid(3)
	shardedOnly := strings.Repeat("c", 210) // 241 bytes on the target
	overBoth := strings.Repeat("c", 225)    // 256 bytes on the target

	for _, tt := range []struct {
		name          string
		targetSharded bool
		// copies are the catalog's copies by source namespace, each with
		// whether the run sharded it.
		copies map[string]*bson.Binary
		shard  map[string]bool
		// lookups are the source's answers, in order: the name of the moved
		// collection, then the name of the one in the way.
		lookups     []bson.D
		wantErr     string
		wantRenamed []string
	}{
		{
			name:    "a copy in the way at a name too long for the target",
			copies:  map[string]*bson.Binary{"a.c": moved, "a." + overBoth: inTheWay},
			lookups: []bson.D{mockCollectionNamed(overBoth, moved), mockCollectionNamed("", nil)},
			wantErr: "is 256 bytes long, the limit is 255",
		},
		{
			name:          "a sharded copy at a name over the sharded limit",
			targetSharded: true,
			copies:        map[string]*bson.Binary{"a.c": moved},
			shard:         map[string]bool{"a.c": true},
			lookups:       []bson.D{mockCollectionNamed(shardedOnly, moved)},
			wantErr:       "is 241 bytes long, the limit is 235",
		},
		{
			name:          "an unsharded copy at the same name",
			targetSharded: true,
			copies:        map[string]*bson.Binary{"a.c": moved},
			lookups:       []bson.D{mockCollectionNamed(shardedOnly, moved)},
			wantRenamed:   []string{"a.c -> a." + shardedOnly},
		},
		{
			name:        "a sharded copy on a replica set target",
			copies:      map[string]*bson.Binary{"a.c": moved},
			shard:       map[string]bool{"a.c": true},
			lookups:     []bson.D{mockCollectionNamed(shardedOnly, moved)},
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

			lookups := 0
			for _, cmd := range sent.all() {
				require.Equal(t, "listCollections", cmd.Name, "the source is asked for the name only")
				lookups++
			}

			if tt.wantErr == "" {
				require.NoError(t, err)
				assert.Equal(t, tt.wantRenamed, cat.renamed)
				assert.Empty(t, cat.dropped)

				return
			}

			require.ErrorContains(t, err, "check target namespaces: invalid namespace mapping")
			require.ErrorContains(t, err, tt.wantErr)
			assert.Equal(t, 1, lookups, "the copy in the way was looked up")
			assert.Empty(t, cat.dropped, "a copy was dropped")
			assert.Empty(t, cat.renamed, "a copy was moved")
		})
	}
}

func bytes16(b byte) []byte {
	data := make([]byte, 16)
	data[15] = b

	return data
}
