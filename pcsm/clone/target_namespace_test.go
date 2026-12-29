package clone //nolint:testpackage // Holds the unexported inventory check.

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/mdb"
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

// shardedCatalog records the collections the clone shards on the target. Every
// other method of Catalog is nil and panics: shardCollection must not call it.
type shardedCatalog struct {
	Catalog

	sharded []string
}

func (s *shardedCatalog) ShardCollection(_ context.Context, db, coll string, _ bson.D, _ bool) error {
	s.sharded = append(s.sharded, db+"."+coll)

	return nil
}

// The clone reads whether a collection is sharded again right before it
// shards it on the target. The inventory, or the retry after a rename, can
// have read it as unsharded and passed a name of 236 to 255 target bytes: one
// the source sharded since then is refused here, before the target is sent a
// shardCollection it would refuse.
func TestShardCollection_ChecksTheShardedLimitBeforeSending(t *testing.T) {
	t.Parallel()

	resolver, resolverErr := sel.NewResolver(nil, nil, map[string]string{"a": strings.Repeat("t", 30)})
	require.NoError(t, resolverErr)

	// 30 + 1 + 210 = 241 bytes on the target: over the sharded limit only.
	shardedOnly := catalog.Namespace{Database: "a", Collection: strings.Repeat("c", 210)}
	// 30 + 1 + 204 = 235 bytes on the target: the sharded limit.
	atLimit := catalog.Namespace{Database: "a", Collection: strings.Repeat("c", 204)}

	for _, tt := range []struct {
		name string
		ns   catalog.Namespace
		// source is what the source answers, in order: its config.collections
		// entry, then the chunks of a sharded collection.
		source      []bson.D
		wantErr     string
		wantSharded []string
	}{
		{
			name:    "sharded on the source by now, over the sharded limit",
			ns:      shardedOnly,
			source:  []bson.D{mockShardedCollection(), mockChunks()},
			wantErr: "is 241 bytes long, the limit is 235",
		},
		{
			name:        "sharded on the source, at the sharded limit",
			ns:          atLimit,
			source:      []bson.D{mockShardedCollection(), mockChunks()},
			wantSharded: []string{atLimit.String()},
		},
		{
			name:   "unsharded on the source, over the sharded limit",
			ns:     shardedOnly,
			source: []bson.D{mockCursor("config.collections"), mockCursor("config.chunks")},
		},
		{
			// As in the middle of a rename on MongoDB 6.0. The caller copies it again.
			name:    "sharded on the source, without an entry for now",
			ns:      atLimit,
			source:  []bson.D{mockCursor("config.collections"), mockChunks(mdb.ChunkInfo{Shard: "s1"})},
			wantErr: NamespaceNotFoundError{atLimit.Database, atLimit.Collection}.Error(),
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source, _ := newWireMockClient(t, tt.source...)
			target, sent := newWireMockClient(t)
			cat := &shardedCatalog{}
			c := NewClone(source, target, cat, resolver, &Options{SkipPresplit: true}, true)

			err := c.shardCollection(t.Context(), tt.ns, &bson.Binary{Subtype: bson.TypeBinaryUUID, Data: make([]byte, 16)})
			if tt.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tt.wantErr)
			}

			assert.Equal(t, tt.wantSharded, cat.sharded)
			assert.Empty(t, sent.all(), "the clone sent a command to the target itself")
		})
	}
}
