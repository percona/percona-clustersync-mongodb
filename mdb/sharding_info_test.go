package mdb_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-clustersync-mongodb/mdb"
)

// MongoDB 8.0 tracks an unsharded collection in config.collections once
// moveCollection has moved it: one chunk, key {_id: 1} and unsplittable true.
// It is not sharded: the clone must not shard it on the target, and a mapped
// namespace of it is held to the unsharded length limit.
func TestShardingInfo_TrackedUnshardedIsNotSharded(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name    string
		stored  bson.D
		sharded bool
	}{
		{
			name:    "sharded",
			stored:  bson.D{{"_id", "db.coll"}, {"key", bson.D{{"tenant", 1}}}},
			sharded: true,
		},
		{
			name:    "sharded on _id",
			stored:  bson.D{{"_id", "db.coll"}, {"key", bson.D{{"_id", 1}}}},
			sharded: true,
		},
		{
			name:    "sharded, named as splittable",
			stored:  bson.D{{"_id", "db.coll"}, {"key", bson.D{{"tenant", 1}}}, {"unsplittable", false}},
			sharded: true,
		},
		{
			name:   "tracked unsharded, as moveCollection leaves it",
			stored: bson.D{{"_id", "db.coll"}, {"key", bson.D{{"_id", 1}}}, {"unsplittable", true}},
		},
		{
			name:   "no entry fields",
			stored: bson.D{{"_id", "db.coll"}},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			raw, err := bson.Marshal(tt.stored)
			require.NoError(t, err)

			var info mdb.ShardingInfo
			require.NoError(t, bson.Unmarshal(raw, &info))

			assert.Equal(t, tt.sharded, info.IsSharded())
		})
	}
}
