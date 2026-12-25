package mdb_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-clustersync-mongodb/mdb"
)

func TestCollStats_DecodeFromFloat64(t *testing.T) {
	t.Parallel()

	input := bson.M{
		"count":      0.1,
		"size":       73179136.2,
		"avgObjSize": 0.3,
	}

	data, err := bson.Marshal(input)
	require.NoError(t, err)

	var stats mdb.CollStats
	err = bson.Unmarshal(data, &stats)
	require.NoError(t, err)

	assert.Equal(t, int64(0), stats.Count)
	assert.Equal(t, int64(73179136), stats.Size)
	assert.Equal(t, int64(0), stats.AvgObjSize)
}

func TestShardingInfo_IsSharded(t *testing.T) {
	t.Parallel()

	assert.False(t, mdb.ShardingInfo{}.IsSharded())
	assert.True(t, mdb.ShardingInfo{ShardKey: bson.D{{Key: "tenant", Value: 1}}}.IsSharded())
}
