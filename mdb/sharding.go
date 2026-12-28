package mdb

import (
	"context"
	"slices"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/log"
)

// movePrimaryPollInterval is the delay between two looks for a running movePrimary.
const movePrimaryPollInterval = time.Second

// DatabasePlacementTime returns the cluster time database db was last placed
// on a primary shard: config.databases keeps it as the database version's
// timestamp, set when the database is created and by every movePrimary. A
// database config.databases does not list returns ErrNotFound. It must be run
// against a mongos.
func DatabasePlacementTime(ctx context.Context, m *mongo.Client, db string) (bson.Timestamp, error) {
	version, err := getDatabaseVersion(ctx, m, db)

	return version.Timestamp, err
}

// PrimaryMovedSince reports whether movePrimary ran on database db after since.
// It is false for a replica set, which has no config.databases, and for a database
// that was dropped, or dropped and created again and not moved.
func PrimaryMovedSince(ctx context.Context, m *mongo.Client, db string, since bson.Timestamp) (bool, error) {
	version, err := getDatabaseVersion(ctx, m, db)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}

	return version.LastMod > 1 && version.Timestamp.After(since), err
}

// WaitForMovePrimary waits until no movePrimary runs on database db. A replica
// set never runs one. A move whose old primary shard has just stepped down is
// missed until the new primary of that shard has recovered it.
func WaitForMovePrimary(ctx context.Context, m *mongo.Client, db string) error {
	for waiting := false; ; waiting = true {
		running, err := isMovePrimaryRunning(ctx, m, db)
		if err != nil || !running {
			return err
		}

		if !waiting {
			log.Ctx(ctx).Warnf("movePrimary is running on database %s; waiting for its end", db)
		}

		err = waitRetry(ctx, movePrimaryPollInterval)
		if err != nil {
			return err
		}
	}
}

// isMovePrimaryRunning looks for the operation the old primary shard lists from
// before it copies the first collection until the move is over or undone.
func isMovePrimaryRunning(ctx context.Context, m *mongo.Client, db string) (bool, error) {
	var moves []bson.Raw

	err := RunWithRetry(ctx, func(ctx context.Context) error {
		cur, err := currentOpDatabase(m).Aggregate(ctx, mongo.Pipeline{
			{{"$currentOp", bson.D{{"allUsers", true}}}},
			{{"$match", bson.D{{"desc", "MovePrimaryCoordinator"}, {"ns", db}}}},
		})
		if err != nil {
			return err //nolint:wrapcheck // Wrapped below.
		}

		return cur.All(ctx, &moves)
	}, DefaultRetryInterval, DefaultMaxRetries)

	return len(moves) > 0, errors.Wrapf(err, "look for a movePrimary of %s", db)
}

// databaseVersion is the version config.databases keeps of a database.
type databaseVersion struct {
	Timestamp bson.Timestamp `bson:"timestamp"`
	LastMod   int64          `bson:"lastMod"` // 1 when the database is created, counted up by movePrimary
}

func getDatabaseVersion(ctx context.Context, m *mongo.Client, db string) (databaseVersion, error) {
	version, err := RunWithRetryVal(ctx, func(ctx context.Context) (databaseVersion, error) {
		var entry struct {
			Version databaseVersion `bson:"version"`
		}

		err := m.Database("config").
			Collection("databases").
			FindOne(ctx, bson.D{{"_id", db}}).
			Decode(&entry)

		return entry.Version, err //nolint:wrapcheck // ErrNoDocuments is checked below, the rest wrapped.
	}, DefaultRetryInterval, DefaultMaxRetries)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return databaseVersion{}, ErrNotFound
		}

		return databaseVersion{}, errors.Wrapf(err, "find database %s in config.databases", db)
	}

	return version, nil
}

// ListShards returns the shard IDs of the sharded cluster, sorted.
// It must be run against a mongos.
func ListShards(ctx context.Context, m *mongo.Client) ([]string, error) {
	type shardEntry struct {
		ID string `bson:"_id"`
	}

	type listShardsResult struct {
		Shards []shardEntry `bson:"shards"`
	}

	res, err := RunWithRetryVal(ctx, func(ctx context.Context) (*listShardsResult, error) {
		out := &listShardsResult{}
		err := m.Database("admin").
			RunCommand(ctx, bson.D{{Key: "listShards", Value: 1}}).
			Decode(out)

		return out, err //nolint:wrapcheck // Wrapped below, after the retries.
	}, DefaultRetryInterval, DefaultMaxRetries)
	if err != nil {
		return nil, errors.Wrap(err, "listShards")
	}

	shards := make([]string, 0, len(res.Shards))
	for _, s := range res.Shards {
		shards = append(shards, s.ID)
	}

	slices.Sort(shards)

	return shards, nil
}

// SplitChunkAt splits the chunk of ns containing the point `middle` into two
// chunks at that point. The point must lie strictly inside an existing chunk.
// Metadata-only. Must be run against a mongos.
func SplitChunkAt(ctx context.Context, m *mongo.Client, ns string, middle bson.D) error {
	err := RunWithRetry(ctx, func(ctx context.Context) error {
		cmdErr := m.Database("admin").RunCommand(ctx, bson.D{
			{Key: "split", Value: ns},
			{Key: "middle", Value: middle},
		}).Err()

		// Already a boundary means the split is effectively done (retry after an
		// ambiguous failure, or a re-run after resume): treat as success.
		if cmdErr != nil && IsSplitPointAlreadyChunkBoundary(cmdErr) {
			return nil
		}

		return cmdErr //nolint:wrapcheck // Wrapped below, after the retries.
	}, DefaultRetryInterval, DefaultMaxRetries)
	if err != nil {
		return errors.Wrapf(err, "split %s", ns)
	}

	return nil
}

// MoveChunk moves the chunk of ns bounded by [minBound, maxBound) to the named
// target shard. For empty chunks this is a metadata-only operation. Must be run
// against a mongos.
func MoveChunk(
	ctx context.Context,
	m *mongo.Client,
	ns string,
	minBound, maxBound bson.D,
	toShard string,
) error {
	err := runWithRetry(ctx, func(ctx context.Context) error {
		return m.Database("admin").RunCommand(ctx, bson.D{
			{Key: "moveChunk", Value: ns},
			{Key: "bounds", Value: bson.A{minBound, maxBound}},
			{Key: "to", Value: toShard},
		}).Err()
	}, DefaultRetryInterval, DefaultMaxRetries, IsChunkMigrationTransient)
	if err != nil {
		return errors.Wrapf(err, "moveChunk %s to %s", ns, toShard)
	}

	return nil
}

// EstimateChunkSize returns the estimated size in bytes of the chunk
// [minBound, maxBound) of ns, using the dataSize command with estimate:true
// (avgObjSize * key count — cheap and index-only). Must be run against a mongos.
func EstimateChunkSize(
	ctx context.Context,
	m *mongo.Client,
	ns string,
	keyPattern, minBound, maxBound bson.D,
) (int64, error) {
	type dataSizeResult struct {
		Size int64 `bson:"size"`
	}

	res, err := RunWithRetryVal(ctx, func(ctx context.Context) (*dataSizeResult, error) {
		out := &dataSizeResult{}
		err := m.Database("admin").RunCommand(ctx, bson.D{
			{Key: "dataSize", Value: ns},
			{Key: "keyPattern", Value: keyPattern},
			{Key: "min", Value: minBound},
			{Key: "max", Value: maxBound},
			{Key: "estimate", Value: true},
		}).Decode(out)

		return out, err //nolint:wrapcheck // Wrapped below, after the retries.
	}, DefaultRetryInterval, DefaultMaxRetries)
	if err != nil {
		return 0, errors.Wrapf(err, "dataSize %s", ns)
	}

	return res.Size, nil
}
