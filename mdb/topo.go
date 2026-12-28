package mdb

import (
	"context"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/percona/percona-clustersync-mongodb/config"
	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/log"
	"github.com/percona/percona-clustersync-mongodb/util"
)

const (
	// lockRetryInterval is the first delay before an oplog note that didn't get
	// its lock is written again.
	lockRetryInterval = 100 * time.Millisecond
	// maxLockRetryInterval is the longest such delay.
	maxLockRetryInterval = time.Second
)

// errMissingClusterTime is returned when the cluster time is missing.
var errMissingClusterTime = errors.New("missig clusterTime")

// ClusterTime retrieves the cluster time from the MongoDB client.
func ClusterTime(ctx context.Context, m *mongo.Client) (bson.Timestamp, error) {
	raw, err := m.Database("admin").RunCommand(ctx, bson.D{{"ping", 1}}).Raw()
	if err != nil {
		return bson.Timestamp{}, err //nolint:wrapcheck // The callers add which cluster time they read.
	}

	t, i, ok := raw.Lookup("$clusterTime", "clusterTime").TimestampOK()
	if !ok {
		return bson.Timestamp{}, errMissingClusterTime
	}

	return bson.Timestamp{T: t, I: i}, nil
}

// AdvanceClusterTime advances the cluster time of a MongoDB deployment by appending an oplog note.
func AdvanceClusterTime(ctx context.Context, m *mongo.Client) (bson.Timestamp, error) {
	raw, err := m.Database("admin").RunCommand(ctx, bson.D{
		{"appendOplogNote", 1},
		{"data", bson.D{{"msg", "pcsm:tick"}}},
	}).Raw()
	if err != nil {
		return bson.Timestamp{}, err //nolint:wrapcheck // The callers add which cluster time they advance.
	}

	t, i, ok := raw.Lookup("$clusterTime", "clusterTime").TimestampOK()
	if !ok {
		return bson.Timestamp{}, errMissingClusterTime
	}

	return bson.Timestamp{T: t, I: i}, nil
}

// WaitForOpenWrites waits for every write that took its cluster time before the
// call to commit, on every shard. A write takes its cluster time first and
// commits later, so the cluster time alone can be past one no reader sees yet.
// A majority acknowledges an oplog note only once every write before it is
// committed. The write concern is explicit: a cluster can default to w: 1,
// which waits for nothing.
//
// The majority also settles what was read before the call: the source can't roll
// it back anymore, or has done so and the next read shows it.
//
// MongoDB 6.0 updates its in-memory catalog only after the commit, so a listing
// right after the wait can still miss a DDL if the server stalls in between. 7.0
// and 8.0 list every committed one.
//
// The note is sent through [RunRepeatable].
func WaitForOpenWrites(ctx context.Context, m *mongo.Client) error {
	return RunRepeatable(ctx, func(ctx context.Context) error {
		return m.Database("admin").RunCommand(ctx, bson.D{
			{"appendOplogNote", 1},
			{"data", bson.D{{"msg", "pcsm:wait"}}},
			{"writeConcern", bson.D{{"w", "majority"}}},
		}).Err()
	})
}

// RunRepeatable runs fn, which sends a command that is safe to repeat, until the
// server takes it. [ClusterTime] and [AdvanceClusterTime] make one attempt: a
// caller that can't go on without their time runs them with it.
//
// The server gives an oplog note 1ms to take its lock, then fails it with
// LockFailed. An fsyncLock causes that, and on 6.0 a source that runs out of
// write tickets, which is common under load. Reads still work then, so it is
// retried until it clears or ctx ends.
//
// mongos writes the note to every shard and answers FailedToSatisfyReadPreference
// when one has no primary for 20s. That is retried as well, a few times: the
// caller's collection can be on another shard. So is what the driver retries for
// its own reads, but not for a command it runs as is.
func RunRepeatable(ctx context.Context, fn func(context.Context) error) error {
	return runWithRetry(ctx, func(ctx context.Context) error {
		return RetryWithBackoff(ctx, func() error {
			return fn(ctx)
		}, func(err error) bool {
			return !isMongoCommandError(err, "LockFailed")
		}, lockRetryInterval, maxLockRetryInterval, 0)
	}, DefaultRetryInterval, DefaultMaxRetries, isRepeatableCommandTransient)
}

// Hello represents the result of the db.hello() command. Returns by [SayHello].
type Hello struct {
	// IsWritablePrimary indicates if the node is writable primary.
	IsWritablePrimary bool `bson:"isWritablePrimary"`
	// MaxBsonObjectSize is the maximum BSON object size supported by the server.
	MaxBsonObjectSize int32 `bson:"maxBsonObjectSize"`
	// MaxMessageSizeBytes is the maximum message size supported by the server.
	MaxMessageSizeBytes int32 `bson:"maxMessageSizeBytes"`
	// MaxWriteBatchSize is the maximum write batch size supported by the server.
	MaxWriteBatchSize int32 `bson:"maxWriteBatchSize"`
	// LocalTime is the server's local time.
	LocalTime time.Time `bson:"localTime"`
	// LogicalSessionTimeoutMinutes is the logical session timeout in minutes.
	LogicalSessionTimeoutMinutes int32 `bson:"logicalSessionTimeoutMinutes"`
	// ConnectionID is the connection ID of the server.
	ConnectionID int32 `bson:"connectionId"`
	// MinWireVersion is the minimum wire protocol version supported by the server.
	MinWireVersion int32 `bson:"minWireVersion"`
	// MaxWireVersion is the maximum wire protocol version supported by the server.
	MaxWireVersion int32 `bson:"maxWireVersion"`
	// ReadOnly indicates if the server is in read-only mode.
	ReadOnly bool `bson:"readOnly"`
	// SetName is the name of the replica set.
	SetName string `bson:"setName"`
	// SetVersion is the version of the replica set.
	SetVersion int32 `bson:"setVersion"`
	// ElectionID is the election ID of the primary.
	ElectionID bson.ObjectID `bson:"electionId"`
	// Primary is the address of the primary node.
	Primary string `bson:"primary"`
	// Secondary indicates if the node is a secondary.
	Secondary bool `bson:"secondary"`
	// ArbiterOnly indicates if the node is an arbiter.
	ArbiterOnly bool `bson:"arbiterOnly"`
	// Hidden indicates if the node is hidden.
	Hidden bool `bson:"hidden"`
	// Passive indicates if the node is passive.
	Passive bool `bson:"passive"`
	// Tags are the tags associated with the node.
	Tags bson.M `bson:"tags"`
	// Me is the address of the node.
	Me string `bson:"me"`
	// Msg is set to "isdbgrid" when connected to a mongos.
	Msg string `bson:"msg"`
}

// IsMongos returns true if the hello response is from a mongos.
func (h Hello) IsMongos() bool {
	return h.Msg == "isdbgrid"
}

// DBStats represents the result of the [GetDBStats].
type DBStats struct {
	// DB is the name of the database.
	DB string `bson:"db"`
	// Collections is the number of collections in the database.
	Collections int64 `bson:"collections"`
	// Views is the number of views in the database.
	Views int64 `bson:"views"`
	// Objects is the number of objects in the database.
	Objects int64 `bson:"objects"`
	// AvgObjSize is the average size of objects in the database.
	AvgObjSize float64 `bson:"avgObjSize"`
	// DataSize is the total size of data in the database.
	DataSize int64 `bson:"dataSize"`
	// StorageSize is the total size of storage used by the database.
	StorageSize int64 `bson:"storageSize"`
	// Indexes is the number of indexes in the database.
	Indexes int64 `bson:"indexes"`
	// IndexSize is the total size of indexes in the database.
	IndexSize int64 `bson:"indexSize"`
	// TotalSize is the total size of the database.
	TotalSize int64 `bson:"totalSize"`
}

// CollStats represents the result of the [GetCollStats].
type CollStats struct {
	// Count is the number of documents in the collection.
	Count int64 `bson:"count,truncate"`
	// Size is the total size of the collection.
	Size int64 `bson:"size,truncate"`
	// AvgObjSize is the average size of documents in the collection.
	AvgObjSize int64 `bson:"avgObjSize,truncate"`
}

// SayHello runs the db.hello() command and returns the [Hello].
func SayHello(ctx context.Context, m *mongo.Client) (*Hello, error) {
	return RunWithRetryVal(ctx, func(ctx context.Context) (*Hello, error) {
		result := &Hello{}

		err := m.Database("admin").RunCommand(ctx, bson.D{{"hello", 1}}).Decode(result)
		if err != nil {
			return nil, err //nolint:wrapcheck // The callers wrap it as a hello error.
		}

		return result, nil
	}, DefaultRetryInterval, DefaultMaxRetries)
}

// GetDBStats runs the dbStats command.
func GetDBStats(ctx context.Context, m *mongo.Client, dbName string) (*DBStats, error) {
	return RunWithRetryVal(ctx, func(ctx context.Context) (*DBStats, error) {
		result := &DBStats{}

		err := m.Database(dbName).RunCommand(ctx, bson.D{{"dbStats", 1}}).Decode(result)
		if err != nil {
			return nil, err //nolint:wrapcheck // Left to the caller, as in SayHello.
		}

		return result, nil
	}, DefaultRetryInterval, DefaultMaxRetries)
}

// GuardUUID makes an aggregate fail with CollectionUUIDMismatch (see
// [IsCollectionUUIDMismatch]) unless its collection is the one with uuid. Without
// it, a read under a name the collection lost returns nothing, or the documents
// of the one that took the name. A nil uuid guards nothing.
//
// The driver's Find has no such option. This one is marked internal, so an
// upgrade of the driver can take it away: TestGuardUUID fails then.
func GuardUUID(uuid *bson.Binary) *options.AggregateOptionsBuilder {
	opts := options.Aggregate()
	if uuid != nil {
		opts.SetCustom(bson.M{"collectionUUID": uuid}) //nolint:staticcheck // See above.
	}

	return opts
}

// GetCollStats retrieves statistics for a specific collection. With a uuid it
// returns [ErrNotFound] when coll holds another collection than the one with it.
func GetCollStats(ctx context.Context, m *mongo.Client, db, coll string, uuid *bson.Binary) (*CollStats, error) {
	stats, err := collStatsFromStorageStats(ctx, m, db, coll, uuid)
	if err != nil {
		return nil, err
	}

	// If avgObjSize is 0, $collStats may have stale metadata (common with newly sharded collections).
	// Fall back to document-based aggregation for accurate statistics.
	if stats.AvgObjSize == 0 {
		log.Ctx(ctx).Debugf("Collection %s.%s has avgObjSize=0 from $collStats (possibly stale metadata). "+
			"Falling back to document-based bsonSize aggregation for accurate stats", db, coll)

		stats, err = collStatsFromDocsAggregation(ctx, m, db, coll, uuid)
		if err != nil {
			return nil, err
		}

		log.Ctx(ctx).Debugf("Collection %s.%s stats from fallback: count=%d, size=%d, avgObjSize=%d",
			db, coll, stats.Count, stats.Size, stats.AvgObjSize)
	}

	return stats, nil
}

// collStatsFromStorageStats retrieves statistics for a specific collection using $collStats.
func collStatsFromStorageStats(
	ctx context.Context, m *mongo.Client, db, coll string, uuid *bson.Binary,
) (*CollStats, error) {
	p := mongo.Pipeline{
		{{"$collStats", bson.D{{"storageStats", bson.D{}}}}},
		{{"$project", bson.D{
			{"size", "$storageStats.size"},
			{"count", "$storageStats.count"},
			{"avgObjSize", "$storageStats.avgObjSize"},
		}}},
	}

	var stats *CollStats

	err := RunWithRetry(ctx, func(ctx context.Context) error {
		stats = &CollStats{}

		cur, err := m.Database(db).Collection(coll).Aggregate(ctx, p, GuardUUID(uuid))
		if err != nil {
			return err //nolint:wrapcheck // NamespaceNotFound is checked below, the rest wrapped.
		}

		defer func() {
			//nolint:contextcheck // fresh context for cleanup
			cerr := util.CtxWithTimeout(context.Background(), config.CloseCursorTimeout, cur.Close)
			if cerr != nil {
				log.Ctx(ctx).Errorf(cerr, "$collStas: %s: close cursor", db)
			}
		}()

		if !cur.Next(ctx) {
			cerr := cur.Err()
			if cerr != nil {
				return cerr //nolint:wrapcheck // NamespaceNotFound is checked below, the rest wrapped.
			}

			return ErrNotFound
		}

		return cur.Decode(stats)
	}, DefaultRetryInterval, DefaultMaxRetries)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, ErrNotFound
		}

		if IsNamespaceNotFound(err) || IsCollectionUUIDMismatch(err) {
			return nil, errors.Wrap(ErrNotFound, "$collStats")
		}

		return nil, errors.Wrap(err, "$collStats")
	}

	return stats, nil
}

// collStatsFromDocsAggregation retrieves statistics for a specific collection by aggregating document sizes.
func collStatsFromDocsAggregation(
	ctx context.Context, m *mongo.Client, db, coll string, uuid *bson.Binary,
) (*CollStats, error) {
	p := mongo.Pipeline{
		bson.D{{"$group", bson.D{
			{"_id", nil},
			{"size", bson.D{{"$sum", bson.D{{"$bsonSize", "$$ROOT"}}}}},
			{"count", bson.D{{"$sum", 1}}},
		}}},
		bson.D{{"$project", bson.D{
			{"_id", 0},
			{"size", 1},
			{"count", 1},
			{"avgObjSize", bson.D{{"$divide", bson.A{"$size", "$count"}}}},
		}}},
	}

	var stats *CollStats
	empty := false

	err := RunWithRetry(ctx, func(ctx context.Context) error {
		stats = &CollStats{}
		empty = false

		cur, err := m.Database(db).Collection(coll).Aggregate(ctx, p, GuardUUID(uuid))
		if err != nil {
			return err //nolint:wrapcheck // NamespaceNotFound is checked below, the rest wrapped.
		}

		defer func() {
			//nolint:contextcheck // fresh context for cleanup
			cerr := util.CtxWithTimeout(context.Background(), config.CloseCursorTimeout, cur.Close)
			if cerr != nil {
				log.Ctx(ctx).Errorf(cerr, "aggregate coll stats: %s: close cursor", db)
			}
		}()

		if !cur.Next(ctx) {
			cerr := cur.Err()
			if cerr != nil {
				return cerr //nolint:wrapcheck // NamespaceNotFound is checked below, the rest wrapped.
			}

			empty = true

			return nil
		}

		return cur.Decode(stats)
	}, DefaultRetryInterval, DefaultMaxRetries)
	if err != nil {
		if IsNamespaceNotFound(err) || IsCollectionUUIDMismatch(err) {
			err = ErrNotFound
		}

		return nil, errors.Wrap(err, "aggregate coll stats")
	}

	if empty {
		return &CollStats{Count: 0, Size: 0, AvgObjSize: 0}, nil
	}

	return stats, nil
}
