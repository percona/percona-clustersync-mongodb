package mdb

import (
	"bytes"
	"context"
	"slices"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"

	"github.com/percona/percona-clustersync-mongodb/errors"
)

type CollectionSpecification = mongo.CollectionSpecification

type CollectionType string

const (
	TypeCollection = "collection"
	TypeTimeseries = "timeseries"
	TypeView       = "view"
)

// IndexSpecification contains all index options.
//
// NOTE: [mongo.IndexView.CreateMany] and [mongo.IndexView.CreateOne] use [mongo.IndexModel]
// which does not support `prepareUnique`.
// GeoHaystack indexes cannot be created in version 5.0 and above (`bucketSize` field).
type IndexSpecification struct {
	Name               string   `bson:"name"`                         // Index name
	Namespace          string   `bson:"ns"`                           // Namespace
	KeysDocument       bson.Raw `bson:"key"`                          // Keys document
	Version            int32    `bson:"v"`                            // Version
	Sparse             *bool    `bson:"sparse,omitempty"`             // Sparse index
	Hidden             *bool    `bson:"hidden,omitempty"`             // Hidden index
	Unique             *bool    `bson:"unique,omitempty"`             // Unique index
	PrepareUnique      *bool    `bson:"prepareUnique,omitempty"`      // Prepare unique index
	Clustered          *bool    `bson:"clustered,omitempty"`          // Clustered index
	ExpireAfterSeconds *int64   `bson:"expireAfterSeconds,omitempty"` // Expire after seconds

	Weights          any      `bson:"weights,omitempty"`           // Weights
	DefaultLanguage  *string  `bson:"default_language,omitempty"`  // Default language
	LanguageOverride *string  `bson:"language_override,omitempty"` // Language override
	TextVersion      *int32   `bson:"textIndexVersion,omitempty"`  // Text index version
	Collation        bson.Raw `bson:"collation,omitempty"`         // Collation

	WildcardProjection      any `bson:"wildcardProjection,omitempty"`      // Wildcard projection
	PartialFilterExpression any `bson:"partialFilterExpression,omitempty"` // Partial filter expression

	Bits      *int32   `bson:"bits,omitempty"`                 // Bits
	Min       *float64 `bson:"min,omitempty"`                  // Min
	Max       *float64 `bson:"max,omitempty"`                  // Max
	GeoIdxVer *int32   `bson:"2dsphereIndexVersion,omitempty"` // Geo index version
}

// IsClustered returns true if the index is clustered.
func (s *IndexSpecification) IsClustered() bool {
	return s.Clustered != nil && *s.Clustered
}

func ListDatabaseNames(ctx context.Context, m *mongo.Client) ([]string, error) {
	names, err := RunWithRetryVal(ctx, func(ctx context.Context) ([]string, error) {
		return m.ListDatabaseNames(ctx,
			bson.D{{"name", bson.D{{"$nin", bson.A{"admin", "config", "local"}}}}})
	}, DefaultRetryInterval, DefaultMaxRetries)

	return names, err
}

// ListAllDatabaseNames returns every database the cluster lists, the system
// databases included. It sends authorizedDatabases false, so a user without the
// listDatabases action gets an error instead of a list shortened to the
// databases it is authorized on.
func ListAllDatabaseNames(ctx context.Context, m *mongo.Client) ([]string, error) {
	return listAllDatabaseNames(ctx, m, bson.D{})
}

// DatabaseExists reports whether the cluster lists database name. Like
// [ListAllDatabaseNames], it fails rather than miss the database for lack of
// privilege.
func DatabaseExists(ctx context.Context, m *mongo.Client, name string) (bool, error) {
	names, err := listAllDatabaseNames(ctx, m, bson.D{{"name", name}})
	if err != nil {
		return false, err
	}

	return slices.Contains(names, name), nil
}

// ListCollectionNames returns a list of non-system collection names in the specified database.
func ListCollectionNames(ctx context.Context, m *mongo.Client, dbName string) ([]string, error) {
	names, err := RunWithRetryVal(ctx, func(ctx context.Context) ([]string, error) {
		return m.Database(dbName).ListCollectionNames(ctx,
			bson.D{{"name", bson.D{{"$not", bson.D{{"$regex", "^system\\."}}}}}})
	}, DefaultRetryInterval, DefaultMaxRetries)

	return names, err
}

var ErrNotFound = errors.New("not found")

// ListCollectionSpecs retrieves the specifications of collections.
func ListCollectionSpecs(
	ctx context.Context,
	m *mongo.Client,
	dbName string,
) ([]CollectionSpecification, error) {
	specs, err := RunWithRetryVal(ctx, func(ctx context.Context) ([]CollectionSpecification, error) {
		return m.Database(dbName).ListCollectionSpecifications(ctx,
			bson.D{{"name", bson.D{{"$not", bson.D{{"$regex", "^system\\."}}}}}})
	}, DefaultRetryInterval, DefaultMaxRetries)

	return specs, err
}

// GetCollectionSpec retrieves the specification of a collection.
func GetCollectionSpec(
	ctx context.Context,
	m *mongo.Client,
	dbName string,
	collName string,
) (*CollectionSpecification, error) {
	colls, err := RunWithRetryVal(ctx, func(ctx context.Context) ([]CollectionSpecification, error) {
		return m.Database(dbName).ListCollectionSpecifications(ctx, bson.D{{"name", collName}})
	}, DefaultRetryInterval, DefaultMaxRetries)
	if err != nil {
		if IsNamespaceNotFound(err) {
			err = ErrNotFound
		}

		return nil, err
	}

	if len(colls) == 0 {
		return nil, ErrNotFound
	}

	coll := colls[0] // copy to release the slice memory

	return &coll, nil
}

// NamespaceState is what a cluster lists under one collection name: nothing,
// a collection with its UUID, or a view, which has no UUID.
type NamespaceState struct {
	Exists bool         `bson:"exists"`
	UUID   *bson.Binary `bson:"uuid,omitempty"`
	View   bool         `bson:"view,omitempty"`
	// Definition is a view's definition as the cluster lists it.
	Definition *ViewDefinition `bson:"definition,omitempty"`
}

// ViewDefinition is a view's definition as listCollections returns it, which
// is the form the server normalized it to.
type ViewDefinition struct {
	ViewOn    string   `bson:"viewOn"`
	Pipeline  bson.Raw `bson:"pipeline,omitempty"`
	Collation bson.Raw `bson:"collation,omitempty"`
}

// Equal reports whether d and other define the same view.
func (d *ViewDefinition) Equal(other *ViewDefinition) bool {
	if d == nil || other == nil {
		return d == other
	}

	return d.ViewOn == other.ViewOn && string(d.Pipeline) == string(other.Pipeline) &&
		string(d.Collation) == string(other.Collation)
}

// SameAs reports whether s and other describe the same occupant: both absent,
// the same collection UUID, or both views.
func (s NamespaceState) SameAs(other NamespaceState) bool {
	if s.Exists != other.Exists || s.View != other.View {
		return false
	}

	if s.UUID == nil || other.UUID == nil {
		return s.UUID == nil && other.UUID == nil
	}

	return s.UUID.Subtype == other.UUID.Subtype && bytes.Equal(s.UUID.Data, other.UUID.Data)
}

// GetNamespaceStates returns what the cluster lists under the names colls of
// database db, in one listCollections. An absent name maps to the zero state.
// The listing is complete or fails: listCollections without
// authorizedCollections lists every collection or returns an error, never a
// list shortened to the collections the user is authorized on.
func GetNamespaceStates(
	ctx context.Context, m *mongo.Client, db string, colls ...string,
) (map[string]NamespaceState, error) {
	names := make(bson.A, 0, len(colls))
	for _, coll := range colls {
		names = append(names, coll)
	}

	specs, err := RunWithRetryVal(ctx, func(ctx context.Context) ([]CollectionSpecification, error) {
		return m.Database(db).ListCollectionSpecifications(ctx,
			bson.D{{"name", bson.D{{"$in", names}}}})
	}, DefaultRetryInterval, DefaultMaxRetries)
	if err != nil && !IsNamespaceNotFound(err) {
		return nil, errors.Wrapf(err, "list collections of %s", db)
	}

	states := make(map[string]NamespaceState, len(colls))
	for i := range specs {
		state := NamespaceState{Exists: true, UUID: specs[i].UUID, View: specs[i].Type == TypeView}
		if state.View {
			state.Definition = viewDefinition(&specs[i])
		}

		states[specs[i].Name] = state
	}

	return states, nil
}

func viewDefinition(spec *CollectionSpecification) *ViewDefinition {
	def := &ViewDefinition{}
	if spec.Options == nil {
		return def
	}

	def.ViewOn, _ = spec.Options.Lookup("viewOn").StringValueOK()

	pipeline := spec.Options.Lookup("pipeline")
	if pipeline.Type != 0 {
		def.Pipeline = bson.Raw(pipeline.Value)
	}

	collation := spec.Options.Lookup("collation")
	if collation.Type != 0 {
		def.Collation = bson.Raw(collation.Value)
	}

	return def
}

// GetCollectionNameByUUID retrieves the collection name by its UUID.
func GetCollectionNameByUUID(
	ctx context.Context,
	m *mongo.Client,
	dbName string,
	uuid bson.Binary,
) (string, error) {
	specs, err := RunWithRetryVal(ctx, func(ctx context.Context) ([]CollectionSpecification, error) {
		return m.Database(dbName).ListCollectionSpecifications(ctx, bson.D{{"info.uuid", uuid}})
	}, DefaultRetryInterval, DefaultMaxRetries)
	if err != nil {
		return "", errors.Wrap(err, "listCollections")
	}

	if len(specs) == 0 {
		return "", ErrNotFound
	}

	return specs[0].Name, nil
}

// ListIndexes retrieves the specifications of indexes for a collection. It
// returns [ErrNotFound] when there is no such collection, also when a view has
// its name.
func ListIndexes(
	ctx context.Context,
	m *mongo.Client,
	db string,
	coll string,
) ([]*IndexSpecification, error) {
	var indexes []*IndexSpecification

	err := RunWithRetry(ctx, func(ctx context.Context) error {
		cur, err := m.Database(db).Collection(coll).Indexes().List(ctx)
		if err != nil {
			return err //nolint:wrapcheck // Checked and wrapped below, after the retries.
		}

		return cur.All(ctx, &indexes)
	}, DefaultRetryInterval, DefaultMaxRetries)
	if err == nil && len(indexes) == 0 {
		err = checkHasNoIndexes(ctx, m, db, coll)
	}

	if errors.Is(err, ErrNotFound) || IsNamespaceNotFound(err) ||
		isMongoCommandError(err, "CommandNotSupportedOnView") {
		return nil, ErrNotFound
	}

	if err != nil {
		return nil, errors.Wrap(err, "list indexes")
	}

	return indexes, nil
}

// checkHasNoIndexes returns an error when the collection the driver listed no
// indexes for was missing. The driver lists none then too, but the command itself
// fails. Indexes now also mean that it was missing before: another collection can
// have taken the name. So a retry must not list them through the driver again.
func checkHasNoIndexes(ctx context.Context, m *mongo.Client, db, coll string) error {
	return runWithRetry(ctx, func(ctx context.Context) error {
		cur, err := m.Database(db).RunCommandCursor(ctx, bson.D{{"listIndexes", coll}})
		if err != nil {
			return err //nolint:wrapcheck // The caller checks and wraps it.
		}

		if cur.Next(ctx) {
			return errors.Join(ErrNotFound, cur.Close(ctx))
		}

		return cur.Err()
	}, DefaultRetryInterval, DefaultMaxRetries, isRepeatableCommandTransient)
}

// ListInProgressIndexBuilds returns names from matching in-flight createIndexes
// commands. It includes idle connections so it also sees builds waiting for
// commit quorum.
func ListInProgressIndexBuilds(
	ctx context.Context,
	m *mongo.Client,
	db string,
	coll string,
) ([]string, error) {
	var indexBuilds []struct {
		Name string `bson:"name"`
	}

	const (
		currentOpStage = "$currentOp"
		cursorAllStage = "cursor: all"
	)

	indexBuildsStage := currentOpStage
	err := RunWithRetry(ctx, func(ctx context.Context) error {
		indexBuildsStage = currentOpStage

		cur, err := currentOpDatabase(m).Aggregate(ctx, mongo.Pipeline{
			{{currentOpStage, bson.D{{"allUsers", true}, {"idleConnections", true}}}},
			{{"$match", bson.D{
				{"op", "command"},
				{"command.createIndexes", coll},
				{"command.$db", db},
			}}},
			{{"$unwind", "$command.indexes"}},
			{{"$replaceRoot", bson.D{{"newRoot", "$command.indexes"}}}},
			{{"$project", bson.D{{"name", 1}}}},
		})
		if err != nil {
			return err //nolint:wrapcheck // Wrapped below with the stage.
		}
		indexBuildsStage = cursorAllStage

		return cur.All(ctx, &indexBuilds)
	}, DefaultRetryInterval, DefaultMaxRetries)
	if err != nil {
		return nil, errors.Wrap(err, indexBuildsStage)
	}

	if len(indexBuilds) == 0 {
		return nil, nil
	}

	names := make([]string, len(indexBuilds))
	for i, index := range indexBuilds {
		names[i] = index.Name
	}

	return names, nil
}

// currentOpDatabase returns the admin database to run $currentOp on: it takes no
// other read concern than local, and [Connect] sets majority for the client.
func currentOpDatabase(m *mongo.Client) *mongo.Database {
	return m.Database("admin", options.Database().
		SetReadPreference(readpref.Primary()).
		SetReadConcern(readconcern.Local()))
}

// ListInconsistentIndexes returns specs of indexes that are inconsistent across
// shards. An index is considered inconsistent if it exists on fewer shards than
// the _id_ index. Specs are taken from one of the shards that still has the
// index, so callers receive the canonical [IndexSpecification] even when
// mongos `listIndexes` filters partial coverage.
// For non-sharded collections or replica sets, this returns an empty list.
//
// Limitation: only missing-shard inconsistency is detected. An index present on
// every shard but with differing keys or options is not reported here; callers
// relying on this as a correctness gate (e.g. finalize) will not catch that
// form of divergence.
//
// An inconsistent index is only returned when at least one shard's $indexStats
// row carries a non-nil spec; if every row for a name lacks a spec (e.g. older
// servers, permission-stripped output), that index is skipped rather than
// reported with an incomplete spec. Namespace is synthesized from db.coll when
// the driver did not populate it; downstream callers (AddInconsistentIndexes ->
// catalog -> unsuccessfulIndexes status) treat the returned specs as authoritative.
func ListInconsistentIndexes(
	ctx context.Context,
	m *mongo.Client,
	db string,
	coll string,
) ([]*IndexSpecification, error) {
	indexStats, err := listIndexStats(ctx, m, db, coll)
	if err != nil {
		return nil, err
	}

	// Count occurrences of each index name (each shard reports separately)
	// and remember the first non-nil spec seen for it.
	indexCounts := make(map[string]int)
	firstSpec := make(map[string]*IndexSpecification)
	for _, stat := range indexStats {
		indexCounts[stat.Name]++

		if _, seen := firstSpec[stat.Name]; !seen && stat.Spec != nil {
			firstSpec[stat.Name] = stat.Spec
		}
	}

	// Get the _id_ index count as baseline (represents shards where collection exists)
	idCount := indexCounts["_id_"]

	var inconsistent []*IndexSpecification

	for name, count := range indexCounts {
		if name == "_id_" {
			continue
		}

		if count < idCount {
			spec := firstSpec[name]
			if spec == nil {
				// No shard surfaced a spec for this name; we cannot build
				// a faithful IndexSpecification. Skip rather than panic.
				continue
			}

			if spec.Namespace == "" {
				spec.Namespace = db + "." + coll
			}

			inconsistent = append(inconsistent, spec)
		}
	}

	return inconsistent, nil
}

// indexStat is one $indexStats document: a shard reports each of its indexes.
type indexStat struct {
	Name string              `bson:"name"`
	Spec *IndexSpecification `bson:"spec"`
}

func listIndexStats(ctx context.Context, m *mongo.Client, db, coll string) ([]indexStat, error) {
	var indexStats []indexStat

	const (
		indexStatsOpenStage = "$indexStats"
		cursorAllStage      = "cursor: all"
	)

	indexStatsStage := indexStatsOpenStage
	err := RunWithRetry(ctx, func(ctx context.Context) error {
		indexStatsStage = indexStatsOpenStage

		cur, err := m.Database(db).Collection(coll).Aggregate(ctx, mongo.Pipeline{
			{{indexStatsOpenStage, bson.D{}}},
		})
		if err != nil {
			return err //nolint:wrapcheck // Wrapped below with the stage.
		}
		indexStatsStage = cursorAllStage

		return cur.All(ctx, &indexStats)
	}, DefaultRetryInterval, DefaultMaxRetries)
	if IsIndexNotFound(err) {
		return nil, nil
	}

	return indexStats, errors.Wrap(err, indexStatsStage)
}

type ChunkInfo struct {
	Shard string `bson:"shard"`
	// Min and Max are the chunk's shard-key range bounds. They are bson.D
	// (ordered) so compound shard-key field order is preserved.
	Min bson.D `bson:"min"`
	Max bson.D `bson:"max"`
}

type ShardingInfo struct {
	NS        string       `bson:"_id"`
	ShardKey  bson.D       `bson:"key"`
	UUID      *bson.Binary `bson:"uuid"`
	Unique    bool         `bson:"unique"`
	NoBalance bool         `bson:"noBalance"`
	// Unsplittable marks a collection MongoDB 8.0+ tracks in
	// config.collections without sharding it, such as one moveCollection
	// moved: it has a key ({_id: 1}) and one chunk.
	Unsplittable bool `bson:"unsplittable"`

	Chunks []ChunkInfo
}

// IsSharded reports a sharded collection: one with a shard key that MongoDB
// does not track as unsplittable.
func (s ShardingInfo) IsSharded() bool {
	return s.ShardKey != nil && !s.Unsplittable
}

// GetCollectionShardingInfo returns the sharding of the collection that has the
// name now. A collection config.collections does not list returns [ErrNotFound].
func GetCollectionShardingInfo(
	ctx context.Context,
	m *mongo.Client,
	dbName, collName string,
) (*ShardingInfo, error) {
	return findShardingInfo(ctx, m, bson.E{"_id", dbName + "." + collName})
}

// GetShardingInfoByUUID is [GetCollectionShardingInfo] for the collection with
// uuid, whatever its name is by now.
func GetShardingInfoByUUID(ctx context.Context, m *mongo.Client, uuid *bson.Binary) (*ShardingInfo, error) {
	return findShardingInfo(ctx, m, bson.E{"uuid", uuid})
}

func findShardingInfo(ctx context.Context, m *mongo.Client, key bson.E) (*ShardingInfo, error) {
	info, err := RunWithRetryVal(ctx, func(ctx context.Context) (*ShardingInfo, error) {
		info := &ShardingInfo{}
		err := m.Database("config").
			Collection("collections").
			FindOne(ctx, bson.D{key, {"dropped", bson.D{{"$ne", true}}}}).
			Decode(info)

		return info, err //nolint:wrapcheck // ErrNoDocuments is checked below, the rest wrapped.
	}, DefaultRetryInterval, DefaultMaxRetries)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, ErrNotFound
		}

		return nil, errors.Wrapf(err, "find collection %v in config.collections", key.Value)
	}

	if !info.IsSharded() {
		return info, nil
	}

	chunks, err := GetChunks(ctx, m, info.UUID)
	if err != nil {
		return nil, errors.Wrapf(err, "get chunks for %s", info.NS)
	}
	info.Chunks = chunks

	return info, nil
}

// GetChunks reads the chunk layout for a collection from config.chunks,
// ordered by the shard-key lower bound.
func GetChunks(ctx context.Context, m *mongo.Client, uuid *bson.Binary) ([]ChunkInfo, error) {
	if uuid == nil {
		return nil, errors.New("collection uuid is required to read chunks")
	}

	chunksColl := m.Database("config").Collection("chunks")

	var chunks []ChunkInfo

	const (
		chunksFindStage  = "find"
		chunksErrorStage = "iterate"
		chunksReadStage  = "read"
	)

	chunksStage := chunksFindStage
	err := RunWithRetry(ctx, func(ctx context.Context) error {
		chunksStage = chunksFindStage

		cur, err := chunksColl.Find(
			ctx,
			bson.D{{Key: "uuid", Value: uuid}},
			options.Find().SetSort(bson.D{{Key: "min", Value: 1}}),
		)
		if err != nil {
			return err //nolint:wrapcheck // Wrapped below with the stage.
		}
		defer cur.Close(ctx)

		chunksStage = chunksErrorStage
		cerr := cur.Err()
		if cerr != nil {
			return cerr //nolint:wrapcheck // Wrapped below with the stage.
		}

		chunksStage = chunksReadStage

		return cur.All(ctx, &chunks)
	}, DefaultRetryInterval, DefaultMaxRetries)
	if err != nil {
		switch chunksStage {
		case chunksFindStage:
			return nil, errors.Wrap(err, "find chunks")
		case chunksErrorStage:
			return nil, errors.Wrap(err, "iterate chunks")
		default:
			return nil, errors.Wrap(err, "read chunks")
		}
	}

	return chunks, nil
}

func listAllDatabaseNames(ctx context.Context, m *mongo.Client, filter bson.D) ([]string, error) {
	names, err := RunWithRetryVal(ctx, func(ctx context.Context) ([]string, error) {
		return m.ListDatabaseNames(ctx, filter,
			options.ListDatabases().SetAuthorizedDatabases(false))
	}, DefaultRetryInterval, DefaultMaxRetries)

	return names, err
}
