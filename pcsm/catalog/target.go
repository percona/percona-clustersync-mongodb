package catalog

import (
	"context"
	"strings"
	"sync"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/mdb"
)

// targetPort is what target admission reads from and sends to the target
// cluster itself. Its listings are complete or fail: a missing privilege is
// an error, never an absence. mongoTarget is the production adapter; tests use
// an in-memory one.
//
// Every name it takes is a target name. A namespace is a [targetNamespace],
// so a source [Namespace] does not compile there. A database is a resolved
// target name passed as a string: nothing checks that it is not a source
// database, and it need not be admitted, since admission itself lists and
// drops through the port.
type targetPort interface {
	// listDatabases reports which of names the target lists. A sharded
	// database that holds nothing is not listed.
	listDatabases(ctx context.Context, names []string) (map[string]bool, error)
	// listCollections reports what the target lists under the names colls of
	// database db; an absent name maps to the zero state.
	listCollections(ctx context.Context, db string, colls []string) (map[string]mdb.NamespaceState, error)
	// dropDatabase drops db, reporting the server's error: NamespaceNotFound
	// is not success.
	dropDatabase(ctx context.Context, db string) error
	// createCollection creates ns with the create command's options.
	createCollection(ctx context.Context, ns targetNamespace, opts bson.D) error
	// dropCollection drops ns. A non-nil uuid guards it: the server drops ns
	// only while ns holds the collection with that UUID.
	dropCollection(ctx context.Context, ns targetNamespace, uuid *bson.Binary) error
	// renameCollection renames from onto to. source, when set, guards the
	// old name; dropTarget is false, true or the UUID the destination must
	// hold to be replaced. The server takes UUID guards only within one
	// database.
	renameCollection(ctx context.Context, from, to targetNamespace, source *bson.Binary, dropTarget any) error
	// dropIndex drops index of ns, guarded by uuid when set.
	dropIndex(ctx context.Context, ns targetNamespace, index string, uuid *bson.Binary) error
	// renameFeasible reports, before anything is dropped for it, why a rename
	// across databases cannot succeed on the target: on a sharded target the
	// old collection must be unsharded and both databases share a primary.
	renameFeasible(ctx context.Context, from, to targetNamespace) error
}

// mongoTarget is the [targetPort] of a target cluster client.
type mongoTarget struct {
	client *mongo.Client
	// mongos is learned once: whether the target is a sharded cluster, whose
	// listing alone is not authoritative.
	mongos *mongosProbe
}

type mongosProbe struct {
	mu    sync.Mutex
	known bool
	is    bool
}

func newMongoTarget(client *mongo.Client) mongoTarget {
	return mongoTarget{client: client, mongos: &mongosProbe{}}
}

// isMongos reports whether the target is a sharded cluster. A failed probe is
// retried on the next listing.
func (t mongoTarget) isMongos(ctx context.Context) (bool, error) {
	t.mongos.mu.Lock()
	defer t.mongos.mu.Unlock()

	if t.mongos.known {
		return t.mongos.is, nil
	}

	hello, err := mdb.SayHello(ctx, t.client)
	if err != nil {
		return false, errors.Wrap(err, "hello")
	}

	t.mongos.known, t.mongos.is = true, hello.IsMongos()

	return t.mongos.is, nil
}

func (t mongoTarget) listDatabases(ctx context.Context, names []string) (map[string]bool, error) {
	in := make(bson.A, 0, len(names))
	for _, name := range names {
		in = append(in, name)
	}

	//nolint:forbidigo // Admission I/O: listing the target databases is how a database is admitted.
	listed, err := mdb.RunWithRetryVal(ctx, func(ctx context.Context) ([]string, error) {
		return t.client.ListDatabaseNames(ctx, bson.D{{"name", bson.D{{inOperator, in}}}},
			options.ListDatabases().SetAuthorizedDatabases(false))
	}, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)
	if err != nil {
		return nil, errors.Wrap(err, "list target databases")
	}

	found := make(map[string]bool, len(listed))
	for _, name := range listed {
		found[name] = true
	}

	return found, nil
}

// listCollections lists colls of db. Through mongos the listing is the
// database primary shard's, which does not hold a collection moved to another
// shard (moveCollection, 8.0) or one whose data is all elsewhere: the sharding
// catalog's entries are merged in, so a tracked collection is never read as
// absent.
func (t mongoTarget) listCollections(
	ctx context.Context, db string, colls []string,
) (map[string]mdb.NamespaceState, error) {
	states, err := mdb.GetNamespaceStates(ctx, t.client, db, colls...)
	if err != nil {
		return nil, err //nolint:wrapcheck // GetNamespaceStates names the database.
	}

	mongos, err := t.isMongos(ctx)
	if err != nil || !mongos {
		return states, err
	}

	ids := make(bson.A, 0, len(colls))
	for _, coll := range colls {
		ids = append(ids, db+"."+coll)
	}

	cur, err := t.client.Database("config").Collection("collections").Find(ctx, bson.D{
		{"_id", bson.D{{inOperator, ids}}},
		{"dropped", bson.D{{"$ne", true}}},
	})
	if err != nil {
		return nil, errors.Wrap(err, "read config.collections")
	}

	var tracked []struct {
		ID   string       `bson:"_id"`
		UUID *bson.Binary `bson:"uuid"`
	}

	err = cur.All(ctx, &tracked)
	if err != nil {
		return nil, errors.Wrap(err, "read config.collections")
	}

	for _, entry := range tracked {
		coll := strings.TrimPrefix(entry.ID, db+".")
		state := states[coll]
		if !state.Exists {
			states[coll] = mdb.NamespaceState{Exists: true, UUID: entry.UUID}
		}
	}

	return states, nil
}

// dropDatabase sends dropDatabase as a command, so the server's error is
// kept: [mongo.Database.Drop] reports NamespaceNotFound as success.
func (t mongoTarget) dropDatabase(ctx context.Context, db string) error {
	//nolint:forbidigo,wrapcheck // Admission drops must not admit the database they drop; the caller wraps.
	return mdb.RunWithRetry(ctx, func(ctx context.Context) error {
		err := t.client.Database(db).RunCommand(ctx, bson.D{
			{"dropDatabase", 1},
			{writeConcernOption, bson.D{{"w", majorityWriteConcern}}},
		}).Err()

		return errors.Wrapf(err, "drop database %s", db)
	}, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)
}

func (t mongoTarget) createCollection(ctx context.Context, ns targetNamespace, opts bson.D) error {
	cmd := append(bson.D{{createCommand, ns.coll}}, opts...)
	cmd = append(cmd, bson.E{writeConcernOption, bson.D{{"w", majorityWriteConcern}}})

	//nolint:forbidigo,wrapcheck // Admitted by the caller; the closure wraps the error.
	return mdb.RunWithRetry(ctx, func(ctx context.Context) error {
		err := t.client.Database(ns.db).RunCommand(ctx, cmd).Err()

		return errors.Wrapf(err, "create %s", ns)
	}, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)
}

func (t mongoTarget) dropCollection(ctx context.Context, ns targetNamespace, uuid *bson.Binary) error {
	cmd := bson.D{{"drop", ns.coll}, {writeConcernOption, bson.D{{"w", majorityWriteConcern}}}}
	if uuid != nil {
		cmd = append(cmd, bson.E{collectionUUIDOption, *uuid})
	}

	//nolint:forbidigo,wrapcheck // Admitted by the caller; the closure wraps the error.
	return mdb.RunWithRetry(ctx, func(ctx context.Context) error {
		err := t.client.Database(ns.db).RunCommand(ctx, cmd).Err()
		if uuid == nil && mdb.IsNamespaceNotFound(err) {
			return nil
		}

		return errors.Wrapf(err, "drop %s", ns)
	}, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)
}

func (t mongoTarget) renameCollection(
	ctx context.Context, from, to targetNamespace, source *bson.Binary, dropTarget any,
) error {
	cmd := bson.D{
		{"renameCollection", from.String()},
		{"to", to.String()},
		{"dropTarget", dropTarget},
		{writeConcernOption, bson.D{{"w", majorityWriteConcern}}},
	}
	if source != nil {
		cmd = append(cmd, bson.E{collectionUUIDOption, *source})
	}

	//nolint:forbidigo,wrapcheck // Admitted by the caller; the closure wraps the error.
	return mdb.RunWithRetry(ctx, func(ctx context.Context) error {
		err := t.client.Database("admin").RunCommand(ctx, cmd).Err()

		return errors.Wrapf(err, "rename %s to %s", from, to)
	}, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)
}

func (t mongoTarget) dropIndex(ctx context.Context, ns targetNamespace, index string, uuid *bson.Binary) error {
	cmd := bson.D{
		{"dropIndexes", ns.coll},
		{"index", index},
		{writeConcernOption, bson.D{{"w", majorityWriteConcern}}},
	}
	if uuid != nil {
		cmd = append(cmd, bson.E{collectionUUIDOption, *uuid})
	}

	//nolint:forbidigo,wrapcheck // Admitted by the caller; the closure wraps the error.
	return mdb.RunWithRetry(ctx, func(ctx context.Context) error {
		err := t.client.Database(ns.db).RunCommand(ctx, cmd).Err()

		return errors.Wrapf(err, "drop index %s.%s", ns, index)
	}, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)
}

// ErrRenameInfeasible is wrapped by renameFeasible's verdict.
var ErrRenameInfeasible = errors.New("rename across databases cannot succeed on the target")

func (t mongoTarget) renameFeasible(ctx context.Context, from, to targetNamespace) error {
	hello, err := mdb.SayHello(ctx, t.client)
	if err != nil {
		return errors.Wrap(err, "hello")
	}

	if !hello.IsMongos() {
		return nil
	}

	var coll struct {
		Unsplittable bool `bson:"unsplittable"`
		Dropped      bool `bson:"dropped"`
	}

	err = t.client.Database("config").Collection("collections").FindOne(ctx, bson.D{{"_id", from.String()}}).Decode(&coll)
	switch {
	case err == nil && !coll.Unsplittable && !coll.Dropped:
		return errors.Wrapf(ErrRenameInfeasible, "%s is sharded on the target", from)
	case err != nil && !errors.Is(err, mongo.ErrNoDocuments):
		return errors.Wrap(err, "read config.collections")
	}

	primaries, err := t.primaryShards(ctx, from.db, to.db)
	if err != nil {
		return err
	}

	if primaries[from.db] != primaries[to.db] {
		return errors.Wrapf(ErrRenameInfeasible, "%s and %s have different primary shards on the target",
			from.db, to.db)
	}

	return nil
}

// primaryShards returns the primary shard of each database by name.
func (t mongoTarget) primaryShards(ctx context.Context, names ...string) (map[string]string, error) {
	cur, err := t.client.Database("config").Collection("databases").Find(ctx,
		bson.D{{"_id", bson.D{{inOperator, names}}}})
	if err != nil {
		return nil, errors.Wrap(err, "read config.databases")
	}

	var dbs []struct {
		ID      string `bson:"_id"`
		Primary string `bson:"primary"`
	}

	err = cur.All(ctx, &dbs)
	if err != nil {
		return nil, errors.Wrap(err, "read config.databases")
	}

	primaries := map[string]string{}
	for _, db := range dbs {
		primaries[db.ID] = db.Primary
	}

	return primaries, nil
}
