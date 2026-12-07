package catalog

import (
	"context"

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
}

// mongoTarget is the [targetPort] of a target cluster client.
type mongoTarget struct {
	client *mongo.Client
}

func (t mongoTarget) listDatabases(ctx context.Context, names []string) (map[string]bool, error) {
	in := make(bson.A, 0, len(names))
	for _, name := range names {
		in = append(in, name)
	}

	//nolint:forbidigo // Admission I/O: listing the target databases is how a database is admitted.
	listed, err := mdb.RunWithRetryVal(ctx, func(ctx context.Context) ([]string, error) {
		return t.client.ListDatabaseNames(ctx, bson.D{{"name", bson.D{{"$in", in}}}}, //nolint:wrapcheck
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

func (t mongoTarget) listCollections(
	ctx context.Context, db string, colls []string,
) (map[string]mdb.NamespaceState, error) {
	return mdb.GetNamespaceStates(ctx, t.client, db, colls...) //nolint:wrapcheck
}

// dropDatabase sends dropDatabase as a command, so the server's error is
// kept: [mongo.Database.Drop] reports NamespaceNotFound as success.
func (t mongoTarget) dropDatabase(ctx context.Context, db string) error {
	//nolint:forbidigo,wrapcheck // Admission drops must not admit the database they drop.
	return mdb.RunWithRetry(ctx, func(ctx context.Context) error {
		err := t.client.Database(db).RunCommand(ctx, bson.D{
			{"dropDatabase", 1},
			{writeConcernOption, bson.D{{"w", majorityWriteConcern}}},
		}).Err()

		return errors.Wrapf(err, "drop database %s", db)
	}, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)
}
