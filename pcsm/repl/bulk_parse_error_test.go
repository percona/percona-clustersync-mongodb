package repl //nolint:testpackage // Seeds the writer's unexported operations.

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/percona/percona-clustersync-mongodb/sel"
)

// The error of a namespace the collection writer can't parse names that
// namespace, not the empty one parsing returned.
func TestCollectionBulkWriteDoNamesUnparsedNamespace(t *testing.T) {
	t.Parallel()

	cbw := newCollectionBulkWriter(1, false, nil, sel.Resolver{})
	cbw.writes["nodot"] = []mongo.WriteModel{mongo.NewInsertOneModel()}

	_, err := cbw.Do(t.Context(), nil)

	require.EqualError(t, err, `parse namespace "nodot": invalid namespace "nodot"`)
}
