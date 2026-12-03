package catalog //nolint:testpackage // Exercises catalog decisions through the driver's wire mock.

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/drivertest"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/xoptions"

	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

func TestApplySourceDropDatabase(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		resolution                       CollisionResolution
		recorded, afterClone             bool
		selectedCommand, hiddenCommand   string
		selectedRecorded, hiddenRecorded bool
	}{
		{CollisionFail, false, false, "", "", false, false},
		{CollisionFail, false, true, "", "", false, false},
		{CollisionFail, true, false, "drop", "", true, true},
		{CollisionFail, true, true, "dropDatabase", "dropDatabase", false, false},
		{CollisionDropDatabases, false, false, "", "", false, false},
		{CollisionDropDatabases, false, true, "", "", false, false},
		{CollisionDropDatabases, true, false, "drop", "", true, true},
		{CollisionDropDatabases, true, true, "dropDatabase", "dropDatabase", false, false},
		{CollisionDropCollections, false, false, "drop", "", false, false},
		{CollisionDropCollections, false, true, "drop", "", false, false},
		{CollisionDropCollections, true, false, "drop", "", true, true},
		{CollisionDropCollections, true, true, "drop", "", false, true},
	} {
		for _, selected := range []bool{false, true} {
			for _, stale := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/recorded=%t/afterClone=%t/selected=%t/stale=%t",
					tt.resolution, tt.recorded, tt.afterClone, selected, stale), func(t *testing.T) {
					t.Parallel()

					command, recorded := tt.hiddenCommand, tt.hiddenRecorded
					if selected {
						command, recorded = tt.selectedCommand, tt.selectedRecorded
					}
					wireCommand := command
					if stale {
						command, recorded = "", tt.recorded
					}

					var commands []string
					var commandsMu sync.Mutex
					deployment := drivertest.NewMockDeployment()
					switch wireCommand {
					case "drop":
						deployment.AddResponses(bson.D{
							{"ok", 1},
							{"cursor", bson.D{
								{"id", int64(0)},
								{"ns", "shop.$cmd.listCollections"},
								{"firstBatch", bson.A{bson.D{{"name", "orders"}}}},
							}},
						}, bson.D{{"ok", 1}})
					case "dropDatabase":
						deployment.AddResponses(bson.D{{"ok", 1}})
					}
					opts := options.Client().SetMonitor(&event.CommandMonitor{
						Started: func(_ context.Context, e *event.CommandStartedEvent) {
							commandsMu.Lock()
							defer commandsMu.Unlock()

							commands = append(commands, e.CommandName)
						},
					})
					require.NoError(t, xoptions.SetInternalClientOptions(opts, "deployment", deployment))
					client, err := mongo.Connect(opts)
					require.NoError(t, err)
					defer func() { require.NoError(t, client.Disconnect(t.Context())) }()
					cat := NewCatalog(nil, client, mdb.ServerVersion{}, tt.resolution, sel.Resolver{})
					cat.addCollectionToCatalog(t.Context(), "shop", "orders", false)
					if tt.recorded {
						cat.recordDatabases("shop")
					}

					require.NoError(t, cat.ApplySourceDropDatabase(t.Context(), "shop", selected, tt.afterClone, stale))

					var want []string
					switch command {
					case "drop":
						want = []string{"listCollections", "drop"}
					case "dropDatabase":
						want = []string{"dropDatabase"}
					}
					assert.Equal(t, want, commands)
					assert.Equal(t, recorded, cat.IsDatabaseRecorded("shop"))
					assert.Equal(t, command == "", cat.CollectionExists("shop", "orders"))
				})
			}
		}
	}
}

func TestApplySourceDropDatabaseReleasesEmptyHiddenRecord(t *testing.T) {
	t.Parallel()

	cat := NewCatalog(nil, nil, mdb.ServerVersion{}, CollisionDropCollections, sel.Resolver{})
	require.NoError(t, cat.UseDatabase(t.Context(), "shop"))

	require.NoError(t, cat.ApplySourceDropDatabase(t.Context(), "shop", false, true, false))

	assert.False(t, cat.IsDatabaseRecorded("shop"))
}
