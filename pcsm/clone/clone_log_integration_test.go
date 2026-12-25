//go:build integration

package clone_test

import (
	"bytes"
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/pcsm/clone"
	"github.com/percona/percona-clustersync-mongodb/sel"
	"github.com/percona/percona-clustersync-mongodb/util"
)

// lockedBuffer is a log output the clone's goroutines write concurrently.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.Write(p) //nolint:wrapcheck // bytes.Buffer never fails
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.String()
}

// TestClone_MappedRenameRetryNamesTheNewNameOnce renames a mapped collection
// after the clone created its copy and before the copy began. The task
// follows the rename and copies again: no line names ns or targetNs twice,
// and every line of the retry names the new name in both. The lines are read
// raw: a decoded map hides a repeated key.
//
//nolint:paralleltest // swaps the process logger and renames with a command monitor
func TestClone_MappedRenameRetryNamesTheNewNameOnce(t *testing.T) {
	var output lockedBuffer

	base := zerolog.New(&output)
	previous, previousLevel := zerolog.DefaultContextLogger, zerolog.GlobalLevel()
	zerolog.DefaultContextLogger = &base
	zerolog.SetGlobalLevel(zerolog.DebugLevel)
	t.Cleanup(func() {
		zerolog.DefaultContextLogger = previous
		zerolog.SetGlobalLevel(previousLevel)
	})

	require.NoError(t, util.CtxWithTimeout(t.Context(), 2*time.Minute, func(ctx context.Context) error {
		dbName := "pcsm403_" + bson.NewObjectID().Hex()
		dstName := "pcsm403_dst_" + bson.NewObjectID().Hex()

		renamer := connect(ctx, t, sourceURI)
		defer func() { _ = renamer.Disconnect(ctx) }()
		defer func() { _ = renamer.Database(dbName).Drop(ctx) }()

		hook := &sourceRenameHook{
			db: dbName, from: "src", to: "renamed",
			renamer: renamer,
			renamed: make(chan error, 1),
		}
		source := connectWithMonitor(ctx, t, sourceURI, hook.monitor())
		defer func() { _ = source.Disconnect(ctx) }()

		target := connect(ctx, t, targetURI)
		defer func() { _ = target.Disconnect(ctx) }()
		defer func() { _ = target.Database(dstName).Drop(ctx) }()

		seedPadded(ctx, t, renamer.Database(dbName).Collection("src"), 200, 1024)

		resolver, err := sel.NewResolver([]string{dbName + ".*"}, nil, map[string]string{dbName: dstName})
		require.NoError(t, err)
		sourceVer, err := mdb.Version(ctx, source)
		require.NoError(t, err)
		c := clone.NewClone(source, target,
			catalog.NewCatalog(source, target, sourceVer, catalog.CollisionDropCollections, resolver),
			resolver, &clone.Options{Parallelism: 1}, false)

		require.NoError(t, c.Start(ctx))
		awaitClone(ctx, t, c.Done(), "clone did not finish")
		require.NoError(t, <-hook.renamed, "rename on the source")
		require.NoError(t, c.Status().Err)
		require.Equal(t, int64(200), countDocs(ctx, t, target.Database(dstName).Collection("renamed")))

		oldNS, newNS := `"ns":"`+dbName+`.src"`, `"ns":"`+dbName+`.renamed"`
		newTargetNS := `"targetNs":"` + dstName + `.renamed"`
		retried := 0

		for line := range strings.Lines(output.String()) {
			if !strings.Contains(line, dbName) || !strings.Contains(line, `"ns"`) {
				continue
			}

			assert.Equal(t, 1, strings.Count(line, `"ns"`), line)
			assert.LessOrEqual(t, strings.Count(line, `"targetNs"`), 1, line)

			if strings.Contains(line, newNS) {
				retried++

				assert.NotContains(t, line, oldNS)
				assert.Equal(t, 1, strings.Count(line, newTargetNS), line)
			}
		}

		assert.Positive(t, retried, "no line of the retry names %s", newNS)

		return nil
	}))
}
