//go:build integration

package repl //nolint:testpackage // Drives the real clone, dispatcher and catalog together.

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/pcsm/clone"
	"github.com/percona/percona-clustersync-mongodb/sel"
	"github.com/percona/percona-clustersync-mongodb/util"
)

// sourceDropHooks drive a source drop of db.a into the middle of its copy:
// the first insert batch into the target is held while the source drops a,
// and the reader's next getMore waits for that drop, so the reader meets the
// drop while the insert is still in flight.
type sourceDropHooks struct {
	t      *testing.T
	ctx    context.Context //nolint:containedctx // Hooks run inside driver callbacks.
	source *mongo.Client
	db     string

	insertHeld    atomic.Bool
	getMores      atomic.Int32
	sourceDropped chan struct{}
	readerMetDrop chan struct{}
	metDropOnce   sync.Once
	targetDropped chan struct{}
	targetOnce    sync.Once
	dropWhileHeld atomic.Bool
	done          chan error

	mu         sync.Mutex
	dropReq    int64
	getMoreReq map[int64]bool
}

func newSourceDropHooks(ctx context.Context, t *testing.T, source *mongo.Client, db string) *sourceDropHooks {
	t.Helper()

	return &sourceDropHooks{
		t: t, ctx: ctx, source: source, db: db,
		sourceDropped: make(chan struct{}),
		readerMetDrop: make(chan struct{}),
		targetDropped: make(chan struct{}),
		done:          make(chan error, 1),
		getMoreReq:    map[int64]bool{},
	}
}

// sourceMonitor holds the reader's second getMore on a until the source drop.
// The first insert batch is 10,000 documents (config.MaxInsertBatchSize) and a
// 16 MB cursor batch holds about 8,300 of the seeded documents, so the reader
// hands that batch over before its second getMore.
func (h *sourceDropHooks) sourceMonitor() *event.CommandMonitor {
	return &event.CommandMonitor{
		Started: h.sourceStarted,
		Failed:  h.sourceFailed,
	}
}

func (h *sourceDropHooks) sourceStarted(_ context.Context, e *event.CommandStartedEvent) {
	if e.CommandName != "getMore" || e.DatabaseName != h.db {
		return
	}
	coll, _ := e.Command.Lookup("collection").StringValueOK()
	if coll != "a" {
		return
	}

	h.mu.Lock()
	h.getMoreReq[e.RequestID] = true
	h.mu.Unlock()

	if h.getMores.Add(1) != 2 {
		return
	}

	select {
	case <-h.sourceDropped:
	case <-h.ctx.Done():
	}
}

func (h *sourceDropHooks) sourceFailed(_ context.Context, e *event.CommandFailedEvent) {
	h.mu.Lock()
	isGetMore := h.getMoreReq[e.RequestID]
	h.mu.Unlock()

	// The monitor reports the driver's internal error type, which
	// mdb.IsCollectionDropped does not unwrap; these are its messages.
	// Another reply fails the clone itself, which the test reports.
	msg := ""
	if e.Failure != nil {
		msg = e.Failure.Error()
	}
	if isGetMore && strings.Contains(msg, "QueryPlanKilled") &&
		(strings.Contains(msg, "collection dropped") || strings.Contains(msg, "index '_id_' dropped")) {
		h.metDropOnce.Do(func() { close(h.readerMetDrop) })
	}
}

// targetMonitor holds the first insert into a: the source drops a, then the
// insert waits until the reader has met the drop and either the clone dropped
// the target copy or 5s passed without it doing so. Nothing marks a drop that
// rightly never comes, so the wait is bounded; a premature drop followed the
// reader's error by milliseconds.
func (h *sourceDropHooks) targetMonitor() *event.CommandMonitor {
	return &event.CommandMonitor{
		Started:   h.targetStarted,
		Succeeded: h.targetSucceeded,
	}
}

func (h *sourceDropHooks) targetStarted(ctx context.Context, e *event.CommandStartedEvent) {
	if e.DatabaseName != h.db {
		return
	}

	switch e.CommandName {
	case "insert":
		coll, _ := e.Command.Lookup("insert").StringValueOK()
		if coll != "a" || !h.insertHeld.CompareAndSwap(false, true) {
			return
		}

		h.holdInsert(ctx)

	case "drop":
		coll, _ := e.Command.Lookup("drop").StringValueOK()
		if coll == "a" && h.insertHeld.Load() {
			h.mu.Lock()
			h.dropReq = e.RequestID
			h.mu.Unlock()
		}
	}
}

func (h *sourceDropHooks) holdInsert(ctx context.Context) {
	err := h.source.Database(h.db).Collection("a").Drop(ctx)
	close(h.sourceDropped)

	select {
	case <-h.readerMetDrop:
	case <-time.After(30 * time.Second):
	}

	select {
	case <-h.targetDropped:
		h.dropWhileHeld.Store(true)
	case <-time.After(5 * time.Second):
	}

	h.done <- err
}

func (h *sourceDropHooks) targetSucceeded(_ context.Context, e *event.CommandSucceededEvent) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.dropReq != 0 && e.RequestID == h.dropReq {
		h.dropReq = 0
		h.targetOnce.Do(func() { close(h.targetDropped) })
	}
}

// TestCloneThenRepl_SourceDropDuringCopy drops a collection on the source
// while its copy has an insert batch in flight. The clone removes its copy and
// catalog entry; an insert landing after that removal recreated the collection
// with the documents it carried, and catch-up, which no longer knows the
// dropped collection's source UUID, skipped the source drop: the target kept a
// collection the source no longer has.
//
//nolint:paralleltest // One source/target container pair shared by serial subtests.
func TestCloneThenRepl_SourceDropDuringCopy(t *testing.T) {
	require.NoError(t, util.CtxWithTimeout(t.Context(), 8*time.Minute, func(ctx context.Context) error {
		sourceURI := newReplTestReplicaSet(ctx, t)
		source := connectReplTestClient(ctx, t, sourceURI, nil)
		targetURI := newReplTestReplicaSet(ctx, t)
		ver, err := mdb.Version(ctx, source)
		require.NoError(t, err)

		const docCount = 20_000
		pad := strings.Repeat("x", 2000)

		for i, resolution := range []catalog.CollisionResolution{
			catalog.CollisionFailDatabases, catalog.CollisionFailCollections,
			catalog.CollisionDropDatabases, catalog.CollisionDropCollections,
		} {
			t.Run(string(resolution), func(t *testing.T) {
				db := fmt.Sprintf("source_drop_%d", i)
				docs := make([]any, 0, docCount)
				for id := range docCount {
					docs = append(docs, bson.D{{Key: "_id", Value: fmt.Sprintf("d%05d", id)}, {Key: "pad", Value: pad}})
				}
				_, err := source.Database(db).Collection("a").InsertMany(ctx, docs)
				require.NoError(t, err)

				hooks := newSourceDropHooks(ctx, t, source, db)
				target := connectReplTestClient(ctx, t, targetURI, hooks.targetMonitor())
				f := &collisionFixture{
					t: t, source: source, target: target,
					cat: catalog.NewCatalog(source, target, ver, resolution, sel.Resolver{}), ver: ver,
					db: db, control: db + "_control", commands: &collisionCommands{},
				}
				require.NoError(t, source.Database(f.control).CreateCollection(ctx, "marker"))

				cloneSource := connectReplTestClient(ctx, t, sourceURI, hooks.sourceMonitor())
				c := clone.NewClone(cloneSource, target, f.cat,
					sel.Unmapped(runScope(resolution, []string{db + ".*", f.control + ".marker"})),
					&clone.Options{Parallelism: 1, ReadWorkers: 1, InsertWorkers: 2}, false)
				require.NoError(t, c.Start(ctx))
				awaitSignal(ctx, t, c.Done(), "clone did not finish")
				require.True(t, hooks.insertHeld.Load(), "no insert into a")
				require.NoError(t, <-hooks.done, "drop a on the source")
				select {
				case <-hooks.readerMetDrop:
				default:
					require.FailNow(t, "the reader never met the source drop: the insert was not in flight")
				}
				status := c.Status()
				require.NoError(t, status.Err)
				assert.False(t, hooks.dropWhileHeld.Load(), "the target copy was dropped while an insert of it was in flight")

				f.start(ctx, status.StartTS, status.FinishTS, db+".*")
				f.marker(ctx, "caught_up")
				f.pause(ctx)

				assert.Equal(t, cloneWindowState(ctx, t, source, db), cloneWindowState(ctx, t, target, db),
					"target after clone and catch-up")
				require.NoError(t, f.r.Status().Err)
			})
		}

		return nil
	}))
}

// replacementHooks runs the source writes of
// [TestCloneThenRepl_ReplacedDuringCopy] at the clone's commands.
type replacementHooks struct {
	source *mongo.Client
	db     string
	// replace takes the name a from the collection being copied.
	replace func(ctx context.Context, source *mongo.Client, db string) error
	// err receives the outcome of replace.
	err chan error

	specChecked, replaced atomic.Bool
}

func (h *replacementHooks) started(ctx context.Context, e *event.CommandStartedEvent) {
	if e.DatabaseName != h.db {
		return
	}

	switch e.CommandName {
	case "listCollections":
		// The task's check of a by name; the inventory filters by a document.
		if name, ok := e.Command.Lookup("filter", "name").StringValueOK(); ok && name == "a" {
			h.specChecked.Store(true)
		}

	case "aggregate":
		coll, _ := e.Command.Lookup("aggregate").StringValueOK()
		if coll == "a" {
			h.copyOpened(ctx)
		}
	}
}

// copyOpened replaces a when the task first reads from it after that check.
func (h *replacementHooks) copyOpened(ctx context.Context) {
	if h.specChecked.Load() && h.replaced.CompareAndSwap(false, true) {
		h.err <- h.replace(ctx, h.source, h.db)
	}
}

// renameAndReplace renames a to b and creates a new a.
func renameAndReplace(ctx context.Context, source *mongo.Client, db string) error {
	err := cloneWindowRenameColl(ctx, source, db, "a", "b")
	if err != nil {
		return err
	}

	_, err = source.Database(db).Collection("a").InsertMany(ctx, cloneWindowDocs([]string{"r1", "r2"}))

	return errors.Wrap(err, "insert the replacement")
}

// dropAndRotate drops a, and renames the next collection with that name to b
// before it creates another one.
func dropAndRotate(ctx context.Context, source *mongo.Client, db string) error {
	a := source.Database(db).Collection("a")

	err := a.Drop(ctx)
	if err != nil {
		return errors.Wrap(err, "drop a")
	}

	_, err = a.InsertMany(ctx, cloneWindowDocs([]string{"n1", "n2"}))
	if err != nil {
		return errors.Wrap(err, "insert the next collection")
	}

	return renameAndReplace(ctx, source, db)
}

// TestCloneThenRepl_ReplacedDuringCopy gives the name a to another collection
// right after the clone task checked that a still holds its own. The task must
// leave the other one to catch-up: with a copy of it, catch-up takes the
// collections that had the name before it for history and skips their events. The
// task's own collection it follows to b, whose documents from before the anchor
// catch-up can't bring back.
//
//nolint:paralleltest // One source/target container pair shared by serial subtests.
func TestCloneThenRepl_ReplacedDuringCopy(t *testing.T) {
	require.NoError(t, util.CtxWithTimeout(t.Context(), 6*time.Minute, func(ctx context.Context) error {
		sourceURI := newReplTestReplicaSet(ctx, t)
		source := connectReplTestClient(ctx, t, sourceURI, nil)
		targetURI := newReplTestReplicaSet(ctx, t)
		ver, err := mdb.Version(ctx, source)
		require.NoError(t, err)

		for i, resolution := range []catalog.CollisionResolution{
			catalog.CollisionFailDatabases, catalog.CollisionFailCollections,
			catalog.CollisionDropDatabases, catalog.CollisionDropCollections,
		} {
			t.Run("renamed/"+string(resolution), func(t *testing.T) {
				testReplacedDuringCopy(ctx, t, source, sourceURI, targetURI, ver, resolution,
					fmt.Sprintf("replaced_%d", i), renameAndReplace)
			})
			t.Run("dropped/"+string(resolution), func(t *testing.T) {
				testReplacedDuringCopy(ctx, t, source, sourceURI, targetURI, ver, resolution,
					fmt.Sprintf("rotated_%d", i), dropAndRotate)
			})
		}

		return nil
	}))
}

func testReplacedDuringCopy(
	ctx context.Context, t *testing.T, source *mongo.Client, sourceURI, targetURI string, ver mdb.ServerVersion,
	resolution catalog.CollisionResolution, db string,
	replace func(ctx context.Context, source *mongo.Client, db string) error,
) {
	t.Helper()

	_, err := source.Database(db).Collection("a").InsertMany(ctx, cloneWindowDocs(cloneWindowU1IDs))
	require.NoError(t, err)

	hooks := &replacementHooks{source: source, db: db, replace: replace, err: make(chan error, 1)}
	target := connectReplTestClient(ctx, t, targetURI, nil)
	f := &collisionFixture{
		t: t, source: source, target: target,
		cat: catalog.NewCatalog(source, target, ver, resolution, sel.Resolver{}), ver: ver,
		db: db, control: db + "_control", commands: &collisionCommands{},
	}
	require.NoError(t, source.Database(f.control).CreateCollection(ctx, "marker"))

	cloneSource := connectReplTestClient(ctx, t, sourceURI, &event.CommandMonitor{Started: hooks.started})
	c := clone.NewClone(cloneSource, target, f.cat,
		sel.Unmapped(runScope(resolution, []string{db + ".*", f.control + ".marker"})),
		&clone.Options{Parallelism: 1, ReadWorkers: 1}, false)
	require.NoError(t, c.Start(ctx))
	awaitSignal(ctx, t, c.Done(), "clone did not finish")
	require.True(t, hooks.replaced.Load(), "the task never opened its collection")
	require.NoError(t, <-hooks.err, "replace a")
	status := c.Status()
	require.NoError(t, status.Err)

	f.start(ctx, status.StartTS, status.FinishTS, db+".*")
	f.marker(ctx, "caught_up")
	f.pause(ctx)

	assert.Equal(t, cloneWindowState(ctx, t, source, db), cloneWindowState(ctx, t, target, db),
		"target after clone and catch-up")
	require.NoError(t, f.r.Status().Err)
}
