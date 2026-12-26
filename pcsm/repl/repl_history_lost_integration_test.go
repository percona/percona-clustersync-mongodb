//go:build integration

package repl //nolint:testpackage // Integration tests exercise the change replication lifecycle.

import (
	"context"
	"maps"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/sel"
	"github.com/percona/percona-clustersync-mongodb/util"
)

//nolint:paralleltest // Each case owns replica sets and a server failpoint; keep resource use serial.
func TestRepl_Start_stopsOnHistoryLost(t *testing.T) {
	for _, command := range []string{"aggregate", "getMore"} {
		t.Run(command, func(t *testing.T) {
			runReplIntegrationTest(t, func(ctx context.Context) {
				testStopsOnHistoryLost(ctx, t, command)
			})
		})
	}
}

// historyLostCommands is what a [historyLostRecorder] saw of the change stream.
type historyLostCommands struct {
	counts, countsAtFailure                         map[string]int
	wireErr                                         error
	failedCommand                                   string
	aggregateRequest, getMoreRequest, failedRequest int64
	openedCursor, readCursor                        int64
}

// historyLostRecorder records the aggregate and getMore commands of a client.
type historyLostRecorder struct {
	mu   sync.Mutex
	seen historyLostCommands
	// retried receives the name of a command sent after the first failure.
	retried chan string
}

func (r *historyLostRecorder) monitor() *event.CommandMonitor {
	return &event.CommandMonitor{Started: r.started, Succeeded: r.succeeded, Failed: r.failed}
}

func (r *historyLostRecorder) started(_ context.Context, evt *event.CommandStartedEvent) {
	if evt.CommandName != "aggregate" && evt.CommandName != "getMore" {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.seen.counts[evt.CommandName]++

	if r.seen.countsAtFailure != nil {
		select {
		case r.retried <- evt.CommandName:
		default:
		}
	}

	if evt.CommandName == "aggregate" {
		r.seen.aggregateRequest = evt.RequestID
	} else {
		r.seen.getMoreRequest = evt.RequestID
		r.seen.readCursor, _ = evt.Command.Lookup("getMore").Int64OK()
	}
}

func (r *historyLostRecorder) succeeded(_ context.Context, evt *event.CommandSucceededEvent) {
	if evt.CommandName != "aggregate" {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if evt.RequestID == r.seen.aggregateRequest {
		r.seen.openedCursor, _ = evt.Reply.Lookup("cursor", "id").Int64OK()
	}
}

func (r *historyLostRecorder) failed(_ context.Context, evt *event.CommandFailedEvent) {
	if evt.CommandName != "aggregate" && evt.CommandName != "getMore" {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if r.seen.countsAtFailure == nil {
		r.seen.wireErr = evt.Failure
		r.seen.failedCommand = evt.CommandName
		r.seen.failedRequest = evt.RequestID
		r.seen.countsAtFailure = maps.Clone(r.seen.counts)
	}
}

// take returns a copy of what was recorded so far.
func (r *historyLostRecorder) take() historyLostCommands {
	r.mu.Lock()
	defer r.mu.Unlock()

	seen := r.seen
	seen.counts = maps.Clone(seen.counts)
	seen.countsAtFailure = maps.Clone(seen.countsAtFailure)

	return seen
}

func testStopsOnHistoryLost(ctx context.Context, t *testing.T, command string) {
	t.Helper()

	// Given: only the monitored source client can trigger the one-shot failure.
	sourceURI := newReplTestReplicaSet(ctx, t)
	targetURI := newReplTestReplicaSet(ctx, t)
	admin := connectHistoryLostClient(ctx, t, options.Client().ApplyURI(sourceURI))
	target := connectHistoryLostClient(ctx, t, options.Client().ApplyURI(targetURI))
	appName := "pcsm-history-lost-" + bson.NewObjectID().Hex()

	recorder := &historyLostRecorder{
		seen:    historyLostCommands{counts: map[string]int{"aggregate": 0, "getMore": 0}},
		retried: make(chan string, 1),
	}
	source := connectHistoryLostClient(ctx, t, options.Client().ApplyURI(sourceURI).
		SetAppName(appName).SetMonitor(recorder.monitor()))
	sourceVersion, err := mdb.Version(ctx, admin)
	require.NoError(t, err)
	startAt, err := mdb.AdvanceClusterTime(ctx, admin)
	require.NoError(t, err)
	require.False(t, startAt.IsZero())
	r := NewRepl(source, target,
		catalog.NewCatalog(source, target, sourceVersion, catalog.CollisionDropCollections, sel.Resolver{}),
		sel.Resolver{}, &Options{NumWorkers: 1}, sourceVersion, false, false)
	runCtx, cancelRun := context.WithCancel(ctx)
	started := false
	t.Cleanup(func() {
		cancelRun()
		if started {
			assert.NoError(t, util.CtxWithTimeout(context.WithoutCancel(ctx), 10*time.Second,
				func(cleanupCtx context.Context) error {
					select {
					case <-r.Done():
						return nil
					case <-cleanupCtx.Done():
						return errors.Wrap(cleanupCtx.Err(), "join change replication")
					}
				}))
		}
		assert.NoError(t, util.CtxWithTimeout(context.WithoutCancel(ctx), 10*time.Second,
			func(cleanupCtx context.Context) error {
				return admin.Database("admin").RunCommand(cleanupCtx, bson.D{
					{Key: "configureFailPoint", Value: "failCommand"},
					{Key: "mode", Value: "off"},
				}).Err()
			}))
	})
	require.NoError(t, admin.Database("admin").RunCommand(ctx, bson.D{
		{Key: "configureFailPoint", Value: "failCommand"},
		{Key: "mode", Value: bson.D{{Key: "times", Value: 1}}},
		{Key: "data", Value: bson.D{
			{Key: "failCommands", Value: bson.A{command}},
			{Key: "appName", Value: appName},
			{Key: "errorCode", Value: 286},
			{Key: "errorLabels", Value: bson.A{}},
		}},
	}).Err())

	// When: drive the real stream opener, reader, retry loop and terminal status.
	require.NoError(t, r.Start(runCtx, startAt, bson.Timestamp{}))
	started = true
	require.NoError(t, util.CtxWithTimeout(ctx, 30*time.Second, func(guardCtx context.Context) error {
		select {
		case <-r.Done():
			return nil
		case retry := <-recorder.retried:
			return errors.Errorf("retried after history loss: %s", retry)
		case <-guardCtx.Done():
			return errors.Wrap(guardCtx.Err(), "change replication did not terminate after history loss")
		}
	}))

	// Then: Done joins the watcher. Neither cancellation nor a timeout ends the execution.
	require.NoError(t, runCtx.Err())
	require.ErrorIs(t, r.Status().Err, ErrOplogHistoryLost)
	seen := recorder.take()
	// Also catches a retry racing with Done in the select above.
	select {
	case retry := <-recorder.retried:
		require.FailNow(t, "retried after history loss", retry)
	default:
	}
	require.Equal(t, seen.countsAtFailure, seen.counts, "command counts changed after failure and watcher join")
	require.Equal(t, command, seen.failedCommand)
	// Command monitoring exposes the wire error before mongo translates it.
	var commandErr driver.Error
	require.ErrorAs(t, seen.wireErr, &commandErr)
	require.EqualValues(t, 286, commandErr.Code)
	require.Equal(t, "ChangeStreamHistoryLost", commandErr.Name)
	require.Empty(t, commandErr.Labels)
	if command == "getMore" {
		require.NotZero(t, seen.openedCursor, "aggregate must return a live cursor")
		require.Equal(t, seen.openedCursor, seen.readCursor, "failed getMore must read the opened stream")
		require.Equal(t, seen.getMoreRequest, seen.failedRequest)
		require.Equal(t, map[string]int{"aggregate": 1, "getMore": 1}, seen.counts)
	} else {
		require.Equal(t, seen.aggregateRequest, seen.failedRequest)
		require.Equal(t, map[string]int{"aggregate": 1, "getMore": 0}, seen.counts)
	}
}

func connectHistoryLostClient(ctx context.Context, t *testing.T, opts *options.ClientOptions) *mongo.Client {
	t.Helper()

	client, err := mongo.Connect(opts)
	require.NoError(t, err)
	t.Cleanup(func() {
		assert.NoError(t, util.CtxWithTimeout(context.WithoutCancel(ctx), 10*time.Second, client.Disconnect))
	})
	require.NoError(t, client.Ping(ctx, nil))

	return client
}
