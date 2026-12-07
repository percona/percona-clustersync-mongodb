//go:build integration

package repl //nolint:testpackage // Drives the real clone, dispatcher and catalog together.

import (
	"context"
	"encoding/hex"
	"fmt"
	"slices"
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
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/pcsm/clone"
	"github.com/percona/percona-clustersync-mongodb/sel"
	"github.com/percona/percona-clustersync-mongodb/util"
)

// cloneWindowPoint is where the source writes of a scenario land inside the
// clone's own command sequence.
type cloneWindowPoint int

const (
	// cloneWindowBeforeInventory fires on the clone's first listDatabases
	// (collectSizeMap): after the anchor's appendOplogNote, before the
	// inventory lists any collection.
	cloneWindowBeforeInventory cloneWindowPoint = iota
	// cloneWindowBeforeCopy fires on the copy's listCollections {name: "a"}
	// (doCollectionClone's GetCollectionSpec): after the inventory, before the
	// task reads the collection it was given.
	cloneWindowBeforeCopy
)

// Generations of db.a: u1 holds the documents written before the anchor, u2
// is a new collection created under the same name inside the clone window.
// cloneWindowNow stands for the UUID the source holds under that name when the
// clone has finished, and cloneWindowView for a view, which has none.
const (
	cloneWindowU1   = "u1"
	cloneWindowU2   = "u2"
	cloneWindowNow  = "now"
	cloneWindowView = "view"
)

//nolint:gochecknoglobals // fixed document sets shared by the scenario table
var (
	cloneWindowU1IDs = []string{"u1_0", "u1_1", "u1_2", "u1_3", "u1_4"}
	cloneWindowU2IDs = []string{"u2_0", "u2_1", "u2_2"}
)

// cloneWindowHook blocks the clone's command at its injection point while the
// scenario's source writes run on a separate client, and records what the
// inventory's listCollections on db returned.
type cloneWindowHook struct {
	db     string
	point  cloneWindowPoint
	inject func() error

	armed atomic.Bool
	fired atomic.Bool
	done  chan error

	mu         sync.Mutex
	invRequest int64
	inventory  map[string]string // name -> hex UUID
}

func (h *cloneWindowHook) isPoint(e *event.CommandStartedEvent) bool {
	switch h.point {
	case cloneWindowBeforeInventory:
		return e.CommandName == "listDatabases"
	case cloneWindowBeforeCopy:
		if e.CommandName != "listCollections" || e.DatabaseName != h.db {
			return false
		}
		name, ok := e.Command.Lookup("filter", "name").StringValueOK()

		return ok && name == "a"
	}

	return false
}

func (h *cloneWindowHook) monitor() *event.CommandMonitor {
	return &event.CommandMonitor{
		Started: func(_ context.Context, e *event.CommandStartedEvent) {
			if !h.armed.Load() {
				return
			}

			// The inventory lists db with {name: {$not: /^system\./}}; the
			// copy's lookups filter by a name string or by info.uuid.
			if e.CommandName == "listCollections" && e.DatabaseName == h.db {
				if _, isDoc := e.Command.Lookup("filter", "name").DocumentOK(); isDoc {
					h.mu.Lock()
					if h.invRequest == 0 {
						h.invRequest = e.RequestID
					}
					h.mu.Unlock()
				}
			}

			if !h.isPoint(e) || !h.fired.CompareAndSwap(false, true) {
				return
			}

			h.done <- h.inject()
		},
		Succeeded: func(_ context.Context, e *event.CommandSucceededEvent) {
			h.mu.Lock()
			defer h.mu.Unlock()

			if h.invRequest == 0 || e.RequestID != h.invRequest || h.inventory != nil {
				return
			}

			h.inventory = map[string]string{}
			values, err := e.Reply.Lookup("cursor", "firstBatch").Array().Values()
			if err != nil {
				return
			}
			for _, v := range values {
				doc := v.Document()
				_, data, _ := doc.Lookup("info", "uuid").BinaryOK()
				h.inventory[doc.Lookup("name").StringValue()] = hex.EncodeToString(data)
			}
		},
	}
}

func (h *cloneWindowHook) listed() map[string]string {
	h.mu.Lock()
	defer h.mu.Unlock()

	return h.inventory
}

func cloneWindowUUID(ctx context.Context, t *testing.T, client *mongo.Client, db, coll string) string {
	t.Helper()
	spec, err := mdb.GetCollectionSpec(ctx, client, db, coll)
	require.NoError(t, err)
	require.NotNil(t, spec.UUID)

	return hex.EncodeToString(spec.UUID.Data)
}

// cloneWindowState maps every collection of db to its sorted document IDs.
func cloneWindowState(ctx context.Context, t *testing.T, client *mongo.Client, db string) map[string][]string {
	t.Helper()
	names, err := client.Database(db).ListCollectionNames(ctx, bson.D{})
	require.NoError(t, err)
	state := make(map[string][]string, len(names))
	for _, name := range names {
		cur, err := client.Database(db).Collection(name).Find(ctx, bson.D{})
		require.NoError(t, err)
		var docs []struct {
			ID string `bson:"_id"`
		}
		require.NoError(t, cur.All(ctx, &docs))
		ids := make([]string, 0, len(docs))
		for _, d := range docs {
			ids = append(ids, d.ID)
		}
		slices.Sort(ids)
		state[name] = ids
	}

	return state
}

func cloneWindowOplogTS(ctx context.Context, t *testing.T, client *mongo.Client, filter bson.D) bson.Timestamp {
	t.Helper()
	var entry struct {
		TS bson.Timestamp `bson:"ts"`
	}
	require.NoError(t, client.Database("local").Collection("oplog.rs").
		FindOne(ctx, filter, options.FindOne().SetSort(bson.D{{Key: "$natural", Value: -1}})).
		Decode(&entry), "oplog entry %v", filter)

	return entry.TS
}

// cloneWindowEvents lists the source change events of db from start up to the
// first marker insert in control, as "op ns uuid".
func cloneWindowEvents(
	parent context.Context, t *testing.T, client *mongo.Client, start bson.Timestamp, db, control string,
) []string {
	t.Helper()
	var events []string
	require.NoError(t, util.CtxWithTimeout(parent, 15*time.Second, func(ctx context.Context) error {
		stream, err := client.Watch(ctx, mongo.Pipeline{{{Key: "$match", Value: bson.D{
			{Key: "ns.db", Value: bson.D{{Key: "$in", Value: bson.A{db, control}}}},
		}}}}, options.ChangeStream().SetStartAtOperationTime(&start).SetShowExpandedEvents(true))
		require.NoError(t, err)
		defer func() { require.NoError(t, stream.Close(parent)) }()
		for stream.Next(ctx) {
			var change ChangeEvent
			require.NoError(t, parseChangeEvent(stream.Current, &change))
			if change.Namespace.Database == control {
				if change.OperationType == Insert {
					return nil
				}

				continue
			}
			uuid := "-"
			if change.CollectionUUID != nil {
				uuid = hex.EncodeToString(change.CollectionUUID.Data)
			}
			events = append(events, fmt.Sprintf("%s %s %s", change.OperationType, change.Namespace, uuid))
		}
		require.FailNow(t, "marker event missing", "%v", stream.Err())

		return nil
	}))

	return events
}

func cloneWindowDocs(ids []string) []any {
	docs := make([]any, 0, len(ids))
	for _, id := range ids {
		docs = append(docs, bson.D{{Key: "_id", Value: id}})
	}

	return docs
}

func cloneWindowRecreate(ctx context.Context, src *mongo.Client, db string) error {
	err := src.Database(db).CreateCollection(ctx, "a")
	if err != nil {
		return errors.Wrap(err, "create new a")
	}

	_, err = src.Database(db).Collection("a").InsertMany(ctx, cloneWindowDocs(cloneWindowU2IDs))

	return errors.Wrap(err, "insert into new a")
}

func cloneWindowRename(ctx context.Context, src *mongo.Client, db string) error {
	err := src.Database("admin").RunCommand(ctx, bson.D{
		{Key: "renameCollection", Value: db + ".a"},
		{Key: "to", Value: db + ".b"},
	}).Err()

	return errors.Wrap(err, "rename a to b")
}

// cloneWindowShape is one rule of matching clone-window events to the
// generation the clone copied (ADR 0003), named after the rule; window is the
// source sequence that motivates it.
type cloneWindowShape struct {
	name  string
	point cloneWindowPoint
	// window runs on the source at the injection point. It must not call
	// require: under cloneWindowBeforeCopy it runs on a clone goroutine.
	window func(ctx context.Context, src *mongo.Client, db string) error
	// windowOp selects the oplog entry of the window's first write.
	windowOp func(db string) bson.D
	// inventory is what the clone's listCollections on db must return, by
	// generation of db.a.
	inventory map[string]string
	// other, when set, also seeds db.d with documents before the anchor: a
	// second collection the window's renames can meet.
	other bool
}

//nolint:gochecknoglobals // fixed document set shared by the scenario table
var cloneWindowOtherIDs = []string{"d_0", "d_1", "d_2"}

func cloneWindowRenameColl(ctx context.Context, src *mongo.Client, db, from, to string) error {
	return errors.Wrapf(src.Database("admin").RunCommand(ctx, bson.D{
		{Key: "renameCollection", Value: db + "." + from},
		{Key: "to", Value: db + "." + to},
	}).Err(), "rename %s to %s", from, to)
}

func cloneWindowShapes() []cloneWindowShape {
	renameOp := func(db string) bson.D {
		return bson.D{{Key: "op", Value: "c"}, {Key: "o.renameCollection", Value: db + ".a"}}
	}
	renameRecreate := func(ctx context.Context, src *mongo.Client, db string) error {
		err := cloneWindowRename(ctx, src, db)
		if err != nil {
			return err
		}

		return cloneWindowRecreate(ctx, src, db)
	}

	return []cloneWindowShape{
		{
			name:      "rename_recreate_before_inventory",
			point:     cloneWindowBeforeInventory,
			window:    renameRecreate,
			windowOp:  renameOp,
			inventory: map[string]string{"b": cloneWindowU1, "a": cloneWindowU2},
		},
		{
			name:  "drop_recreate_before_inventory",
			point: cloneWindowBeforeInventory,
			window: func(ctx context.Context, src *mongo.Client, db string) error {
				err := src.Database(db).Collection("a").Drop(ctx)
				if err != nil {
					return errors.Wrap(err, "drop a")
				}

				return cloneWindowRecreate(ctx, src, db)
			},
			windowOp: func(db string) bson.D {
				return bson.D{{Key: "op", Value: "c"}, {Key: "ns", Value: db + ".$cmd"}, {Key: "o.drop", Value: "a"}}
			},
			inventory: map[string]string{"a": cloneWindowU2},
		},
		{
			name:      "control_rename_recreate_after_inventory",
			point:     cloneWindowBeforeCopy,
			window:    renameRecreate,
			windowOp:  renameOp,
			inventory: map[string]string{"a": cloneWindowU1},
		},
		{
			name:      "control_rename_only_before_inventory",
			point:     cloneWindowBeforeInventory,
			window:    cloneWindowRename,
			windowOp:  renameOp,
			inventory: map[string]string{"b": cloneWindowU1},
		},
		{
			// insert a(u1), rename a to b, drop b, recreate a(u2): the old
			// generation's insert, rename and drop are skipped by their
			// unknown UUID, so none of them reaches the clone's a(u2).
			name:  "stale_generation_chain_before_inventory",
			point: cloneWindowBeforeInventory,
			window: func(ctx context.Context, src *mongo.Client, db string) error {
				_, err := src.Database(db).Collection("a").InsertOne(ctx, bson.D{{Key: "_id", Value: "u1_late"}})
				if err != nil {
					return errors.Wrap(err, "insert into a")
				}
				err = cloneWindowRename(ctx, src, db)
				if err != nil {
					return err
				}
				err = src.Database(db).Collection("b").Drop(ctx)
				if err != nil {
					return errors.Wrap(err, "drop b")
				}

				return cloneWindowRecreate(ctx, src, db)
			},
			windowOp: func(db string) bson.D {
				return bson.D{{Key: "op", Value: "i"}, {Key: "ns", Value: db + ".a"}, {Key: "o._id", Value: "u1_late"}}
			},
			inventory: map[string]string{"a": cloneWindowU2},
		},
		{
			// create c, write it, rename c to d: the replayed create finds
			// its UUID copied under d and is skipped; the writes and the
			// rename act on d, the name the clone copied it under.
			name:  "create_reflected_under_another_name",
			point: cloneWindowBeforeInventory,
			window: func(ctx context.Context, src *mongo.Client, db string) error {
				_, err := src.Database(db).Collection("c").InsertMany(ctx, cloneWindowDocs([]string{"c_0", "c_1"}))
				if err != nil {
					return errors.Wrap(err, "create c")
				}

				return errors.Wrap(src.Database("admin").RunCommand(ctx, bson.D{
					{Key: "renameCollection", Value: db + ".c"},
					{Key: "to", Value: db + ".d"},
				}).Err(), "rename c to d")
			},
			windowOp: func(db string) bson.D {
				return bson.D{{Key: "op", Value: "c"}, {Key: "ns", Value: db + ".$cmd"}, {Key: "o.create", Value: "c"}}
			},
			inventory: map[string]string{"a": cloneWindowU1, "d": cloneWindowNow},
		},
		{
			// A collection created implicitly after the inventory: its
			// create event precedes its writes, so the writes find its UUID.
			name:  "implicit_create_after_inventory",
			point: cloneWindowBeforeCopy,
			window: func(ctx context.Context, src *mongo.Client, db string) error {
				_, err := src.Database(db).Collection("e").InsertMany(ctx, cloneWindowDocs([]string{"e_0", "e_1"}))

				return errors.Wrap(err, "insert into e")
			},
			windowOp: func(db string) bson.D {
				return bson.D{{Key: "op", Value: "c"}, {Key: "ns", Value: db + ".$cmd"}, {Key: "o.create", Value: "e"}}
			},
			inventory: map[string]string{"a": cloneWindowU1},
		},
		{
			// A view has no UUID: its events replay by name and recreate it.
			name:  "view_replayed_by_name",
			point: cloneWindowBeforeInventory,
			window: func(ctx context.Context, src *mongo.Client, db string) error {
				err := src.Database(db).CreateView(ctx, "v", "a", mongo.Pipeline{
					{{Key: "$match", Value: bson.D{{Key: "_id", Value: bson.D{{Key: "$ne", Value: "u1_0"}}}}}},
				})
				if err != nil {
					return errors.Wrap(err, "create view v")
				}

				return errors.Wrap(src.Database(db).RunCommand(ctx, bson.D{
					{Key: "collMod", Value: "v"},
					{Key: "viewOn", Value: "a"},
					{Key: "pipeline", Value: bson.A{bson.D{{Key: "$match", Value: bson.D{
						{Key: "_id", Value: bson.D{{Key: "$ne", Value: "u1_1"}}},
					}}}}},
				}).Err(), "modify view v")
			},
			windowOp: func(db string) bson.D {
				// A view is created by an insert into system.views.
				return bson.D{{Key: "ns", Value: db + ".system.views"}, {Key: "o._id", Value: db + ".v"}}
			},
			inventory: map[string]string{"a": cloneWindowU1, "v": cloneWindowView},
		},
		{
			// a(u1) to b, b to c, then d to b: the clone copies c(u1) and
			// b(d). Each rename precedes the copy of the collection it moves,
			// so none of them is replayed over the clone's copies.
			name:  "rename_chain_onto_another_collection_before_inventory",
			point: cloneWindowBeforeInventory,
			other: true,
			window: func(ctx context.Context, src *mongo.Client, db string) error {
				for _, step := range [][2]string{{"a", "b"}, {"b", "c"}, {"d", "b"}} {
					err := cloneWindowRenameColl(ctx, src, db, step[0], step[1])
					if err != nil {
						return err
					}
				}

				return nil
			},
			windowOp: func(db string) bson.D {
				return bson.D{{Key: "op", Value: "c"}, {Key: "o.renameCollection", Value: db + ".a"}}
			},
			inventory: map[string]string{"c": cloneWindowU1, "b": cloneWindowNow},
		},
		{
			// a(u1) to b and back, then d to b: the first rename meets the
			// name the clone copied a under, its destination holds d, copied
			// after it.
			name:  "rename_away_and_back_then_another_onto_the_name",
			point: cloneWindowBeforeInventory,
			other: true,
			window: func(ctx context.Context, src *mongo.Client, db string) error {
				for _, step := range [][2]string{{"a", "b"}, {"b", "a"}, {"d", "b"}} {
					err := cloneWindowRenameColl(ctx, src, db, step[0], step[1])
					if err != nil {
						return err
					}
				}

				return nil
			},
			windowOp: func(db string) bson.D {
				return bson.D{{Key: "op", Value: "c"}, {Key: "o.renameCollection", Value: db + ".a"}}
			},
			inventory: map[string]string{"a": cloneWindowU1, "b": cloneWindowNow},
		},
		{
			// Drop a(u1), create a(x) and write it, drop it, recreate a(u2):
			// the clone copies a(u2). The create of x is history the copy
			// passed, not a movePrimary phantom: it must not relabel the
			// copy, or x's write would land in it.
			name:  "stale_generation_create_before_inventory",
			point: cloneWindowBeforeInventory,
			window: func(ctx context.Context, src *mongo.Client, db string) error {
				err := src.Database(db).Collection("a").Drop(ctx)
				if err != nil {
					return errors.Wrap(err, "drop a")
				}
				_, err = src.Database(db).Collection("a").InsertOne(ctx, bson.D{{Key: "_id", Value: "x_stale"}})
				if err != nil {
					return errors.Wrap(err, "create x")
				}
				err = src.Database(db).Collection("a").Drop(ctx)
				if err != nil {
					return errors.Wrap(err, "drop x")
				}

				return cloneWindowRecreate(ctx, src, db)
			},
			windowOp: func(db string) bson.D {
				return bson.D{{Key: "op", Value: "c"}, {Key: "ns", Value: db + ".$cmd"}, {Key: "o.drop", Value: "a"}}
			},
			inventory: map[string]string{"a": cloneWindowNow},
		},
		{
			// Drop the database, recreate a(u2): the clone copies a(u2). The
			// replayed dropDatabase drops the copy and its catalog entry, so
			// the create of u2 and its writes are no longer history the copy
			// passed: they rebuild it.
			name:  "drop_database_recreate_before_inventory",
			point: cloneWindowBeforeInventory,
			window: func(ctx context.Context, src *mongo.Client, db string) error {
				err := src.Database(db).Drop(ctx)
				if err != nil {
					return errors.Wrap(err, "drop database")
				}

				return cloneWindowRecreate(ctx, src, db)
			},
			windowOp: func(db string) bson.D {
				return bson.D{{Key: "op", Value: "c"}, {Key: "ns", Value: db + ".$cmd"}, {Key: "o.dropDatabase", Value: 1}}
			},
			inventory: map[string]string{"a": cloneWindowNow},
		},
		{
			// Create c and write it, rename c to b, then d onto b with
			// dropTarget: the clone copies b(d). Catch-up creates c, whose
			// rename onto the later copy of b is superseded; c must not stay
			// behind under a name the source no longer has.
			name:  "rename_onto_name_replaced_by_rename_before_inventory",
			point: cloneWindowBeforeInventory,
			other: true,
			window: func(ctx context.Context, src *mongo.Client, db string) error {
				_, err := src.Database(db).Collection("c").InsertMany(ctx, cloneWindowDocs([]string{"c_0", "c_1"}))
				if err != nil {
					return errors.Wrap(err, "create c")
				}
				err = cloneWindowRenameColl(ctx, src, db, "c", "b")
				if err != nil {
					return err
				}

				return errors.Wrap(src.Database("admin").RunCommand(ctx, bson.D{
					{Key: "renameCollection", Value: db + ".d"},
					{Key: "to", Value: db + ".b"},
					{Key: "dropTarget", Value: true},
				}).Err(), "rename d onto b")
			},
			windowOp: func(db string) bson.D {
				return bson.D{{Key: "op", Value: "c"}, {Key: "ns", Value: db + ".$cmd"}, {Key: "o.create", Value: "c"}}
			},
			inventory: map[string]string{"a": cloneWindowU1, "b": cloneWindowNow},
		},
		{
			// Create c and write it, rename c to b, drop b, create b: the
			// clone copies the new b. The drop of c's generation follows it
			// to c, where catch-up created it.
			name:  "rename_onto_name_dropped_and_recreated_before_inventory",
			point: cloneWindowBeforeInventory,
			window: func(ctx context.Context, src *mongo.Client, db string) error {
				_, err := src.Database(db).Collection("c").InsertMany(ctx, cloneWindowDocs([]string{"c_0", "c_1"}))
				if err != nil {
					return errors.Wrap(err, "create c")
				}
				err = cloneWindowRenameColl(ctx, src, db, "c", "b")
				if err != nil {
					return err
				}
				err = src.Database(db).Collection("b").Drop(ctx)
				if err != nil {
					return errors.Wrap(err, "drop b")
				}
				_, err = src.Database(db).Collection("b").InsertOne(ctx, bson.D{{Key: "_id", Value: "b_new"}})

				return errors.Wrap(err, "recreate b")
			},
			windowOp: func(db string) bson.D {
				return bson.D{{Key: "op", Value: "c"}, {Key: "ns", Value: db + ".$cmd"}, {Key: "o.create", Value: "c"}}
			},
			inventory: map[string]string{"a": cloneWindowU1, "b": cloneWindowNow},
		},
		{
			name:  "control_no_rename_before_inventory",
			point: cloneWindowBeforeInventory,
			window: func(ctx context.Context, src *mongo.Client, db string) error {
				_, err := src.Database(db).Collection("a").InsertOne(ctx, bson.D{{Key: "_id", Value: "u1_late"}})

				return errors.Wrap(err, "insert into a")
			},
			windowOp: func(db string) bson.D {
				return bson.D{{Key: "op", Value: "i"}, {Key: "ns", Value: db + ".a"}, {Key: "o._id", Value: "u1_late"}}
			},
			inventory: map[string]string{"a": cloneWindowU1},
		},
	}
}

// TestCloneThenRepl_GenerationChangeInCloneWindow runs a real clone and the
// replication that catches up from its anchor, with source writes landing at
// an exact point of the clone's command sequence. Each row is one rule of
// matching a clone-window event to the generation the clone copied, by the
// event's source UUID (ADR 0003); every row asserts the whole target against
// the source.
//
// The scenario that motivated the rules: after the anchor and before the
// inventory, db.a (u1, holding pre-anchor documents) is renamed to db.b and a
// new db.a (u2) is created and written. The inventory lists b(u1) and a(u2)
// and the clone copies both; catch-up then replayed the rename over the copy
// of u2.
//
// The controls remove one precondition each and must stay green: the same
// writes after the inventory, a rename without a recreate, or no rename.
//
//nolint:paralleltest // One source/target container pair shared by serial subtests.
func TestCloneThenRepl_GenerationChangeInCloneWindow(t *testing.T) {
	require.NoError(t, util.CtxWithTimeout(t.Context(), 6*time.Minute, func(ctx context.Context) error {
		sourceURI := newReplTestReplicaSet(ctx, t)
		source := connectReplTestClient(ctx, t, sourceURI, nil)
		targetURI := newReplTestReplicaSet(ctx, t)
		ver, err := mdb.Version(ctx, source)
		require.NoError(t, err)

		sequence := 0
		for _, resolution := range []catalog.CollisionResolution{
			catalog.CollisionFailDatabases, catalog.CollisionFailCollections,
			catalog.CollisionDropDatabases, catalog.CollisionDropCollections,
		} {
			for _, shape := range cloneWindowShapes() {
				t.Run(fmt.Sprintf("%s/%s", resolution, shape.name), func(t *testing.T) {
					sequence++
					db := fmt.Sprintf("clone_window_%d", sequence)
					commands := &collisionCommands{}
					target := connectReplTestClient(ctx, t, targetURI, commands.monitor())
					f := &collisionFixture{
						t: t, source: source, target: target,
						cat: catalog.NewCatalog(source, target, ver, resolution), ver: ver,
						db: db, control: db + "_control", commands: commands,
					}

					// Given: db.a (u1) with documents written before the anchor.
					require.NoError(t, source.Database(f.control).CreateCollection(ctx, "marker"))
					_, err := source.Database(db).Collection("a").InsertMany(ctx, cloneWindowDocs(cloneWindowU1IDs))
					require.NoError(t, err)
					if shape.other {
						_, err = source.Database(db).Collection("d").InsertMany(ctx, cloneWindowDocs(cloneWindowOtherIDs))
						require.NoError(t, err)
					}
					uuids := map[string]string{cloneWindowU1: cloneWindowUUID(ctx, t, source, db, "a")}

					hook := &cloneWindowHook{
						db: db, point: shape.point, done: make(chan error, 1),
						inject: func() error { return shape.window(ctx, source, db) },
					}
					cloneSource := connectReplTestClient(ctx, t, sourceURI, hook.monitor())
					c := clone.NewClone(cloneSource, target, f.cat,
						sel.NewScope([]string{db + ".*", f.control + ".marker"}, nil), &clone.Options{}, false)

					// When: the window writes land at the injection point and
					// the clone finishes.
					hook.armed.Store(true)
					require.NoError(t, c.Start(ctx))
					awaitSignal(ctx, t, c.Done(), "clone did not finish")
					hook.armed.Store(false)
					select {
					case err := <-hook.done:
						require.NoError(t, err, "window writes on the source")
					default:
						require.FailNow(t, "the injection point was never reached")
					}
					status := c.Status()
					require.NoError(t, status.Err)
					require.True(t, status.IsFinished())

					// The window lies inside the clone window: after the anchor
					// replication starts from, before the clone finished.
					windowTS := cloneWindowOplogTS(ctx, t, source, shape.windowOp(db))
					require.True(t, status.StartTS.Before(windowTS),
						"anchor %v must precede the window's first write %v", status.StartTS, windowTS)
					// FinishTS is the source cluster time, which equals the
					// window's write when nothing was written after it.
					require.False(t, windowTS.After(status.FinishTS),
						"window's first write %v must not follow clone finish %v", windowTS, status.FinishTS)

					// The inventory saw the expected generations.
					spec, err := mdb.GetCollectionSpec(ctx, source, db, "a")
					if err == nil && hex.EncodeToString(spec.UUID.Data) != uuids[cloneWindowU1] {
						uuids[cloneWindowU2] = hex.EncodeToString(spec.UUID.Data)
					}
					wantInventory := make(map[string]string, len(shape.inventory))
					for name, gen := range shape.inventory {
						switch gen {
						case cloneWindowNow:
							wantInventory[name] = cloneWindowUUID(ctx, t, source, db, name)
						case cloneWindowView:
							wantInventory[name] = ""
						default:
							wantInventory[name] = uuids[gen]
						}
					}
					require.Equal(t, wantInventory, hook.listed(), "inventory listing of %s (u1=%s u2=%s)",
						db, uuids[cloneWindowU1], uuids[cloneWindowU2])

					sourceState := cloneWindowState(ctx, t, source, db)
					if shape.point == cloneWindowBeforeInventory {
						require.Equal(t, sourceState, cloneWindowState(ctx, t, target, db),
							"target after clone, before catch-up")
					}

					// Catch-up replays the window from the anchor, as startRepl
					// does with the clone's StartTS and FinishTS.
					f.start(ctx, status.StartTS, status.FinishTS, db+".*")
					f.marker(ctx, "caught_up")
					f.pause(ctx)

					// Diagnostic: which catalog entries carry which generation,
					// and where the dispatcher's UUID map resolves u2.
					catUUID := func(coll string) string {
						uuid, ok := f.cat.CollectionUUID(db, coll)
						if !ok || uuid == nil {
							return "-"
						}

						return hex.EncodeToString(uuid.Data)
					}
					uuidMap := f.cat.UUIDMap()
					t.Logf("u1=%s u2=%s catalog a=%s b=%s; UUIDMap[u1]=%v UUIDMap[u2]=%v",
						uuids[cloneWindowU1], uuids[cloneWindowU2], catUUID("a"), catUUID("b"),
						uuidMap[uuids[cloneWindowU1]].Collection, uuidMap[uuids[cloneWindowU2]].Collection)
					t.Logf("source events from anchor: %q", cloneWindowEvents(ctx, t, source, status.StartTS, db, f.control))
					t.Logf("catch-up target commands: db=%q admin.renameCollection=%d",
						commands.names(db), commands.count("admin", "renameCollection"))

					// Then
					assert.Equal(t, sourceState, cloneWindowState(ctx, t, target, db),
						"target after catch-up from anchor %v (replay sent %d renameCollection, %d drop)",
						status.StartTS, commands.count("admin", "renameCollection"), commands.count(db, "drop"))
					require.NoError(t, f.r.Status().Err)
				})
			}
		}

		return nil
	}))
}

// TestCloneThenRepl_UnknownGenerationAfterCloneWindow renames an excluded
// collection into a selected name after the clone finished and writes to it.
// The writes carry a source UUID the run never saw. Under the failing
// resolutions the run stops at the rename into scope, before any write; under
// the dropping ones the writes replay by name as before.
//
//nolint:paralleltest // One source/target container pair shared by serial subtests.
func TestCloneThenRepl_UnknownGenerationAfterCloneWindow(t *testing.T) {
	require.NoError(t, util.CtxWithTimeout(t.Context(), 4*time.Minute, func(ctx context.Context) error {
		source := connectReplTestClient(ctx, t, newReplTestReplicaSet(ctx, t), nil)
		targetURI := newReplTestReplicaSet(ctx, t)
		ver, err := mdb.Version(ctx, source)
		require.NoError(t, err)

		sequence := 0
		for _, resolution := range []catalog.CollisionResolution{
			catalog.CollisionFailDatabases, catalog.CollisionFailCollections,
			catalog.CollisionDropDatabases, catalog.CollisionDropCollections,
		} {
			t.Run(string(resolution), func(t *testing.T) {
				sequence++
				db := fmt.Sprintf("unknown_generation_%d", sequence)
				target := connectReplTestClient(ctx, t, targetURI, nil)
				f := &collisionFixture{
					t: t, source: source, target: target,
					cat: catalog.NewCatalog(source, target, ver, resolution), ver: ver,
					db: db, control: db + "_control", commands: &collisionCommands{},
				}
				require.NoError(t, source.Database(f.control).CreateCollection(ctx, "marker"))
				_, err := source.Database(db).Collection("a").InsertMany(ctx, cloneWindowDocs(cloneWindowU1IDs))
				require.NoError(t, err)
				include := []string{db + ".a", db + ".b"}

				c := clone.NewClone(source, target, f.cat,
					sel.NewScope(append(slices.Clone(include), f.control+".marker"), nil), &clone.Options{}, false)
				require.NoError(t, c.Start(ctx))
				awaitSignal(ctx, t, c.Done(), "clone did not finish")
				status := c.Status()
				require.NoError(t, status.Err)

				// After the clone: x, excluded, is renamed to the selected b.
				_, err = source.Database(db).Collection("x").InsertOne(ctx, bson.D{{Key: "_id", Value: "x_0"}})
				require.NoError(t, err)
				f.rename(ctx, db, "x", db, "b")
				f.insert(ctx, source, db, "b", "late")

				f.start(ctx, status.StartTS, status.FinishTS, include...)
				if resolution.Fails() {
					require.NoError(t, util.CtxWithTimeout(ctx, 15*time.Second, func(ctx context.Context) error {
						awaitSignal(ctx, t, f.r.Done(), "replication did not stop")

						return nil
					}))
					var intoScope RenameIntoScopeError
					require.ErrorAs(t, f.r.Status().Err, &intoScope)
					assert.Equal(t, catalog.Namespace{Database: db, Collection: "b"}, intoScope.To)
					f.has(ctx, target, db, "b", "late", false)

					return
				}

				f.marker(ctx, "caught_up")
				f.pause(ctx)
				f.has(ctx, target, db, "b", "late", true)
				f.has(ctx, target, db, "b", "x_0", false)
			})
		}

		return nil
	}))
}

// TestCloneThenRepl_RenameOntoCopiedSibling copies the larger collections
// first, then, as the clone starts on a, the source renames them along a
// chain that ends with a taking b's name. The task copying a follows it to b,
// where a sibling's copy sits: each copy in the way must follow its own source
// collection instead of being dropped or overwritten, and catch-up must leave
// the target equal to the source.
//
//nolint:paralleltest // One source/target container pair shared by serial subtests.
func TestCloneThenRepl_RenameOntoCopiedSibling(t *testing.T) {
	require.NoError(t, util.CtxWithTimeout(t.Context(), 6*time.Minute, func(ctx context.Context) error {
		sourceURI := newReplTestReplicaSet(ctx, t)
		source := connectReplTestClient(ctx, t, sourceURI, nil)
		targetURI := newReplTestReplicaSet(ctx, t)
		ver, err := mdb.Version(ctx, source)
		require.NoError(t, err)

		chains := []struct {
			name    string
			sizes   map[string]int // padded documents per collection seeded besides a
			renames [][2]string
		}{
			{"two_tasks", map[string]int{"b": 50}, [][2]string{{"b", "e"}, {"a", "b"}}},
			{"three_tasks", map[string]int{"b": 50, "c": 100}, [][2]string{{"c", "e"}, {"b", "c"}, {"a", "b"}}},
		}

		sequence := 0
		for _, chain := range chains {
			for _, resolution := range []catalog.CollisionResolution{
				catalog.CollisionFailDatabases, catalog.CollisionFailCollections,
				catalog.CollisionDropDatabases, catalog.CollisionDropCollections,
			} {
				t.Run(chain.name+"/"+string(resolution), func(t *testing.T) {
					sequence++
					db := fmt.Sprintf("copied_sibling_%d", sequence)
					target := connectReplTestClient(ctx, t, targetURI, nil)
					f := &collisionFixture{
						t: t, source: source, target: target,
						cat: catalog.NewCatalog(source, target, ver, resolution), ver: ver,
						db: db, control: db + "_control", commands: &collisionCommands{},
					}
					require.NoError(t, source.Database(f.control).CreateCollection(ctx, "marker"))
					_, err := source.Database(db).Collection("a").InsertMany(ctx, cloneWindowDocs(cloneWindowU1IDs))
					require.NoError(t, err)
					for coll, n := range chain.sizes {
						docs := make([]any, 0, n)
						for i := range n {
							docs = append(docs, bson.D{
								{Key: "_id", Value: fmt.Sprintf("%s_%d", coll, i)},
								{Key: "pad", Value: strings.Repeat("x", 4096)},
							})
						}
						_, err = source.Database(db).Collection(coll).InsertMany(ctx, docs)
						require.NoError(t, err)
					}

					hook := &cloneWindowHook{
						db: db, point: cloneWindowBeforeCopy, done: make(chan error, 1),
						inject: func() error {
							for _, step := range chain.renames {
								err := cloneWindowRenameColl(ctx, source, db, step[0], step[1])
								if err != nil {
									return err
								}
							}

							return nil
						},
					}
					cloneSource := connectReplTestClient(ctx, t, sourceURI, hook.monitor())
					c := clone.NewClone(cloneSource, target, f.cat,
						runScope(resolution, []string{db + ".*", f.control + ".marker"}),
						&clone.Options{Parallelism: 1}, false)

					hook.armed.Store(true)
					require.NoError(t, c.Start(ctx))
					awaitSignal(ctx, t, c.Done(), "clone did not finish")
					hook.armed.Store(false)
					require.NoError(t, <-hook.done, "renames on the source")
					status := c.Status()
					require.NoError(t, status.Err)

					f.start(ctx, status.StartTS, status.FinishTS, db+".*")
					f.marker(ctx, "caught_up")
					f.pause(ctx)

					assert.Equal(t, cloneWindowState(ctx, t, source, db), cloneWindowState(ctx, t, target, db),
						"target after clone and catch-up")
					require.NoError(t, f.r.Status().Err)
				})
			}
		}

		return nil
	}))
}
