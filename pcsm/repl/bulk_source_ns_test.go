package repl //nolint:testpackage // Drives the unexported bulk writers through the driver's wire mock.

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/drivertest"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/xoptions"

	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

// wireCommand is one command a client sent: its name, the database it
// addressed, and the namespaces it named. For a client-level bulkWrite the
// namespaces are the ones of its nsInfo payload, in order; for a
// renameCollection they are its two endpoints, the source first; for a
// shardCollection, sent to admin, the namespace it shards; for a
// listCollections the names its filter asks for, in order; for every other
// command it is the one collection the command names.
type wireCommand struct {
	Name       string
	Database   string
	Namespaces []string
	// Ops is the number of operations of a client-level bulkWrite.
	Ops int
	// Probes is set for a listDatabases only, which is sent to admin: the
	// databases its filter names, in the filter's order (see
	// [probedDatabases]), or [everyDatabase] alone when the filter names
	// none, so the command reports on every database.
	Probes []string
}

// everyDatabase is the one entry of [wireCommand.Probes] of a listDatabases
// whose filter names no database. No database has this name.
const everyDatabase = "*"

// wireGuard is the guard a command carried: the collectionUUID it must find
// under its name and, for a rename, its dropTarget. A failColls command
// guards a name the migration claimed with them.
type wireGuard struct {
	Command    wireCommand
	UUID       *bson.Binary
	DropTarget bson.RawValue
}

// wireCommands records every command a client sends, and separately the
// guards of those that carry one.
type wireCommands struct {
	lock   sync.Mutex
	sent   []wireCommand
	guards []wireGuard
}

func (w *wireCommands) started(_ context.Context, e *event.CommandStartedEvent) {
	cmd := newWireCommand(e)
	guard := newWireGuard(cmd, e.Command)

	w.lock.Lock()
	defer w.lock.Unlock()

	w.sent = append(w.sent, cmd)
	if guard.UUID != nil || guard.DropTarget.Type != 0 {
		w.guards = append(w.guards, guard)
	}
}

func newWireCommand(e *event.CommandStartedEvent) wireCommand {
	cmd := wireCommand{Name: e.CommandName, Database: e.DatabaseName}

	switch e.CommandName {
	case "bulkWrite":
		cmd.Namespaces, cmd.Ops = bulkWritePayload(e.Command)
	case "renameCollection":
		// Sent to admin: the payload holds both full namespaces.
		from, _ := e.Command.Lookup("renameCollection").StringValueOK()
		to, _ := e.Command.Lookup("to").StringValueOK()
		cmd.Namespaces = []string{from, to}
	case "shardCollection":
		// Sent to admin: the value is the full namespace.
		if ns, ok := e.Command.Lookup("shardCollection").StringValueOK(); ok {
			cmd.Namespaces = []string{ns}
		}
	case "listCollections":
		for _, name := range filteredNames(e.Command) {
			cmd.Namespaces = append(cmd.Namespaces, e.DatabaseName+"."+name)
		}
	case "listDatabases":
		cmd.Probes = probedDatabases(e.Command)
	default:
		if coll, ok := e.Command.Lookup(e.CommandName).StringValueOK(); ok {
			cmd.Namespaces = []string{e.DatabaseName + "." + coll}
		}
	}

	return cmd
}

func newWireGuard(cmd wireCommand, payload bson.Raw) wireGuard {
	guard := wireGuard{Command: cmd}
	if subtype, data, ok := payload.Lookup("collectionUUID").BinaryOK(); ok {
		guard.UUID = &bson.Binary{Subtype: subtype, Data: slices.Clone(data)}
	}
	dropTarget := payload.Lookup("dropTarget")
	if dropTarget.Type != 0 {
		guard.DropTarget = bson.RawValue{Type: dropTarget.Type, Value: slices.Clone(dropTarget.Value)}
	}

	return guard
}

func (w *wireCommands) all() []wireCommand {
	w.lock.Lock()
	defer w.lock.Unlock()

	return slices.Clone(w.sent)
}

// addressing returns the commands that address database db: sent to it,
// naming one of its collections in their payload, as a client-level
// bulkWrite, a renameCollection and a shardCollection do, or asking the
// target about it, as the listDatabases of an occupancy check does.
func addressing(sent []wireCommand, db string) []wireCommand {
	var found []wireCommand

	for _, cmd := range sent {
		named := slices.ContainsFunc(cmd.Namespaces, func(ns string) bool {
			return strings.HasPrefix(ns, db+".")
		})
		if cmd.Database == db || named || probes(cmd, db) {
			found = append(found, cmd)
		}
	}

	return found
}

// probes reports whether cmd is a listDatabases that asks the target about
// database db. It is sent to admin and names the database in its filter only:
// the check of a target database the migration has not claimed sends one that
// names it alone. One whose filter names no database asks about every
// database.
func probes(cmd wireCommand, db string) bool {
	return cmd.Name == "listDatabases" &&
		(slices.Contains(cmd.Probes, db) || slices.Contains(cmd.Probes, everyDatabase))
}

// filteredNames returns the names a {name: "x"} or {name: {$in: [...]}}
// filter of command asks for, in order, and none for any other filter.
func filteredNames(command bson.Raw) []string {
	name, err := command.LookupErr("filter", "name")
	if err != nil {
		return nil
	}

	if one, ok := name.StringValueOK(); ok {
		return []string{one}
	}

	doc, ok := name.DocumentOK()
	if !ok {
		return nil
	}

	in, ok := doc.Lookup("$in").ArrayOK()
	if !ok {
		return nil
	}

	values, err := in.Values()
	if err != nil {
		return nil
	}

	names := make([]string, 0, len(values))

	for _, value := range values {
		if one, ok := value.StringValueOK(); ok {
			names = append(names, one)
		}
	}

	return names
}

// probedDatabases returns the databases the filter of a listDatabases names.
// The catalog lists target databases with {name: {$in: [...]}}, one name for
// the check of a database's first use and one per database when the clone's
// start checks them together: those names, in order, and none for an empty
// list, which reports on no database. A filter {name: "db"} names db. Any
// other filter, or none, reports on every database: [everyDatabase].
func probedDatabases(command bson.Raw) []string {
	name, err := command.LookupErr("filter", "name")
	if err != nil {
		return []string{everyDatabase}
	}

	if db, ok := name.StringValueOK(); ok {
		return []string{db}
	}

	doc, ok := name.DocumentOK()
	if !ok {
		return []string{everyDatabase}
	}

	in, ok := doc.Lookup("$in").ArrayOK()
	if !ok {
		return []string{everyDatabase}
	}

	values, err := in.Values()
	if err != nil {
		return []string{everyDatabase}
	}

	dbs := make([]string, 0, len(values))

	for _, value := range values {
		db, ok := value.StringValueOK()
		if !ok {
			return []string{everyDatabase}
		}

		dbs = append(dbs, db)
	}

	return dbs
}

// bulkWritePayload returns the namespaces of a client-level bulkWrite's nsInfo
// payload, in order, and the number of its operations.
func bulkWritePayload(command bson.Raw) ([]string, int) {
	var payload struct {
		Ops    []bson.Raw `bson:"ops"`
		NSInfo []struct {
			NS string `bson:"ns"`
		} `bson:"nsInfo"`
	}

	err := bson.Unmarshal(command, &payload)
	if err != nil {
		return []string{"undecodable bulkWrite: " + err.Error()}, 0
	}

	namespaces := make([]string, len(payload.NSInfo))
	for i, info := range payload.NSInfo {
		namespaces[i] = info.NS
	}

	return namespaces, len(payload.Ops)
}

// newScriptedClient returns a client on the driver's mock deployment, which
// answers with responses in order, and the record of every command sent to
// it. A command beyond the responses fails.
func newScriptedClient(t *testing.T, responses ...bson.D) (*mongo.Client, *wireCommands) {
	t.Helper()

	sent := &wireCommands{}
	opts := options.Client().SetMonitor(&event.CommandMonitor{Started: sent.started})
	require.NoError(t, xoptions.SetInternalClientOptions(opts, "deployment",
		drivertest.NewMockDeployment(responses...)))

	client, err := mongo.Connect(opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })

	return client, sent
}

// A scripted run must never wait on the retry loops: a response the script
// misses fails the test instead of hanging it.
func scriptedContext(t *testing.T, logs *bytes.Buffer) context.Context {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	t.Cleanup(cancel)

	logger := zerolog.New(logs)

	return logger.WithContext(ctx)
}

// repairLog is the namespace attributes of one fallback or repair log line.
type repairLog struct {
	NS       string `json:"ns"`
	TargetNS string `json:"targetNs"`
}

// repairLogs returns the namespace attributes of every logged line that
// carries a namespace, in order.
func repairLogs(t *testing.T, logs *bytes.Buffer) []repairLog {
	t.Helper()

	var lines []repairLog

	for line := range bytes.Lines(logs.Bytes()) {
		var entry repairLog
		require.NoError(t, json.Unmarshal(line, &entry))

		if entry.NS != "" || entry.TargetNS != "" {
			lines = append(lines, entry)
		}
	}

	return lines
}

// clientBulkWriteFailure is the target's answer to a client-level bulkWrite
// whose operation at index failed with code.
func clientBulkWriteFailure(index, code int32) bson.D {
	return bson.D{
		{"ok", 1},
		{"cursor", bson.D{
			{"id", int64(0)},
			{"ns", "admin.$cmd.bulkWrite"},
			{"firstBatch", bson.A{bson.D{
				{"ok", 0}, {"idx", index}, {"code", code}, {"errmsg", "scripted failure"}, {"n", int32(0)},
			}}},
		}},
		{"nErrors", int32(1)},
		{"nInserted", int32(0)},
		{"nMatched", int32(0)},
		{"nModified", int32(0)},
		{"nUpserted", int32(0)},
		{"nDeleted", int32(0)},
	}
}

// clientBulkWriteSuccess is the target's answer to a client-level bulkWrite
// that applied every operation.
func clientBulkWriteSuccess() bson.D {
	return bson.D{
		{"ok", 1},
		{"cursor", bson.D{
			{"id", int64(0)},
			{"ns", "admin.$cmd.bulkWrite"},
			{"firstBatch", bson.A{}},
		}},
		{"nErrors", int32(0)},
		{"nInserted", int32(0)},
		{"nMatched", int32(0)},
		{"nModified", int32(0)},
		{"nUpserted", int32(0)},
		{"nDeleted", int32(0)},
	}
}

// writeCommandFailure is the target's answer to a collection-level write
// command whose operation at index failed with code.
func writeCommandFailure(index, code int32) bson.D {
	return bson.D{
		{"ok", 1},
		{"n", int32(0)},
		{"writeErrors", bson.A{bson.D{
			{"index", index}, {"code", code}, {"errmsg", "scripted failure"},
		}}},
	}
}

// writeCommandSuccess is the answer to a write command that applied one
// operation.
func writeCommandSuccess() bson.D {
	return bson.D{{"ok", 1}, {"n", int32(1)}, {"nModified", int32(1)}}
}

// sourceFind is the source's answer to the repair's re-read of ns: the given
// documents, none when the document is gone.
func sourceFind(ns string, docs ...bson.D) bson.D {
	batch := make(bson.A, len(docs))
	for i, doc := range docs {
		batch[i] = doc
	}

	return bson.D{
		{"ok", 1},
		{"cursor", bson.D{{"id", int64(0)}, {"ns", ns}, {"firstBatch", batch}}},
	}
}

// chainResolver maps a to b and b to c, and src to dst. Under the chain a
// name resolved twice, or a source namespace taken from a target name, ends
// in a database the right answer never names.
func chainResolver(t *testing.T) sel.Resolver {
	t.Helper()

	resolver, err := sel.NewResolver(nil, nil, map[string]string{"a": "b", "b": "c", "src": "dst"})
	require.NoError(t, err)

	return resolver
}

func testInsert(id any) *InsertEvent {
	raw, err := bson.Marshal(bson.D{{"_id", id}})
	if err != nil {
		panic(err)
	}

	return &InsertEvent{DocumentKey: bson.D{{"_id", id}}, FullDocument: raw}
}

func testUpdate(id any) *UpdateEvent {
	return &UpdateEvent{
		DocumentKey:       bson.D{{"_id", id}},
		UpdateDescription: UpdateDescription{UpdatedFields: bson.D{{"arr.0.x", 1}}},
	}
}

// testUpdateWithFollowUps is an update the writers split into three models:
// the truncation, and one follow-up each for the conflicting set and unset.
func testUpdateWithFollowUps(id any) *UpdateEvent {
	return &UpdateEvent{
		DocumentKey: bson.D{{"_id", id}},
		UpdateDescription: UpdateDescription{
			TruncatedArrays: []struct {
				Field   string `bson:"field"`
				NewSize int32  `bson:"newSize"`
			}{{Field: "arr", NewSize: 4}},
			UpdatedFields: bson.D{{"arr.0", 1}},
			RemovedFields: []string{"arr.1.x"},
		},
	}
}

func testDelete(id any) *DeleteEvent {
	return &DeleteEvent{DocumentKey: bson.D{{"_id", id}}}
}

func testReplace(t *testing.T, id any) *ReplaceEvent {
	t.Helper()

	raw, err := bson.Marshal(bson.D{{"_id", id}})
	require.NoError(t, err)

	return &ReplaceEvent{DocumentKey: raw, FullDocument: raw}
}

func namespace(db, coll string) catalog.Namespace {
	return catalog.Namespace{Database: db, Collection: coll}
}

// requireAligned fails unless the client writer holds exactly one source
// namespace per model, each model addressing the resolved target database of
// the source namespace at its index.
func requireAligned(t *testing.T, cbw *clientBulkWrite, want ...catalog.Namespace) {
	t.Helper()

	require.Equal(t, want, slices.Clone(cbw.sources))
	require.Len(t, cbw.writes, len(want))

	for i, source := range want {
		assert.Equal(t, cbw.resolver.Target(source.Database), cbw.writes[i].Database, "model %d database", i)
		assert.Equal(t, source.Collection, cbw.writes[i].Collection, "model %d collection", i)
	}
}

// Every model the client writer builds addresses the resolved target
// database, and its source namespace is kept at the same index, including the
// follow-up models of one update.
func TestClientBulkWrite_KeepsSourceNamespacePerModel(t *testing.T) {
	t.Parallel()

	t.Run("mapped", func(t *testing.T) {
		t.Parallel()

		cbw := newClientBulkWriter(2, false, nil, chainResolver(t))

		cbw.Insert(namespace("a", "i"), testInsert(1))
		cbw.Update(namespace("b", "u"), testUpdateWithFollowUps(2))
		cbw.Delete(namespace("other", "d"), testDelete(3))
		cbw.Replace(namespace("src", "r"), testReplace(t, 4))
		cbw.Update(namespace("a", "p"), testUpdate(5))

		requireAligned(t, cbw,
			namespace("a", "i"),
			namespace("b", "u"), namespace("b", "u"), namespace("b", "u"),
			namespace("other", "d"),
			namespace("src", "r"),
			namespace("a", "p"),
		)

		targets := make([]string, len(cbw.writes))
		for i, write := range cbw.writes {
			targets[i] = write.Database + "." + write.Collection
		}

		// One hop: source b is written to c, never to its own name, and source
		// a is written to b, never on to c.
		assert.Equal(t, []string{"b.i", "c.u", "c.u", "c.u", "other.d", "dst.r", "b.p"}, targets)
	})

	t.Run("no mapping", func(t *testing.T) {
		t.Parallel()

		cbw := newClientBulkWriter(2, false, nil, sel.Resolver{})

		cbw.Insert(namespace("a", "i"), testInsert(1))
		cbw.Update(namespace("b", "u"), testUpdateWithFollowUps(2))
		cbw.Delete(namespace("dst", "d"), testDelete(3))

		requireAligned(t, cbw,
			namespace("a", "i"),
			namespace("b", "u"), namespace("b", "u"), namespace("b", "u"),
			namespace("dst", "d"),
		)

		for i, write := range cbw.writes {
			assert.Equal(t, cbw.sources[i].Database, write.Database, "model %d", i)
		}
	})

	// The source namespace keeps what the catalog knows about the
	// collection, not only its name.
	t.Run("sharded namespace", func(t *testing.T) {
		t.Parallel()

		cbw := newClientBulkWriter(2, false, nil, chainResolver(t))
		ns := catalog.Namespace{
			Database: "a", Collection: "s", Sharded: true, ShardKey: bson.D{{"k", 1}},
		}

		cbw.Insert(ns, testInsert(1))

		requireAligned(t, cbw, ns)
	})
}

// A successful Do clears the source namespaces with the models, so the next
// bulk built on the same writer starts aligned at index 0.
func TestClientBulkWrite_DoResetsSourceNamespaces(t *testing.T) {
	t.Parallel()

	target, sent := newScriptedClient(t, clientBulkWriteSuccess(), clientBulkWriteSuccess())
	cbw := newClientBulkWriter(8, false, nil, chainResolver(t))
	ctx := scriptedContext(t, &bytes.Buffer{})

	cbw.Insert(namespace("a", "i"), testInsert(1))
	cbw.Update(namespace("b", "u"), testUpdateWithFollowUps(2))

	size, err := cbw.Do(ctx, target)
	require.NoError(t, err)
	require.Equal(t, 4, size)

	require.True(t, cbw.Empty())
	require.Empty(t, cbw.sources)
	require.Empty(t, cbw.writes)
	// The cleared elements hold nothing of the previous bulk.
	for i, stale := range cbw.sources[:4] {
		assert.Equal(t, catalog.Namespace{}, stale, "stale source namespace %d", i)
	}

	cbw.Delete(namespace("src", "d"), testDelete(3))
	requireAligned(t, cbw, namespace("src", "d"))

	size, err = cbw.Do(ctx, target)
	require.NoError(t, err)
	require.Equal(t, 1, size)

	assert.Equal(t, []wireCommand{
		{Name: "bulkWrite", Database: "admin", Namespaces: []string{"b.i", "c.u"}, Ops: 4},
		{Name: "bulkWrite", Database: "admin", Namespaces: []string{"dst.d"}, Ops: 1},
	}, sent.all())
}

// The repair of a failed update re-reads the failed operation's own source
// namespace and writes the target collection its model names, in a bulk
// whose neighbors come from other namespaces.
func TestClientBulkWrite_RepairUsesTheFailedOperationsSourceNamespace(t *testing.T) {
	t.Parallel()

	doc := bson.D{{"_id", 7}, {"from", "source b.k"}}

	for _, tt := range []struct {
		name string
		// found is what the source re-read returns.
		found      []bson.D
		wantRepair string
	}{
		{name: "source document present", found: []bson.D{doc}, wantRepair: "update"},
		{name: "source document missing", wantRepair: "delete"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			target, targetSent := newScriptedClient(t,
				clientBulkWriteFailure(3, errCodePathNotViable),
				writeCommandSuccess(),
				clientBulkWriteSuccess(),
			)
			source, sourceSent := newScriptedClient(t, sourceFind("b.k", tt.found...))

			var logs bytes.Buffer

			cbw := newClientBulkWriter(8, false, source, chainResolver(t))

			// The update in front emits follow-up models, so the failed
			// operation's index is not its position among the events.
			cbw.Update(namespace("a", "k"), testUpdateWithFollowUps(1)) // models 0, 1, 2
			cbw.Update(namespace("b", "k"), testUpdate(7))              // model 3, fails
			cbw.Insert(namespace("a", "k"), testInsert(2))              // model 4
			cbw.Delete(namespace("src", "k"), testDelete(9))            // model 5

			size, err := cbw.Do(scriptedContext(t, &logs), target)
			require.NoError(t, err)
			require.Equal(t, 6, size)

			// Source b.k is neither its neighbors' namespace a.k, nor the
			// name its model addresses on the target, c.k.
			assert.Equal(t, []wireCommand{
				{Name: "find", Database: "b", Namespaces: []string{"b.k"}},
			}, sourceSent.all())
			assert.Equal(t, []wireCommand{
				{Name: "bulkWrite", Database: "admin", Namespaces: []string{"b.k", "c.k", "dst.k"}, Ops: 6},
				{Name: tt.wantRepair, Database: "c", Namespaces: []string{"c.k"}},
				{Name: "bulkWrite", Database: "admin", Namespaces: []string{"b.k", "dst.k"}, Ops: 2},
			}, targetSent.all())
			assert.Equal(t, []repairLog{{NS: "b.k", TargetNS: "c.k"}}, repairLogs(t, &logs))
			require.Empty(t, cbw.sources)
		})
	}
}

// Each fallback retries the operations after the failed one. The source
// namespaces are cut with the models at every retry, so a later failure is
// still repaired from its own source namespace.
func TestClientBulkWrite_SuffixRetriesKeepSourceNamespacesAligned(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name     string
		resolver func(*testing.T) sel.Resolver
		// want is the database each source database is written to.
		want map[string]string
	}{
		{
			name:     "mapped",
			resolver: chainResolver,
			want:     map[string]string{"a": "b", "b": "c", "src": "dst"},
		},
		{
			name:     "no mapping",
			resolver: func(*testing.T) sel.Resolver { return sel.Resolver{} },
			want:     map[string]string{"a": "a", "b": "b", "src": "src"},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			target, targetSent := newScriptedClient(t,
				clientBulkWriteFailure(3, 11000),                  // model 3 of 8: duplicate key
				writeCommandSuccess(),                             // delete before insert
				writeCommandSuccess(),                             // insert after delete
				clientBulkWriteFailure(1, errCodePathNotViable),   // model 1 of the 4 left
				writeCommandSuccess(),                             // replace from the source
				clientBulkWriteFailure(0, errCodeNonExistentPath), // model 0 of the 2 left
				writeCommandSuccess(),                             // delete, the source document is gone
				clientBulkWriteSuccess(),                          // the last model
			)
			source, sourceSent := newScriptedClient(t,
				sourceFind("a.p", bson.D{{"_id", 5}, {"from", "source a.p"}}),
				sourceFind("b.q"),
			)

			var logs bytes.Buffer

			cbw := newClientBulkWriter(8, false, source, tt.resolver(t))

			cbw.Update(namespace("a", "u"), testUpdateWithFollowUps(1)) // models 0, 1, 2
			cbw.Insert(namespace("b", "i"), testInsert(2))              // model 3: duplicate key
			cbw.Insert(namespace("src", "n"), testInsert(3))            // model 4
			cbw.Update(namespace("a", "p"), testUpdate(5))              // model 5: PathNotViable
			cbw.Update(namespace("b", "q"), testUpdate(6))              // model 6: NonExistentPath
			cbw.Delete(namespace("src", "n"), testDelete(3))            // model 7

			size, err := cbw.Do(scriptedContext(t, &logs), target)
			require.NoError(t, err)
			require.Equal(t, 8, size)

			// An uncut slice would name a.u for the second failure and a slice
			// cut once would name src.n for the third.
			assert.Equal(t, []wireCommand{
				{Name: "find", Database: "a", Namespaces: []string{"a.p"}},
				{Name: "find", Database: "b", Namespaces: []string{"b.q"}},
			}, sourceSent.all())

			a, b, src := tt.want["a"], tt.want["b"], tt.want["src"]
			assert.Equal(t, []wireCommand{
				{
					Name: "bulkWrite", Database: "admin", Ops: 8,
					Namespaces: []string{a + ".u", b + ".i", src + ".n", a + ".p", b + ".q"},
				},
				{Name: "delete", Database: b, Namespaces: []string{b + ".i"}},
				{Name: "insert", Database: b, Namespaces: []string{b + ".i"}},
				{
					Name: "bulkWrite", Database: "admin", Ops: 4,
					Namespaces: []string{src + ".n", a + ".p", b + ".q"},
				},
				{Name: "update", Database: a, Namespaces: []string{a + ".p"}},
				{Name: "bulkWrite", Database: "admin", Ops: 2, Namespaces: []string{b + ".q", src + ".n"}},
				{Name: "delete", Database: b, Namespaces: []string{b + ".q"}},
				{Name: "bulkWrite", Database: "admin", Ops: 1, Namespaces: []string{src + ".n"}},
			}, targetSent.all())

			wantLogs := []repairLog{{NS: "b.i"}, {NS: "a.p"}, {NS: "b.q"}}
			if a != "a" {
				wantLogs = []repairLog{
					{NS: "b.i", TargetNS: "c.i"}, {NS: "a.p", TargetNS: "b.p"}, {NS: "b.q", TargetNS: "c.q"},
				}
			}

			assert.Equal(t, wantLogs, repairLogs(t, &logs))
			require.True(t, cbw.Empty())
			require.Empty(t, cbw.sources)
		})
	}
}

// The collection writer groups by source namespace and resolves only the
// collection it writes: both fallbacks and their suffix retries write the
// resolved database, and the repair re-reads the source namespace.
func TestCollectionBulkWrite_RepairUsesTheSourceNamespace(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name     string
		resolver func(*testing.T) sel.Resolver
		wantDB   string
		wantLogs []repairLog
	}{
		{
			name:     "mapped",
			resolver: chainResolver,
			wantDB:   "c",
			wantLogs: []repairLog{
				{NS: "b.k", TargetNS: "c.k"}, {NS: "b.k", TargetNS: "c.k"}, {NS: "b.k", TargetNS: "c.k"},
			},
		},
		{
			name:     "no mapping",
			resolver: func(*testing.T) sel.Resolver { return sel.Resolver{} },
			wantDB:   "b",
			wantLogs: []repairLog{{NS: "b.k"}, {NS: "b.k"}, {NS: "b.k"}},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// The mock answers one command at a time, so the bulk holds one
			// namespace: the writer applies namespaces concurrently. The live
			// test covers a bulk of several namespaces.
			target, targetSent := newScriptedClient(t,
				writeCommandFailure(0, 11000),                  // model 0 of 5: duplicate key
				writeCommandSuccess(),                          // delete before insert
				writeCommandSuccess(),                          // insert after delete
				writeCommandFailure(1, errCodePathNotViable),   // model 1 of the 4 left
				writeCommandSuccess(),                          // replace from the source
				writeCommandFailure(0, errCodeNonExistentPath), // model 0 of the 2 left
				writeCommandSuccess(),                          // delete, the source document is gone
				writeCommandSuccess(),                          // the last model
			)
			source, sourceSent := newScriptedClient(t,
				sourceFind("b.k", bson.D{{"_id", 5}, {"from", "source b.k"}}),
				sourceFind("b.k"),
			)

			var logs bytes.Buffer

			cbw := newCollectionBulkWriter(8, false, source, tt.resolver(t))
			ns := namespace("b", "k")

			cbw.Insert(ns, testInsert(2)) // model 0: duplicate key
			cbw.Insert(ns, testInsert(3)) // model 1
			cbw.Update(ns, testUpdate(5)) // model 2: PathNotViable
			cbw.Update(ns, testUpdate(6)) // model 3: NonExistentPath
			cbw.Insert(ns, testInsert(7)) // model 4

			// The writer keys its groups by source namespace.
			require.Equal(t, []string{"b.k"}, slices.Collect(maps.Keys(cbw.writes)))

			size, err := cbw.Do(scriptedContext(t, &logs), target)
			require.NoError(t, err)
			require.Equal(t, 5, size)

			// Under the mapping the resolved name c.k is never read on the
			// source: source database c is another database.
			assert.Equal(t, []wireCommand{
				{Name: "find", Database: "b", Namespaces: []string{"b.k"}},
				{Name: "find", Database: "b", Namespaces: []string{"b.k"}},
			}, sourceSent.all())

			wantNS := []string{tt.wantDB + ".k"}
			want := make([]wireCommand, 0, 8)
			for _, name := range []string{
				"update", "delete", "insert", "update", "update", "update", "delete", "update",
			} {
				want = append(want, wireCommand{Name: name, Database: tt.wantDB, Namespaces: wantNS})
			}

			assert.Equal(t, want, targetSent.all())
			assert.Equal(t, tt.wantLogs, repairLogs(t, &logs))
			require.True(t, cbw.Empty())
			require.Empty(t, cbw.writes)
		})
	}
}

// The resolver given to the pool reaches every bulk writer its workers
// build, for both writer kinds.
func TestWorkerPool_BulkWritersResolveTheTargetDatabase(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name           string
		collectionBulk bool
	}{
		{"client bulk", false},
		{"collection bulk", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			opts := &Options{NumWorkers: 2}
			opts.applyDefaults()

			// The pool outlives t.Context, which ends before cleanup runs.
			pool := newWorkerPool(context.Background(), opts, nil, nil, chainResolver(t), tt.collectionBulk, false)
			t.Cleanup(func() { require.NoError(t, pool.Stop(context.Background())) })

			require.Len(t, pool.workers, 2)

			for _, w := range pool.workers {
				// The factory builds a fresh writer after every sealed bulk.
				for range 2 {
					switch bw := w.newBulkWriter().(type) {
					case *clientBulkWrite:
						require.False(t, tt.collectionBulk)
						bw.Insert(namespace("src", "c"), testInsert(1))
						requireAligned(t, bw, namespace("src", "c"))
						assert.Equal(t, "dst", bw.writes[0].Database)
					case *collectionBulkWrite:
						require.True(t, tt.collectionBulk)
						assert.Equal(t, "dst", bw.resolver.Target("src"))
						assert.Equal(t, "b", bw.resolver.Target("a"))
					default:
						require.Failf(t, "unexpected writer", "%T", bw)
					}
				}
			}
		})
	}
}

// The control of every "no command addressed the decoy" assertion: a command
// sent to admin, or to another database, that names a collection of the
// decoy in its payload is found to address it.
func TestAddressingFindsCommandsNamingTheDatabase(t *testing.T) {
	t.Parallel()

	marshal := func(doc bson.D) bson.Raw {
		raw, err := bson.Marshal(doc)
		require.NoError(t, err)

		return raw
	}

	for _, tt := range []struct {
		name    string
		db      string
		command bson.D
	}{
		{
			name:    "shardCollection",
			db:      "admin",
			command: bson.D{{"shardCollection", "decoy.c"}, {"key", bson.D{{"_id", 1}}}},
		},
		{
			name:    "renameCollection",
			db:      "admin",
			command: bson.D{{"renameCollection", "other.c"}, {"to", "decoy.c"}},
		},
		{
			name:    "listDatabases",
			db:      "admin",
			command: bson.D{{"listDatabases", 1}, {"filter", bson.D{{"name", bson.D{{"$in", bson.A{"decoy"}}}}}}},
		},
		{
			name:    "sent to the database",
			db:      "decoy",
			command: bson.D{{"listCollections", 1}, {"filter", bson.D{{"name", bson.D{{"$in", bson.A{"c", "d"}}}}}}},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var w wireCommands

			w.started(t.Context(), &event.CommandStartedEvent{
				CommandName: tt.command[0].Key, DatabaseName: tt.db, Command: marshal(tt.command),
			})
			w.started(t.Context(), &event.CommandStartedEvent{
				CommandName: "shardCollection", DatabaseName: "admin",
				Command: marshal(bson.D{{"shardCollection", "decoyed.c"}}),
			})

			found := addressing(w.all(), "decoy")
			require.Len(t, found, 1, "%v", w.all())
			assert.Equal(t, tt.command[0].Key, found[0].Name)
		})
	}

	// A listCollections names what its filter asks for.
	var w wireCommands

	w.started(t.Context(), &event.CommandStartedEvent{
		CommandName: "listCollections", DatabaseName: "b",
		Command: marshal(bson.D{
			{"listCollections", 1},
			{"filter", bson.D{{"name", bson.D{{"$in", bson.A{"orders", "archive"}}}}}},
		}),
	})
	assert.Equal(t, []wireCommand{{Name: "listCollections", Database: "b", Namespaces: []string{"b.orders", "b.archive"}}},
		w.all())
}
