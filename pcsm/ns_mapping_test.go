package pcsm //nolint:testpackage // Verifies checkpoint decoding and the pipeline a refused restore leaves.

import (
	"context"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/drivertest"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/xoptions"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
)

// mappingStopTimeout bounds the join of a run a refused restore must not
// have launched.
const mappingStopTimeout = 10 * time.Second

// silentClient returns a client on the driver's mock deployment, which
// answers no command, and the count of the commands sent to it. A run
// launched on it by mistake fails instead of dereferencing a nil client.
func silentClient(t *testing.T) (*mongo.Client, *atomic.Int32) {
	t.Helper()

	sent := &atomic.Int32{}
	opts := options.Client().SetMonitor(&event.CommandMonitor{
		Started: func(context.Context, *event.CommandStartedEvent) { sent.Add(1) },
	})
	require.NoError(t, xoptions.SetInternalClientOptions(opts, "deployment", drivertest.NewMockDeployment()))
	client, err := mongo.Connect(opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })

	return client, sent
}

// storedCatalog returns a catalog checkpoint document: one collection in
// each of populated, the source databases, and records as its
// targetDatabases field, which is left out when records is nil.
func storedCatalog(records any, populated ...string) bson.D {
	entries := make(bson.D, len(populated))
	for i, db := range populated {
		entries[i] = bson.E{Key: db, Value: bson.D{{"collections", bson.D{{"orders", bson.D{}}}}}}
	}

	doc := bson.D{{"catalog", entries}}
	if records != nil {
		doc = append(doc, bson.E{Key: "targetDatabases", Value: records})
	}

	return doc
}

// checkpointDocument returns the checkpoint of a run in state with the given
// fields.
func checkpointDocument(t *testing.T, state State, fields ...bson.E) []byte {
	t.Helper()

	data, err := bson.Marshal(append(bson.D{{"nsCollisionResolution", "failDbs"}, {"state", state}}, fields...))
	require.NoError(t, err)

	return data
}

// requireRecoverRefused restores the checkpoint of a running run with the
// given fields into a pipeline that holds a failed earlier run. Recover must
// return wantErr and leave that pipeline as it was: its state, components,
// error and settings, with no run launched and no command sent to either
// cluster. A restore that went through would launch the run. It returns the
// error.
func requireRecoverRefused(t *testing.T, wantErr string, fields ...bson.E) error {
	t.Helper()

	source, sourceSent := silentClient(t)
	target, targetSent := silentClient(t)
	cln := &mockCloner{}
	rpl := &mockReplicator{}
	oldErr := errors.New("previous run error")

	p := New(t.Context(), source, target, mdb.ServerVersion{}, false, false)
	p.state = StateFailed
	p.clone = cln
	p.repl = rpl
	p.err = oldErr
	p.settings = runSettings{nsCollisionResolution: catalog.CollisionDropCollections}
	var stateChanges atomic.Int32
	p.SetOnStateChanged(func(State) { stateChanges.Add(1) })
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), mappingStopTimeout)
		defer cancel()
		assert.NoError(t, p.Stop(ctx))
	})

	err := p.Recover(t.Context(), checkpointDocument(t, StateRunning, fields...))

	require.ErrorContains(t, err, wantErr)
	assert.Equal(t, State(StateFailed), p.state)
	assert.Same(t, cln, p.clone)
	assert.Same(t, rpl, p.repl)
	assert.Same(t, oldErr, p.err)
	assert.Nil(t, p.catalog)
	assert.Equal(t, catalog.CollisionDropCollections, p.settings.nsCollisionResolution)
	assert.Nil(t, p.settings.resolver.Mapping())
	assert.Nil(t, p.runExec, "a run was admitted")
	assert.Nil(t, p.runDone, "a run was launched")
	assert.Zero(t, stateChanges.Load(), "a state change was published")
	assert.Zero(t, sourceSent.Load(), "the source received a command")
	assert.Zero(t, targetSent.Load(), "the target received a command")

	return err
}

// requireSameMappingAndRecords requires two checkpoints to hold the same
// namespace mapping, byte for byte, the same target database records and
// collections in the same source databases.
func requireSameMappingAndRecords(t *testing.T, want, got []byte) {
	t.Helper()

	type stored struct {
		Catalog struct {
			Catalog map[string]struct {
				Collections map[string]bson.Raw `bson:"collections"`
			} `bson:"catalog"`
			TargetDatabases map[string]string `bson:"targetDatabases"`
		} `bson:"catalog"`
	}

	summary := func(data []byte) (map[string]string, map[string][]string) {
		var cp stored
		require.NoError(t, bson.Unmarshal(data, &cp))

		records := map[string]string{}
		maps.Copy(records, cp.Catalog.TargetDatabases)

		collections := map[string][]string{}
		for db, entry := range cp.Catalog.Catalog {
			collections[db] = slices.Sorted(maps.Keys(entry.Collections))
		}

		return records, collections
	}

	assert.Equal(t, bson.Raw(want).Lookup("nsMapping"), bson.Raw(got).Lookup("nsMapping"))

	wantRecords, wantCollections := summary(want)
	gotRecords, gotCollections := summary(got)
	assert.Equal(t, wantRecords, gotRecords)
	assert.Equal(t, wantCollections, gotCollections)
}

// requireRecovered restores the checkpoint of a paused run with the given
// fields into a new pipeline and returns it.
func requireRecovered(t *testing.T, fields ...bson.E) *PCSM {
	t.Helper()

	p := New(t.Context(), nil, nil, mdb.ServerVersion{}, false, false)
	require.NoError(t, p.Recover(t.Context(), checkpointDocument(t, StatePaused, fields...)))
	require.Equal(t, State(StatePaused), p.state)

	return p
}

// A mapping that breaks a start check is refused before the start checkpoint
// exists: nothing is saved and the pipeline stays idle.
func TestStartRefusesNamespaceMappingBeforeSaving(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name    string
		opts    StartOptions
		wantErr string
	}{
		{
			"reserved target",
			StartOptions{NamespaceMapping: map[string]string{"a": "admin"}},
			`invalid namespace mapping: target database "admin" of source database "a": name is reserved`,
		},
		{
			"two sources of one target",
			StartOptions{NamespaceMapping: map[string]string{"a": "x", "b": "x"}},
			`invalid namespace mapping: source databases "a" and "b" resolve to the same target database "x"`,
		},
		{
			"source not selected",
			StartOptions{IncludeNamespaces: []string{"other.*"}, NamespaceMapping: map[string]string{"a": "b"}},
			`invalid namespace mapping: source database "a" is not selected by the namespace filter`,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			for _, withSaver := range []bool{true, false} {
				saves := 0
				p := New(t.Context(), nil, nil, mdb.ServerVersion{}, false, false)
				if withSaver {
					p.SetTransitionSaver(func(context.Context, []byte, func(bool) error) error {
						saves++

						return nil
					})
				}

				err := p.Start(t.Context(), &tt.opts)

				require.ErrorContains(t, err, tt.wantErr)
				assert.Zero(t, saves, "the transition saver was called")
				assert.Equal(t, State(StateIdle), p.Status(t.Context()).State)
				assert.False(t, p.startPending)
				assert.Nil(t, p.catalog)
				assert.Nil(t, p.runExec, "a run was admitted")
				assert.Nil(t, p.runDone, "a run was launched")

				data, err := p.Checkpoint(t.Context())
				require.NoError(t, err)
				assert.Nil(t, data, "an idle pipeline has no checkpoint")
			}
		})
	}
}

func TestStartStoresNamespaceMapping(t *testing.T) {
	t.Parallel()

	t.Run("mapping", func(t *testing.T) {
		t.Parallel()

		mapping := map[string]string{"b": "y", "a": "x", "same": "same"}
		stored, err := startCheckpoint(t, &StartOptions{NamespaceMapping: mapping}).LookupErr("nsMapping")
		require.NoError(t, err, "the start checkpoint holds no mapping")

		want, err := bson.Marshal(bson.D{{"a", "x"}, {"b", "y"}, {"same", "same"}})
		require.NoError(t, err)
		require.Equal(t, bson.TypeEmbeddedDocument, stored.Type)
		requireSameBSON(t, want, stored.Value)
		assert.Equal(t, map[string]string{"b": "y", "a": "x", "same": "same"}, mapping, "the caller's map changed")
	})

	for name, opts := range map[string]*StartOptions{
		"nil options":   nil,
		"no mapping":    {},
		"empty mapping": {NamespaceMapping: map[string]string{}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			_, err := startCheckpoint(t, opts).LookupErr("nsMapping")
			require.ErrorIs(t, err, bsoncore.ErrElementNotFound, "a run without a mapping stores none")
		})
	}
}

// The settings never share the caller's map: the writer may install the run
// after the caller has stopped waiting and reused it.
func TestRunSettingsCopyNamespaceMapping(t *testing.T) {
	t.Parallel()

	mapping := map[string]string{"a": "b"}
	settings, err := newRunSettings(&StartOptions{NamespaceMapping: mapping})
	require.NoError(t, err)

	mapping["a"] = "changed"
	mapping["c"] = "d"
	assert.Equal(t, map[string]string{"a": "b"}, settings.resolver.Mapping())

	settings.resolver.Mapping()["a"] = "changed"
	assert.Equal(t, "b", settings.resolver.Target("a"))
	assert.Equal(t, map[string]string{"a": "b"}, settings.resolver.Mapping())
}

// A restored run keeps its mapping: its components resolve by it, its status
// shows a copy of it and its next checkpoint carries it on.
func TestRecoverKeepsNamespaceMapping(t *testing.T) {
	t.Parallel()

	stored := bson.E{Key: "nsMapping", Value: bson.D{{"a", "b"}, {"same", "same"}}}
	records := bson.E{Key: "catalog", Value: storedCatalog(bson.D{{"b", "a"}}, "a")}
	want := map[string]string{"a": "b", "same": "same"}

	p := requireRecovered(t, stored, records)
	assert.Equal(t, want, p.settings.resolver.Mapping())
	assert.True(t, p.catalog.IsDatabaseRecorded("a"), "the restored catalog does not resolve by the mapping")

	got, err := p.Checkpoint(t.Context())
	require.NoError(t, err)
	requireSameMappingAndRecords(t, checkpointDocument(t, StatePaused, stored, records), got)

	// A failed run's status is complete before the source is queried.
	failed := New(t.Context(), nil, nil, mdb.ServerVersion{}, false, false)
	require.NoError(t, failed.Recover(t.Context(),
		checkpointDocument(t, StateFailed, stored, records, bson.E{Key: "error", Value: "boom"})))

	status := failed.Status(t.Context())
	assert.Equal(t, want, status.NamespaceMapping)
	status.NamespaceMapping["a"] = "changed"
	assert.Equal(t, want, failed.Status(t.Context()).NamespaceMapping, "the status shares the run's mapping")
}

// A checkpoint without the field is one of a run without a mapping, as
// every checkpoint written before the mapping existed is.
func TestRecoverWithoutNamespaceMapping(t *testing.T) {
	t.Parallel()

	for name, fields := range map[string][]bson.E{
		"absent":         nil,
		"empty document": {{Key: "nsMapping", Value: bson.D{}}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			p := requireRecovered(t, fields...)
			assert.Nil(t, p.settings.resolver.Mapping())
			assert.Equal(t, "a", p.settings.resolver.Target("a"))

			data, err := p.Checkpoint(t.Context())
			require.NoError(t, err)
			_, err = bson.Raw(data).LookupErr("nsMapping")
			require.ErrorIs(t, err, bsoncore.ErrElementNotFound)

			failed := New(t.Context(), nil, nil, mdb.ServerVersion{}, false, false)
			require.NoError(t, failed.Recover(t.Context(),
				checkpointDocument(t, StateFailed, append(fields, bson.E{Key: "error", Value: "boom"})...)))
			assert.Nil(t, failed.Status(t.Context()).NamespaceMapping)
		})
	}
}

// A stored mapping that cannot be read as written, or is unsafe to route by,
// refuses the restore: the run must never go on without its mapping.
func TestRecoverRefusesNamespaceMapping(t *testing.T) {
	t.Parallel()

	const (
		notDocument = "recover namespace mapping: not a document"
		notString   = `recover namespace mapping: entry "a" is not a string`
		repeated    = `recover namespace mapping: entry "a" is repeated`
	)

	for _, tt := range []struct {
		name    string
		stored  any
		wantErr string
	}{
		{"null", nil, notDocument},
		{"string", "x", notDocument},
		{"array", bson.A{"a", "b"}, notDocument},
		{"binary", bson.Binary{Data: []byte("a=b")}, notDocument},
		{"binary value", bson.D{{"a", bson.Binary{Data: []byte("b")}}}, notString},
		{"symbol value", bson.D{{"a", bson.Symbol("b")}}, notString},
		{"null value", bson.D{{"a", nil}}, notString},
		{"number value", bson.D{{"a", int32(1)}}, notString},
		{"document value", bson.D{{"a", bson.D{{"b", "c"}}}}, notString},
		{"string after a sound entry", bson.D{{"x", "y"}, {"a", bson.Binary{Data: []byte("b")}}}, notString},
		{"source stored twice", bson.D{{"a", "b"}, {"a", "c"}}, repeated},
		{"source stored twice with one target", bson.D{{"a", "b"}, {"a", "b"}}, repeated},
		{"source stored twice around a sound entry", bson.D{{"a", "b"}, {"x", "y"}, {"a", "c"}}, repeated},
		{
			"target with a dot",
			bson.D{{"a", "x.y"}},
			`recover: invalid stored namespace mapping: target database "x.y" of source database "a": ` +
				`name contains forbidden character '.'`,
		},
		{
			"reserved target",
			bson.D{{"a", "admin"}},
			`recover: invalid stored namespace mapping: target database "admin" of source database "a": ` +
				`name is reserved`,
		},
		{
			"empty target",
			bson.D{{"a", ""}},
			`recover: invalid stored namespace mapping: target database "" of source database "a": name is empty`,
		},
		{
			"two sources of one target",
			bson.D{{"a", "x"}, {"b", "x"}},
			`recover: invalid stored namespace mapping: source databases "a" and "b" resolve to the same ` +
				`target database "x"`,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := requireRecoverRefused(t, tt.wantErr, bson.E{Key: "nsMapping", Value: tt.stored})
			assert.EqualError(t, err, tt.wantErr)
		})
	}
}

// requireFieldCount requires doc to hold key count times at its top level: a
// repeated field must reach the decoder as it was stored.
func requireFieldCount(t *testing.T, doc bson.Raw, key string, count int) {
	t.Helper()

	elems, err := doc.Elements()
	require.NoError(t, err)

	found := 0
	for _, elem := range elems {
		if elem.Key() == key {
			found++
		}
	}

	require.Equal(t, count, found, "field %q", key)
}

// A document can hold a key twice, and a decoder keeps one of the two values.
// A checkpoint that stores the mapping, the catalog, the target database
// records or one of their entries twice is refused: the restored run would be
// routed by whichever value came last. No writer stores such a checkpoint.
func TestRecoverRefusesRepeatedRoutingState(t *testing.T) {
	t.Parallel()

	mapped := bson.E{Key: "nsMapping", Value: bson.D{{"a", "b"}}}
	recorded := bson.E{Key: "catalog", Value: storedCatalog(bson.D{{"b", "a"}}, "a")}
	// twice returns a catalog checkpoint document that holds its records
	// twice.
	twice := func(first, second bson.D) bson.D {
		return append(storedCatalog(first, "a"), bson.E{Key: "targetDatabases", Value: second})
	}

	for _, tt := range []struct {
		name   string
		fields []bson.E
		// repeated is the field stored twice, in the checkpoint or, with
		// inCatalog, in its catalog document. It is empty when an entry is.
		repeated  string
		inCatalog bool
		// wantErr is the whole error, or with inCatalog the part the catalog
		// checkpoint's decoder returned.
		wantErr string
	}{
		{
			name:     "mapping twice, the second empty",
			fields:   []bson.E{mapped, {Key: "nsMapping", Value: bson.D{}}, recorded},
			repeated: "nsMapping",
			wantErr:  `recover: field "nsMapping" is repeated`,
		},
		{
			name:     "mapping twice, the first empty",
			fields:   []bson.E{{Key: "nsMapping", Value: bson.D{}}, mapped, recorded},
			repeated: "nsMapping",
			wantErr:  `recover: field "nsMapping" is repeated`,
		},
		{
			name:     "mapping twice, the same",
			fields:   []bson.E{mapped, recorded, mapped},
			repeated: "nsMapping",
			wantErr:  `recover: field "nsMapping" is repeated`,
		},
		{
			name:     "mapping twice, the second another",
			fields:   []bson.E{mapped, {Key: "nsMapping", Value: bson.D{{"a", "c"}}}},
			repeated: "nsMapping",
			wantErr:  `recover: field "nsMapping" is repeated`,
		},
		{
			name:     "mapping twice, neither a document",
			fields:   []bson.E{{Key: "nsMapping", Value: nil}, {Key: "nsMapping", Value: "x"}},
			repeated: "nsMapping",
			wantErr:  `recover: field "nsMapping" is repeated`,
		},
		{
			name:     "catalog twice, the second without records",
			fields:   []bson.E{mapped, recorded, {Key: "catalog", Value: storedCatalog(nil)}},
			repeated: "catalog",
			wantErr:  `recover: field "catalog" is repeated`,
		},
		{
			name:     "catalog twice, the same",
			fields:   []bson.E{mapped, recorded, recorded},
			repeated: "catalog",
			wantErr:  `recover: field "catalog" is repeated`,
		},
		{
			name: "catalog twice, no mapping",
			fields: []bson.E{
				{Key: "catalog", Value: storedCatalog(bson.D{{"a", "a"}}, "a")},
				{Key: "catalog", Value: storedCatalog(nil, "b")},
			},
			repeated: "catalog",
			wantErr:  `recover: field "catalog" is repeated`,
		},
		{
			name:     "catalog twice, the second unreadable",
			fields:   []bson.E{mapped, recorded, {Key: "catalog", Value: "x"}},
			repeated: "catalog",
			wantErr:  `recover: field "catalog" is repeated`,
		},
		{
			name:     "mapping and catalog twice",
			fields:   []bson.E{mapped, recorded, recorded, mapped},
			repeated: "catalog",
			wantErr:  `recover: field "catalog" is repeated`,
		},
		{
			name:      "records twice, the second empty",
			fields:    []bson.E{mapped, {Key: "catalog", Value: twice(bson.D{{"b", "a"}}, bson.D{})}},
			repeated:  "targetDatabases",
			inCatalog: true,
			wantErr:   `catalog checkpoint: field "targetDatabases" is repeated`,
		},
		{
			name:      "records twice, the same",
			fields:    []bson.E{mapped, {Key: "catalog", Value: twice(bson.D{{"b", "a"}}, bson.D{{"b", "a"}})}},
			repeated:  "targetDatabases",
			inCatalog: true,
			wantErr:   `catalog checkpoint: field "targetDatabases" is repeated`,
		},
		{
			name:      "records twice, no mapping",
			fields:    []bson.E{{Key: "catalog", Value: twice(bson.D{{"b", "a"}}, bson.D{{"a", "a"}})}},
			repeated:  "targetDatabases",
			inCatalog: true,
			wantErr:   `catalog checkpoint: field "targetDatabases" is repeated`,
		},
		{
			name:      "target database recorded twice",
			fields:    []bson.E{mapped, {Key: "catalog", Value: storedCatalog(bson.D{{"b", "a"}, {"b", "b"}}, "a")}},
			inCatalog: true,
			wantErr:   `target databases: entry "b" is repeated`,
		},
		{
			name:      "target database recorded twice for one source",
			fields:    []bson.E{mapped, {Key: "catalog", Value: storedCatalog(bson.D{{"b", "a"}, {"b", "a"}}, "a")}},
			inCatalog: true,
			wantErr:   `target databases: entry "b" is repeated`,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			if tt.repeated != "" {
				doc := bson.Raw(checkpointDocument(t, StateRunning, tt.fields...))
				if tt.inCatalog {
					doc = doc.Lookup("catalog").Document()
				}

				requireFieldCount(t, doc, tt.repeated, 2)
			}

			err := requireRecoverRefused(t, tt.wantErr, tt.fields...)
			if !tt.inCatalog {
				assert.EqualError(t, err, tt.wantErr)
			}
		})
	}
}

// requireSpellings requires the keys of doc that spell field in any case to
// be spellings, in that order: a field repeated under another spelling must
// reach the decoder as it was stored.
func requireSpellings(t *testing.T, doc bson.Raw, field string, spellings ...string) {
	t.Helper()

	elems, err := doc.Elements()
	require.NoError(t, err)

	var found []string
	for _, elem := range elems {
		if strings.EqualFold(elem.Key(), field) {
			found = append(found, elem.Key())
		}
	}

	require.Equal(t, spellings, found, "field %q", field)
}

// The driver reads a field whose key is lowercase from every key that
// lowercases to it, so "Catalog" after "catalog" is the catalog stored twice
// and would replace it. Such a checkpoint is refused like one that repeats
// the key itself, at the top level and for the entries inside the catalog
// checkpoint.
func TestRecoverRefusesRoutingStateUnderAnotherSpelling(t *testing.T) {
	t.Parallel()

	const (
		repeated        = `recover: field "catalog" is repeated`
		repeatedEntries = `catalog checkpoint: field "catalog" is repeated`
	)

	mapped := bson.E{Key: "nsMapping", Value: bson.D{{"a", "b"}}}
	recorded := storedCatalog(bson.D{{"b", "a"}}, "a")
	// entries returns a catalog checkpoint document that holds the records
	// of recorded between its entries, stored under first, and second,
	// stored under the key of the same name.
	entries := func(first, second string, value any) bson.D {
		return bson.D{{first, recorded[0].Value}, recorded[1], {second, value}}
	}

	for _, tt := range []struct {
		name   string
		fields []bson.E
		// spellings are the keys the catalog is stored under, in the
		// checkpoint or, with inCatalog, in its catalog document.
		spellings []string
		inCatalog bool
		// wantErr is the whole error, or with inCatalog the part the catalog
		// checkpoint's decoder returned.
		wantErr string
	}{
		{
			name:      "catalog, then Catalog without records",
			fields:    []bson.E{mapped, {Key: "catalog", Value: recorded}, {Key: "Catalog", Value: storedCatalog(nil)}},
			spellings: []string{"catalog", "Catalog"},
			wantErr:   repeated,
		},
		{
			name:      "Catalog without records, then catalog",
			fields:    []bson.E{{Key: "Catalog", Value: storedCatalog(nil)}, mapped, {Key: "catalog", Value: recorded}},
			spellings: []string{"Catalog", "catalog"},
			wantErr:   repeated,
		},
		{
			name:      "catalog, then the same as CATALOG",
			fields:    []bson.E{mapped, {Key: "catalog", Value: recorded}, {Key: "CATALOG", Value: recorded}},
			spellings: []string{"catalog", "CATALOG"},
			wantErr:   repeated,
		},
		{
			name:      "catalog, then an unreadable cataloG",
			fields:    []bson.E{mapped, {Key: "catalog", Value: recorded}, {Key: "cataloG", Value: "x"}},
			spellings: []string{"catalog", "cataloG"},
			wantErr:   repeated,
		},
		{
			name:      "neither spelling the field's own",
			fields:    []bson.E{mapped, {Key: "Catalog", Value: recorded}, {Key: "CATALOG", Value: storedCatalog(nil)}},
			spellings: []string{"Catalog", "CATALOG"},
			wantErr:   repeated,
		},
		{
			name: "no mapping",
			fields: []bson.E{
				{Key: "catalog", Value: storedCatalog(bson.D{{"a", "a"}}, "a")},
				{Key: "Catalog", Value: storedCatalog(nil, "b")},
			},
			spellings: []string{"catalog", "Catalog"},
			wantErr:   repeated,
		},
		{
			name:      "entries twice, the second empty",
			fields:    []bson.E{mapped, {Key: "catalog", Value: entries("catalog", "catalog", bson.D{})}},
			spellings: []string{"catalog", "catalog"},
			inCatalog: true,
			wantErr:   repeatedEntries,
		},
		{
			name:      "entries twice, the same",
			fields:    []bson.E{mapped, {Key: "catalog", Value: entries("catalog", "catalog", recorded[0].Value)}},
			spellings: []string{"catalog", "catalog"},
			inCatalog: true,
			wantErr:   repeatedEntries,
		},
		{
			name:      "entries twice, the second unreadable",
			fields:    []bson.E{mapped, {Key: "catalog", Value: entries("catalog", "catalog", "x")}},
			spellings: []string{"catalog", "catalog"},
			inCatalog: true,
			wantErr:   repeatedEntries,
		},
		{
			name:      "entries, then empty ones as Catalog",
			fields:    []bson.E{mapped, {Key: "catalog", Value: entries("catalog", "Catalog", bson.D{})}},
			spellings: []string{"catalog", "Catalog"},
			inCatalog: true,
			wantErr:   repeatedEntries,
		},
		{
			name:      "entries under two other spellings",
			fields:    []bson.E{mapped, {Key: "catalog", Value: entries("CATALOG", "Catalog", bson.D{})}},
			spellings: []string{"CATALOG", "Catalog"},
			inCatalog: true,
			wantErr:   repeatedEntries,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc := bson.Raw(checkpointDocument(t, StateRunning, tt.fields...))
			if tt.inCatalog {
				doc = doc.Lookup("catalog").Document()
			}

			requireSpellings(t, doc, "catalog", tt.spellings...)

			err := requireRecoverRefused(t, tt.wantErr, tt.fields...)
			if !tt.inCatalog {
				assert.EqualError(t, err, tt.wantErr)
			}
		})
	}
}

// The driver reads a field whose key holds an uppercase letter from that
// exact key only. Another spelling of nsMapping or targetDatabases is a key
// it skips, not a second value of the field: the run restores by the field's
// own key, whatever the other spelling holds and wherever it is stored.
func TestRecoverSkipsOtherSpellingsOfMixedCaseRoutingFields(t *testing.T) {
	t.Parallel()

	mapped := bson.E{Key: "nsMapping", Value: bson.D{{"a", "b"}}}
	recorded := storedCatalog(bson.D{{"b", "a"}}, "a")

	for _, spelling := range []string{"nsmapping", "NSMAPPING", "NsMapping", "NSMapping"} {
		t.Run(spelling, func(t *testing.T) {
			t.Parallel()

			p := requireRecovered(t,
				bson.E{Key: spelling, Value: bson.D{{"a", "c"}}},
				mapped,
				bson.E{Key: "catalog", Value: recorded},
				bson.E{Key: spelling, Value: bson.D{}},
			)

			assert.Equal(t, map[string]string{"a": "b"}, p.settings.resolver.Mapping())
			assert.True(t, p.catalog.IsDatabaseRecorded("a"))
		})
	}

	for _, spelling := range []string{"targetdatabases", "TARGETDATABASES", "TargetDatabases"} {
		t.Run(spelling, func(t *testing.T) {
			t.Parallel()

			doc := append(bson.D{{spelling, bson.D{{"c", "a"}}}}, recorded...)
			doc = append(doc, bson.E{Key: spelling, Value: bson.D{}})

			p := requireRecovered(t, mapped, bson.E{Key: "catalog", Value: doc})

			assert.Equal(t, map[string]string{"a": "b"}, p.settings.resolver.Mapping())
			assert.True(t, p.catalog.IsDatabaseRecorded("a"))
			assert.Equal(t, map[string]struct{}{"a": {}}, p.catalog.RecordedDatabases())
		})
	}
}

// The repeated-field check reads a key into a routing field exactly when the
// driver decodes it into that field of the checkpoint: each spelling is
// decoded on its own and checked beside the field's own key.
func TestCheckpointRoutingFieldSpellings(t *testing.T) {
	t.Parallel()

	values := map[string]any{
		nsMappingField: bson.D{{"a", "b"}},
		catalogField:   storedCatalog(bson.D{{"b", "a"}}, "a"),
	}
	decodedInto := func(cp *checkpoint) string {
		switch {
		case !cp.NSMapping.IsZero():
			return nsMappingField
		case cp.Catalog != nil:
			return catalogField
		default:
			return ""
		}
	}

	for _, tt := range []struct {
		spelling string
		// field is the routing field the driver decodes spelling into, empty
		// when it decodes it into none.
		field string
	}{
		{"nsMapping", nsMappingField},
		{"nsmapping", ""},
		{"NSMAPPING", ""},
		{"NsMapping", ""},
		{"NSMapping", ""},
		{"nsMappings", ""},
		{"catalog", catalogField},
		{"Catalog", catalogField},
		{"CATALOG", catalogField},
		{"cataloG", catalogField},
		{"catalogs", ""},
		{"_catalog", ""},
	} {
		t.Run(tt.spelling, func(t *testing.T) {
			t.Parallel()

			for field, value := range values {
				alone, err := bson.Marshal(bson.D{{"state", StatePaused}, {tt.spelling, value}})
				require.NoError(t, err)

				var cp checkpoint
				require.NoError(t, bson.Unmarshal(alone, &cp))
				if tt.field == field {
					require.Equal(t, field, decodedInto(&cp), "the driver's decoding")
				} else {
					require.NotEqual(t, field, decodedInto(&cp), "the driver's decoding")
				}

				beside, err := bson.Marshal(bson.D{{"state", StatePaused}, {field, value}, {tt.spelling, value}})
				require.NoError(t, err)

				err = unmarshalCheckpoint(beside, &checkpoint{})
				if tt.field == field {
					require.EqualError(t, err, `recover: field "`+field+`" is repeated`)
				} else {
					require.NoError(t, err)
				}
			}
		})
	}
}

// A checkpoint in the layout written before the mapping existed holds
// neither a mapping, a collision resolution nor target database records. It
// restores as a run without a mapping.
func TestRecoverCheckpointWithoutRoutingFields(t *testing.T) {
	t.Parallel()

	data, err := bson.Marshal(bson.D{
		{"nsInclude", bson.A{"a.*"}},
		{"catalog", storedCatalog(nil, "a")},
		{"state", StatePaused},
	})
	require.NoError(t, err)

	p := New(t.Context(), nil, nil, mdb.ServerVersion{}, false, false)
	require.NoError(t, p.Recover(t.Context(), data))

	assert.Equal(t, State(StatePaused), p.state)
	assert.Nil(t, p.settings.resolver.Mapping())
	assert.Equal(t, catalog.CollisionFailDatabases, p.settings.nsCollisionResolution)
	assert.Empty(t, p.catalog.RecordedDatabases())

	got, err := p.Checkpoint(t.Context())
	require.NoError(t, err)
	requireFieldCount(t, got, "nsMapping", 0)
	requireFieldCount(t, got, "catalog", 1)
	requireSameMappingAndRecords(t, data, got)
}

// The fields refused when repeated are the ones the checkpoint is written
// and read under.
func TestCheckpointRoutingFieldKeys(t *testing.T) {
	t.Parallel()

	fields := reflect.TypeFor[checkpoint]()
	for name, key := range map[string]string{"NSMapping": nsMappingField, "Catalog": catalogField} {
		field, ok := fields.FieldByName(name)
		require.True(t, ok, name)

		stored, _, _ := strings.Cut(field.Tag.Get("bson"), ",")
		assert.Equal(t, key, stored, name)
	}
}

// The checkpoint a start saves for a mapped run holds the mapping once and no
// target database record yet. A PCSM failover that finds only this checkpoint
// restores the run with the mapping.
func TestRecoverStartSnapshotWithNamespaceMapping(t *testing.T) {
	t.Parallel()

	mapping := map[string]string{"a": "b", "same": "same"}
	snapshot := startCheckpoint(t, &StartOptions{NamespaceMapping: mapping})

	requireFieldCount(t, snapshot, "nsMapping", 1)
	requireFieldCount(t, snapshot, "catalog", 0)
	require.Equal(t, StateRunning, snapshot.Lookup("state").StringValue())

	// The restored run is launched: on clusters that answer no command it
	// fails instead of dereferencing a nil client.
	source, _ := silentClient(t)
	target, _ := silentClient(t)
	p := New(t.Context(), source, target, mdb.ServerVersion{}, false, false)
	stop := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), mappingStopTimeout)
		defer cancel()

		return p.Stop(ctx)
	}
	t.Cleanup(func() { assert.NoError(t, stop()) })

	require.NoError(t, p.Recover(t.Context(), snapshot))

	// The run is joined before the pipeline is read.
	require.NoError(t, stop())
	assert.Equal(t, mapping, p.settings.resolver.Mapping())
	assert.Equal(t, "b", p.settings.resolver.Target("a"))
	assert.Empty(t, p.catalog.RecordedDatabases())

	got, err := p.Checkpoint(t.Context())
	require.NoError(t, err)
	assert.Equal(t, snapshot.Lookup("nsMapping"), bson.Raw(got).Lookup("nsMapping"),
		"the next checkpoint carries the mapping on")
}

// The rules only a new run must pass are not checked again: a run that was
// admitted stays restorable.
func TestRecoverSkipsStartOnlyMappingChecks(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name    string
		include []string
		mapping map[string]string
	}{
		{"source the filter does not select", []string{"other.*"}, map[string]string{"a": "b"}},
		{"asterisk in the source", nil, map[string]string{"a*": "b"}},
		{"colon in the target", nil, map[string]string{"a": "b:c"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := newRunSettings(&StartOptions{IncludeNamespaces: tt.include, NamespaceMapping: tt.mapping})
			require.ErrorContains(t, err, "invalid namespace mapping", "a start does not refuse it")

			var fields []bson.E
			if tt.include != nil {
				fields = append(fields, bson.E{Key: "nsInclude", Value: tt.include})
			}

			p := requireRecovered(t, append(fields, bson.E{Key: "nsMapping", Value: tt.mapping})...)
			assert.Equal(t, tt.mapping, p.settings.resolver.Mapping())
		})
	}
}

// The restored target database records must agree with the restored mapping.
// A checkpoint that contradicts it refuses the restore instead of running
// with a database the run would meet as another's or as unused.
func TestRecoverChecksTargetDatabaseRecords(t *testing.T) {
	t.Parallel()

	mapped := bson.D{{"a", "b"}}

	for _, tt := range []struct {
		name string
		// mapping is the nsMapping field, absent when nil.
		mapping bson.D
		catalog bson.D
		// wantErr is empty when the checkpoint restores.
		wantErr string
	}{
		{
			name:    "no mapping, record of a mapped pair",
			catalog: storedCatalog(bson.D{{"b", "a"}}),
			wantErr: `recover catalog: target database "b" is recorded for source database "a", which resolves to "a"`,
		},
		{
			name:    "no mapping, entries without records",
			catalog: storedCatalog(nil, "a", "b"),
		},
		{
			name:    "no mapping, identity records",
			catalog: storedCatalog(bson.D{{"a", "a"}}, "a", "b"),
		},
		{
			name:    "mapping, mapped entry without records",
			mapping: mapped,
			catalog: storedCatalog(nil, "a"),
			wantErr: `recover catalog: source database "a" has collections, but its target database "b" is not recorded`,
		},
		{
			name:    "mapping, mapped and unmapped entries without records",
			mapping: mapped,
			catalog: storedCatalog(nil, "a", "b"),
			wantErr: `recover catalog: source database "a" has collections, but its target database "b" is not recorded`,
		},
		{
			name:    "mapping, unmapped entry without records",
			mapping: mapped,
			catalog: storedCatalog(nil, "other"),
			wantErr: `recover catalog: source database "other" has collections, ` +
				`but its target database "other" is not recorded`,
		},
		{
			name:    "mapping, entry of the source the target is named after",
			mapping: mapped,
			catalog: storedCatalog(bson.D{{"b", "a"}}, "b"),
			wantErr: `recover catalog: source database "b" has collections, ` +
				`but its target database "b" is recorded for source database "a"`,
		},
		{
			name:    "mapping, record of the unmapped pair",
			mapping: mapped,
			catalog: storedCatalog(bson.D{{"a", "a"}}),
			wantErr: `recover catalog: target database "a" is recorded for source database "a", which resolves to "b"`,
		},
		{
			name:    "mapping, record without collections",
			mapping: mapped,
			catalog: storedCatalog(bson.D{{"b", "a"}}),
		},
		{
			name:    "mapping, record and its entry",
			mapping: mapped,
			catalog: storedCatalog(bson.D{{"b", "a"}}, "a"),
		},
		{
			name:    "mapping, target released and taken by the source it is named after",
			mapping: mapped,
			catalog: storedCatalog(bson.D{{"b", "b"}}, "b"),
		},
		{
			name:    "mapping, binary record",
			mapping: mapped,
			catalog: storedCatalog(bson.D{{"b", bson.Binary{Data: []byte("a")}}}),
			wantErr: `target databases: entry "b" is not a string`,
		},
		{
			name:    "mapping, symbol record",
			mapping: mapped,
			catalog: storedCatalog(bson.D{{"b", bson.Symbol("a")}}),
			wantErr: `target databases: entry "b" is not a string`,
		},
		{
			name:    "mapping, null records",
			mapping: mapped,
			catalog: bson.D{{"catalog", bson.D{}}, {"targetDatabases", nil}},
			wantErr: `target databases: not a document`,
		},
		{
			name:    "no mapping, null records",
			catalog: bson.D{{"catalog", bson.D{}}, {"targetDatabases", nil}},
			wantErr: `target databases: not a document`,
		},
		{
			name:    "mapping, no records and no collections",
			mapping: mapped,
			catalog: storedCatalog(nil),
		},
		{
			name:    "mapping, no catalog",
			mapping: mapped,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var fields []bson.E
			if tt.mapping != nil {
				fields = append(fields, bson.E{Key: "nsMapping", Value: tt.mapping})
			}
			if tt.catalog != nil {
				fields = append(fields, bson.E{Key: "catalog", Value: tt.catalog})
			}

			if tt.wantErr != "" {
				_ = requireRecoverRefused(t, tt.wantErr, fields...)

				return
			}

			p := requireRecovered(t, fields...)

			got, err := p.Checkpoint(t.Context())
			require.NoError(t, err)
			requireSameMappingAndRecords(t, checkpointDocument(t, StatePaused, fields...), got)
		})
	}
}
