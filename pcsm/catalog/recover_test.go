package catalog //nolint:testpackage // Verifies checkpoint decoding and what a refused restore installs.

import (
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

// populated returns catalog entries with one collection in each of dbs, the
// source databases.
func populated(dbs ...string) map[string]databaseCatalog {
	entries := make(map[string]databaseCatalog, len(dbs))
	for _, db := range dbs {
		entries[db] = databaseCatalog{Collections: map[string]collectionCatalog{"orders": {}}}
	}

	return entries
}

// The target database records are read as they were written or not at all:
// a null or a value of another type must never become "no records" or a
// string the run did not store.
func TestCheckpointDecodesTargetDatabases(t *testing.T) {
	t.Parallel()

	const (
		notDocument = "target databases: not a document"
		notString   = `target databases: entry "b" is not a string`
		repeated    = `target databases: entry "b" is repeated`
	)

	for _, tt := range []struct {
		name string
		// records is the targetDatabases field, absent when it is missing.
		records any
		missing bool
		want    map[string]string
		wantErr string
	}{
		{name: "absent", missing: true},
		{name: "empty document", records: bson.D{}, want: map[string]string{}},
		{name: "strings", records: bson.D{{"b", "a"}, {"c", "c"}}, want: map[string]string{"b": "a", "c": "c"}},
		{name: "null", records: nil, wantErr: notDocument},
		{name: "string", records: "b=a", wantErr: notDocument},
		{name: "array", records: bson.A{"b", "a"}, wantErr: notDocument},
		{name: "binary value", records: bson.D{{"b", bson.Binary{Data: []byte("a")}}}, wantErr: notString},
		{name: "symbol value", records: bson.D{{"b", bson.Symbol("a")}}, wantErr: notString},
		{name: "null value", records: bson.D{{"b", nil}}, wantErr: notString},
		{name: "number value", records: bson.D{{"b", int32(1)}}, wantErr: notString},
		{name: "after a sound entry", records: bson.D{{"c", "c"}, {"b", bson.Symbol("a")}}, wantErr: notString},
		{name: "target stored twice", records: bson.D{{"b", "a"}, {"b", "b"}}, wantErr: repeated},
		{name: "target stored twice for one source", records: bson.D{{"b", "a"}, {"b", "a"}}, wantErr: repeated},
		{name: "target stored twice after another", records: bson.D{{"b", "a"}, {"c", "c"}, {"b", "b"}}, wantErr: repeated},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc := bson.D{{"catalog", bson.D{{"a", bson.D{{"collections", bson.D{{"orders", bson.D{}}}}}}}}}
			if !tt.missing {
				doc = append(doc, bson.E{Key: "targetDatabases", Value: tt.records})
			}

			// A checkpoint is decoded on its own and as a field of the run's.
			alone, err := bson.Marshal(doc)
			require.NoError(t, err)
			nested, err := bson.Marshal(bson.D{{"catalog", doc}})
			require.NoError(t, err)

			var direct Checkpoint
			errDirect := bson.Unmarshal(alone, &direct)

			var parent struct {
				Catalog *Checkpoint `bson:"catalog,omitempty"`
			}
			errNested := bson.Unmarshal(nested, &parent)

			if tt.wantErr != "" {
				require.ErrorContains(t, errDirect, tt.wantErr)
				require.ErrorContains(t, errNested, tt.wantErr)

				return
			}

			require.NoError(t, errDirect)
			require.NoError(t, errNested)
			require.NotNil(t, parent.Catalog)

			for _, cp := range []Checkpoint{direct, *parent.Catalog} {
				assert.Equal(t, tt.want, cp.TargetDatabases)
				assert.Equal(t, populated("a"), cp.Catalog)
			}
		})
	}
}

// A checkpoint that holds its target database records twice is refused, on
// its own and as a field of the run's: a decoder keeps the records stored
// last, whatever the first ones were. Nothing of it is decoded.
func TestCheckpointRefusesRepeatedTargetDatabases(t *testing.T) {
	t.Parallel()

	const wantErr = `catalog checkpoint: field "targetDatabases" is repeated`

	entries := bson.D{{"a", bson.D{{"collections", bson.D{{"orders", bson.D{}}}}}}}

	for _, tt := range []struct {
		name          string
		first, second any
	}{
		{"the second empty", bson.D{{"b", "a"}}, bson.D{}},
		{"the first empty", bson.D{}, bson.D{{"b", "a"}}},
		{"the same", bson.D{{"b", "a"}}, bson.D{{"b", "a"}}},
		{"another owner", bson.D{{"b", "a"}}, bson.D{{"b", "b"}}},
		{"neither a document", nil, "b=a"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			for name, doc := range map[string]bson.D{
				"around the entries": {{"targetDatabases", tt.first}, {"catalog", entries}, {"targetDatabases", tt.second}},
				"after the entries":  {{"catalog", entries}, {"targetDatabases", tt.first}, {"targetDatabases", tt.second}},
			} {
				alone, err := bson.Marshal(doc)
				require.NoError(t, err, name)
				nested, err := bson.Marshal(bson.D{{"catalog", doc}})
				require.NoError(t, err, name)

				// The repeated field reaches the decoder as it was stored.
				elems, err := bson.Raw(alone).Elements()
				require.NoError(t, err, name)
				require.Len(t, elems, 3, name)

				var direct Checkpoint
				require.ErrorContains(t, bson.Unmarshal(alone, &direct), wantErr, name)
				assert.Equal(t, Checkpoint{}, direct, name)

				var parent struct {
					Catalog *Checkpoint `bson:"catalog,omitempty"`
				}
				require.ErrorContains(t, bson.Unmarshal(nested, &parent), wantErr, name)
				if parent.Catalog != nil {
					assert.Equal(t, Checkpoint{}, *parent.Catalog, name)
				}
			}
		})
	}
}

// A checkpoint that holds its entries twice is refused like one that holds
// its records twice. The driver reads the entries, whose key is lowercase,
// from every key that lowercases to it, so "Catalog" beside "catalog" is the
// entries stored twice.
func TestCheckpointRefusesRepeatedEntries(t *testing.T) {
	t.Parallel()

	const wantErr = `catalog checkpoint: field "catalog" is repeated`

	entries := bson.D{{"a", bson.D{{"collections", bson.D{{"orders", bson.D{}}}}}}}
	records := bson.E{Key: "targetDatabases", Value: bson.D{{"b", "a"}}}

	for _, tt := range []struct {
		name string
		// first and second are the keys the entries are stored under.
		first, second           string
		firstValue, secondValue any
	}{
		{"the second empty", "catalog", "catalog", entries, bson.D{}},
		{"the first empty", "catalog", "catalog", bson.D{}, entries},
		{"the same", "catalog", "catalog", entries, entries},
		{"neither a document", "catalog", "catalog", nil, "a"},
		{"the second as Catalog", "catalog", "Catalog", entries, bson.D{}},
		{"the first as CATALOG", "CATALOG", "catalog", bson.D{}, entries},
		{"neither spelling the field's own", "Catalog", "cataloG", entries, bson.D{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			for name, doc := range map[string]bson.D{
				"around the records": {{tt.first, tt.firstValue}, records, {tt.second, tt.secondValue}},
				"before the records": {{tt.first, tt.firstValue}, {tt.second, tt.secondValue}, records},
				"without records":    {{tt.first, tt.firstValue}, {tt.second, tt.secondValue}},
			} {
				alone, err := bson.Marshal(doc)
				require.NoError(t, err, name)
				nested, err := bson.Marshal(bson.D{{"catalog", doc}})
				require.NoError(t, err, name)

				// The repeated field reaches the decoder as it was stored.
				elems, err := bson.Raw(alone).Elements()
				require.NoError(t, err, name)
				require.Len(t, elems, len(doc), name)

				var direct Checkpoint
				require.ErrorContains(t, bson.Unmarshal(alone, &direct), wantErr, name)
				assert.Equal(t, Checkpoint{}, direct, name)

				var parent struct {
					Catalog *Checkpoint `bson:"catalog,omitempty"`
				}
				require.ErrorContains(t, bson.Unmarshal(nested, &parent), wantErr, name)
				if parent.Catalog != nil {
					assert.Equal(t, Checkpoint{}, *parent.Catalog, name)
				}
			}
		})
	}
}

// The repeated-field check reads a key into the entries or the records
// exactly when the driver decodes it into that field of the stored
// checkpoint: each spelling is decoded on its own and checked beside the
// field's own key. The records' key holds an uppercase letter, so the driver
// reads no other spelling of it: such a key is skipped, and the checkpoint
// keeps the records stored under the key itself.
func TestCheckpointFieldSpellings(t *testing.T) {
	t.Parallel()

	entries := bson.D{{"a", bson.D{{"collections", bson.D{{"orders", bson.D{}}}}}}}
	records := bson.D{{"b", "a"}}

	for _, tt := range []struct {
		spelling string
		// field is the field the driver decodes spelling into, empty when it
		// decodes it into none.
		field string
	}{
		{"catalog", catalogField},
		{"Catalog", catalogField},
		{"CATALOG", catalogField},
		{"cataloG", catalogField},
		{"catalogs", ""},
		{"targetDatabases", targetDatabasesField},
		{"targetdatabases", ""},
		{"TargetDatabases", ""},
		{"TARGETDATABASES", ""},
		{"targetDatabase", ""},
	} {
		t.Run(tt.spelling, func(t *testing.T) {
			t.Parallel()

			// A document of strings decodes into either field.
			alone, err := bson.Marshal(bson.D{{tt.spelling, bson.D{}}})
			require.NoError(t, err)

			var stored checkpointDoc
			require.NoError(t, bson.Unmarshal(alone, &stored))
			assert.Equal(t, tt.field == catalogField, stored.Catalog != nil, "the driver's decoding of the entries")
			assert.Equal(t, tt.field == targetDatabasesField, !stored.TargetDatabases.IsZero(),
				"the driver's decoding of the records")

			for name, doc := range map[string]bson.D{
				"after":  {{"catalog", entries}, {"targetDatabases", records}, {tt.spelling, bson.D{}}},
				"before": {{tt.spelling, bson.D{}}, {"catalog", entries}, {"targetDatabases", records}},
			} {
				beside, err := bson.Marshal(doc)
				require.NoError(t, err, name)

				var cp Checkpoint
				err = bson.Unmarshal(beside, &cp)
				if tt.field != "" {
					require.EqualError(t, err, `catalog checkpoint: field "`+tt.field+`" is repeated`, name)
					assert.Equal(t, Checkpoint{}, cp, name)

					continue
				}

				require.NoError(t, err, name)
				assert.Equal(t, Checkpoint{Catalog: populated("a"), TargetDatabases: map[string]string{"b": "a"}}, cp, name)
			}
		})
	}

	// The fields refused when repeated are the ones the checkpoint is
	// written and read under.
	for name, key := range map[string]string{"Catalog": catalogField, "TargetDatabases": targetDatabasesField} {
		for _, typ := range []reflect.Type{reflect.TypeFor[Checkpoint](), reflect.TypeFor[checkpointDoc]()} {
			field, ok := typ.FieldByName(name)
			require.True(t, ok)

			stored, _, _ := strings.Cut(field.Tag.Get("bson"), ",")
			assert.Equal(t, key, stored, typ.Name())
		}
	}
}

// A catalog checkpoint that is not a document is refused as before, and a
// null one is no checkpoint.
func TestCheckpointDecodesOnlyDocuments(t *testing.T) {
	t.Parallel()

	var parent struct {
		Catalog *Checkpoint `bson:"catalog,omitempty"`
	}

	for name, value := range map[string]any{"string": "x", "array": bson.A{}, "number": int32(1)} {
		data, err := bson.Marshal(bson.D{{"catalog", value}})
		require.NoError(t, err)
		require.ErrorContains(t, bson.Unmarshal(data, &parent), "catalog checkpoint: not a document", name)
	}

	data, err := bson.Marshal(bson.D{{"catalog", nil}})
	require.NoError(t, err)
	parent.Catalog = &Checkpoint{}
	require.NoError(t, bson.Unmarshal(data, &parent))
	assert.Nil(t, parent.Catalog)
}

// Every field of a checkpoint survives being written and read: a field added
// to Checkpoint must be read by its decoder too.
func TestCheckpointRoundTrip(t *testing.T) {
	t.Parallel()

	uuid := bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte("0123456789abcdef")}
	in := Checkpoint{
		Catalog:           populated("a", "b"),
		TargetDatabases:   map[string]string{"b": "a"},
		TargetCollections: map[string]CollectionRecord{"b.orders": {UUID: &uuid}},
	}

	fields := reflect.ValueOf(in)
	for i := range fields.NumField() {
		require.False(t, fields.Field(i).IsZero(), "the test sets no %s", fields.Type().Field(i).Name)
	}

	stored := reflect.TypeFor[checkpointDoc]()
	require.Equal(t, fields.NumField(), stored.NumField())
	for i := range fields.NumField() {
		assert.Equal(t, fields.Type().Field(i).Name, stored.Field(i).Name)
	}

	// The field refused when repeated is the one the records are written and
	// read under.
	for _, typ := range []reflect.Type{fields.Type(), stored} {
		field, ok := typ.FieldByName("TargetDatabases")
		require.True(t, ok)

		key, _, _ := strings.Cut(field.Tag.Get("bson"), ",")
		assert.Equal(t, targetDatabasesField, key, typ.Name())
	}

	data, err := bson.Marshal(in)
	require.NoError(t, err)

	var out Checkpoint
	require.NoError(t, bson.Unmarshal(data, &out))
	assert.Equal(t, in, out)
}

// Recover installs a checkpoint only when its records agree with the run's
// resolver. One that contradicts it leaves the catalog empty.
func TestRecoverChecksOwners(t *testing.T) {
	t.Parallel()

	unmapped := sel.Resolver{}
	mapped := mappedResolver(t, map[string]string{"a": "b"})
	identity := mappedResolver(t, map[string]string{"a": "a"})

	for _, tt := range []struct {
		name     string
		resolver sel.Resolver
		cp       Checkpoint
		// wantErr is empty when the checkpoint restores.
		wantErr string
	}{
		{
			name:     "no mapping, record of a mapped pair",
			resolver: unmapped,
			cp:       Checkpoint{TargetDatabases: map[string]string{"b": "a"}},
			wantErr:  `target database "b" is recorded for source database "a", which resolves to "a"`,
		},
		{
			name:     "no mapping, first contradiction in sorted order",
			resolver: unmapped,
			cp:       Checkpoint{TargetDatabases: map[string]string{"z": "y", "a": "a", "m": "n"}},
			wantErr:  `target database "m" is recorded for source database "n", which resolves to "n"`,
		},
		{
			name:     "no mapping, entries without records",
			resolver: unmapped,
			cp:       Checkpoint{Catalog: populated("a", "b")},
		},
		{
			name:     "no mapping, entries with some records",
			resolver: unmapped,
			cp:       Checkpoint{Catalog: populated("a", "b"), TargetDatabases: map[string]string{"a": "a"}},
		},
		{
			name:     "no mapping, record without collections",
			resolver: unmapped,
			cp:       Checkpoint{TargetDatabases: map[string]string{"a": "a"}},
		},
		{
			name:     "mapping, mapped entry without records",
			resolver: mapped,
			cp:       Checkpoint{Catalog: populated("a")},
			wantErr:  `source database "a" has collections, but its target database "b" is not recorded`,
		},
		{
			name:     "mapping, mapped and unmapped entries without records",
			resolver: mapped,
			cp:       Checkpoint{Catalog: populated("a", "b")},
			wantErr:  `source database "a" has collections, but its target database "b" is not recorded`,
		},
		{
			name:     "mapping, unmapped entry without its record",
			resolver: mapped,
			cp:       Checkpoint{Catalog: populated("a", "other"), TargetDatabases: map[string]string{"b": "a"}},
			wantErr:  `source database "other" has collections, but its target database "other" is not recorded`,
		},
		{
			name:     "mapping, entry of the source the target is named after",
			resolver: mapped,
			cp:       Checkpoint{Catalog: populated("b"), TargetDatabases: map[string]string{"b": "a"}},
			wantErr: `source database "b" has collections, but its target database "b" is recorded ` +
				`for source database "a"`,
		},
		{
			name:     "mapping, entry of the mapped source under the other's record",
			resolver: mapped,
			cp:       Checkpoint{Catalog: populated("a"), TargetDatabases: map[string]string{"b": "b"}},
			wantErr: `source database "a" has collections, but its target database "b" is recorded ` +
				`for source database "b"`,
		},
		{
			name:     "mapping, record of the unmapped pair",
			resolver: mapped,
			cp:       Checkpoint{TargetDatabases: map[string]string{"a": "a"}},
			wantErr:  `target database "a" is recorded for source database "a", which resolves to "b"`,
		},
		{
			name:     "mapping, record contradicts before an entry does",
			resolver: mapped,
			cp:       Checkpoint{Catalog: populated("a"), TargetDatabases: map[string]string{"x": "a"}},
			wantErr:  `target database "x" is recorded for source database "a", which resolves to "b"`,
		},
		{
			name:     "mapping, record without collections",
			resolver: mapped,
			cp:       Checkpoint{TargetDatabases: map[string]string{"b": "a"}},
		},
		{
			name:     "mapping, record and an entry without collections",
			resolver: mapped,
			cp: Checkpoint{
				Catalog:         map[string]databaseCatalog{"a": {}, "other": {Collections: map[string]collectionCatalog{}}},
				TargetDatabases: map[string]string{"b": "a"},
			},
		},
		{
			name:     "mapping, records and their entries",
			resolver: mapped,
			cp: Checkpoint{
				Catalog:         populated("a", "other"),
				TargetDatabases: map[string]string{"b": "a", "other": "other"},
			},
		},
		{
			name:     "mapping, target released and taken by the source it is named after",
			resolver: mapped,
			cp:       Checkpoint{Catalog: populated("b"), TargetDatabases: map[string]string{"b": "b"}},
		},
		{
			name:     "mapping, nothing",
			resolver: mapped,
			cp:       Checkpoint{},
		},
		{
			name:     "identity mapping, entry without records",
			resolver: identity,
			cp:       Checkpoint{Catalog: populated("a")},
			wantErr:  `source database "a" has collections, but its target database "a" is not recorded`,
		},
		{
			name:     "identity mapping, record and its entry",
			resolver: identity,
			cp:       Checkpoint{Catalog: populated("a"), TargetDatabases: map[string]string{"a": "a"}},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cat := NewCatalog(nil, nil, mdb.ServerVersion{}, CollisionFailDatabases, tt.resolver)
			err := cat.Recover(&tt.cp)

			if tt.wantErr == "" {
				require.NoError(t, err)
				// A checkpoint without entries or records leaves the empty maps.
				if len(tt.cp.Catalog) == 0 {
					assert.Empty(t, cat.Databases)
				} else {
					assert.Equal(t, tt.cp.Catalog, cat.Databases)
				}
				if len(tt.cp.TargetDatabases) == 0 {
					assert.Empty(t, cat.targetDBs)
				} else {
					assert.Equal(t, targetOwners(tt.cp.TargetDatabases), cat.targetDBs)
				}

				return
			}

			require.EqualError(t, err, tt.wantErr)
			assert.Empty(t, cat.Databases, "a refused checkpoint installed collections")
			assert.Empty(t, cat.targetDBs, "a refused checkpoint installed records")
			assert.Nil(t, collisionCheckpoint(t, cat))

			// The catalog is still the empty one a sound checkpoint restores into.
			sound := Checkpoint{TargetDatabases: map[string]string{tt.resolver.Target("a"): "a"}}
			require.NoError(t, cat.Recover(&sound))
		})
	}
}
