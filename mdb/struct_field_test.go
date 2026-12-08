package mdb_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"

	"github.com/percona/percona-clustersync-mongodb/mdb"
)

// The scan reads a key into a field exactly when the driver does: every
// spelling is decoded on its own and scanned beside the field's own key.
func TestRepeatedStructFieldMatchesDriver(t *testing.T) {
	t.Parallel()

	type stored struct {
		Lower string `bson:"catalog"`
		Mixed string `bson:"nsMapping"`
	}

	decoded := func(t *testing.T, key string) stored {
		t.Helper()

		data, err := bson.Marshal(bson.D{{key, "set"}})
		require.NoError(t, err)

		var out stored
		require.NoError(t, bson.Unmarshal(data, &out))

		return out
	}

	for _, tt := range []struct {
		key string
		// field is the key of the field the driver decodes key into, empty
		// when it decodes it into none.
		field string
	}{
		{"catalog", "catalog"},
		{"Catalog", "catalog"},
		{"CATALOG", "catalog"},
		{"cataloG", "catalog"},
		{"catalog ", ""},
		{"catalogs", ""},
		{"nsMapping", "nsMapping"},
		{"nsmapping", ""},
		{"NsMapping", ""},
		{"NSMapping", ""},
		{"NSMAPPING", ""},
		{"other", ""},
	} {
		t.Run(tt.key, func(t *testing.T) {
			t.Parallel()

			out := decoded(t, tt.key)
			assert.Equal(t, tt.field == "catalog", out.Lower != "", "the driver's decoding of catalog")
			assert.Equal(t, tt.field == "nsMapping", out.Mixed != "", "the driver's decoding of nsMapping")

			for _, doc := range []bson.D{
				{{"catalog", "a"}, {"nsMapping", "b"}, {tt.key, "c"}},
				{{tt.key, "c"}, {"other", "x"}, {"nsMapping", "b"}, {"catalog", "a"}},
			} {
				data, err := bson.Marshal(doc)
				require.NoError(t, err)

				repeated, err := mdb.RepeatedStructField(data, "nsMapping", "catalog")
				require.NoError(t, err)
				assert.Equal(t, tt.field, repeated)
			}
		})
	}
}

func TestRepeatedStructField(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name string
		doc  bson.D
		want string
	}{
		{"empty", bson.D{}, ""},
		{"each once", bson.D{{"catalog", 1}, {"nsMapping", 1}, {"state", 1}}, ""},
		{"another field twice", bson.D{{"state", 1}, {"state", 2}, {"State", 3}}, ""},
		{"neither spelling the field's own", bson.D{{"Catalog", 1}, {"CATALOG", 2}}, "catalog"},
		{"the first one repeated", bson.D{{"nsMapping", 1}, {"catalog", 1}, {"Catalog", 2}, {"nsMapping", 2}}, "catalog"},
		{"nested only", bson.D{{"catalog", bson.D{{"catalog", 1}, {"Catalog", 2}}}}, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			data, err := bson.Marshal(tt.doc)
			require.NoError(t, err)

			repeated, err := mdb.RepeatedStructField(data, "nsMapping", "catalog")
			require.NoError(t, err)
			assert.Equal(t, tt.want, repeated)
		})
	}

	_, err := mdb.RepeatedStructField(bson.Raw{0x05, 0x00})
	require.Error(t, err, "a document that cannot be read")
}

// rawDoc builds a document from elements given as raw bytes, so that a test
// stores exactly the value types and the repeated keys it names.
func rawDoc(elems ...[]byte) bson.Raw {
	return bsoncore.BuildDocumentFromElements(nil, elems...)
}

// stringMapValue is a document as the value of a raw struct field.
func stringMapValue(elems ...[]byte) bson.RawValue {
	return bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: rawDoc(elems...)}
}

func TestDecodeStringMap(t *testing.T) {
	t.Parallel()

	const (
		notDocument = "not a document"
		notString   = `entry "b" is not a string`
		repeated    = `entry "b" is repeated`
	)

	str := bsoncore.AppendStringElement

	for _, tt := range []struct {
		name    string
		stored  bson.RawValue
		want    map[string]string
		wantErr string
	}{
		{name: "absent", stored: bson.RawValue{}},
		{name: "empty document", stored: stringMapValue(), want: map[string]string{}},
		{
			name:   "strings",
			stored: stringMapValue(str(nil, "b", "a"), str(nil, "c", "")),
			want:   map[string]string{"b": "a", "c": ""},
		},
		{
			name:   "keys that differ by case",
			stored: stringMapValue(str(nil, "b", "a"), str(nil, "B", "c")),
			want:   map[string]string{"b": "a", "B": "c"},
		},
		{name: "null", stored: bson.RawValue{Type: bson.TypeNull}, wantErr: notDocument},
		{name: "undefined", stored: bson.RawValue{Type: bson.TypeUndefined}, wantErr: notDocument},
		{name: "document without bytes", stored: bson.RawValue{Type: bson.TypeEmbeddedDocument}, wantErr: notDocument},
		{
			name:    "string",
			stored:  bson.RawValue{Type: bson.TypeString, Value: bsoncore.AppendString(nil, "b=a")},
			wantErr: notDocument,
		},
		{
			name:    "array",
			stored:  bson.RawValue{Type: bson.TypeArray, Value: rawDoc(str(nil, "0", "a"))},
			wantErr: notDocument,
		},
		{
			name:    "binary",
			stored:  bson.RawValue{Type: bson.TypeBinary, Value: bsoncore.AppendBinary(nil, 0, rawDoc(str(nil, "b", "a")))},
			wantErr: notDocument,
		},
		{
			name:    "binary value",
			stored:  stringMapValue(bsoncore.AppendBinaryElement(nil, "b", 0, []byte("a"))),
			wantErr: notString,
		},
		{
			name:    "symbol value",
			stored:  stringMapValue(bsoncore.AppendSymbolElement(nil, "b", "a")),
			wantErr: notString,
		},
		{name: "null value", stored: stringMapValue(bsoncore.AppendNullElement(nil, "b")), wantErr: notString},
		{name: "number value", stored: stringMapValue(bsoncore.AppendInt32Element(nil, "b", 1)), wantErr: notString},
		{
			name:    "document value",
			stored:  stringMapValue(bsoncore.AppendDocumentElement(nil, "b", rawDoc(str(nil, "a", "a")))),
			wantErr: notString,
		},
		{
			name:    "after a sound entry",
			stored:  stringMapValue(str(nil, "c", "c"), bsoncore.AppendSymbolElement(nil, "b", "a")),
			wantErr: notString,
		},
		{name: "key stored twice", stored: stringMapValue(str(nil, "b", "a"), str(nil, "b", "c")), wantErr: repeated},
		{
			name:    "key stored twice with one value",
			stored:  stringMapValue(str(nil, "b", "a"), str(nil, "b", "a")),
			wantErr: repeated,
		},
		{
			name:    "key stored twice around another",
			stored:  stringMapValue(str(nil, "b", "a"), str(nil, "c", "c"), str(nil, "b", "c")),
			wantErr: repeated,
		},
		{
			// The type of an entry is checked before its key is looked up.
			name:    "key stored twice, the second not a string",
			stored:  stringMapValue(str(nil, "b", "a"), bsoncore.AppendInt32Element(nil, "b", 1)),
			wantErr: notString,
		},
		{
			// A string entry that declares five bytes and holds none.
			name: "entry cut short",
			stored: bson.RawValue{
				Type:  bson.TypeEmbeddedDocument,
				Value: []byte{0x0c, 0x00, 0x00, 0x00, 0x02, 'b', 0x00, 0x05, 0x00, 0x00, 0x00, 0x00},
			},
			wantErr: "read entries: ",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := mdb.DecodeStringMap(tt.stored)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				assert.Nil(t, got)

				if !strings.HasSuffix(tt.wantErr, ": ") {
					require.EqualError(t, err, tt.wantErr)
				}

				return
			}

			require.NoError(t, err)
			// An absent value is a nil map and an empty document an empty one.
			assert.Equal(t, tt.want, got)
		})
	}
}
