package mdb_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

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
