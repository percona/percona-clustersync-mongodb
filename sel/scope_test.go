package sel_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/percona/percona-clustersync-mongodb/sel"
)

// A database event is selected by the namespace lists asked with an empty
// collection name: db.* and a bare db select it, a collection-level include
// does not. This is the legacy rule and stays apart from whether a database
// can hold a selected collection.
func TestScope_DatabaseSelection(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name             string
		include, exclude []string
		selected         bool
		hasSelected      bool
	}{
		{"no lists", nil, nil, true, true},
		{"collection include", []string{"db.orders"}, nil, false, true},
		{"wildcard include", []string{"db.*"}, nil, true, true},
		{"bare database include", []string{"db"}, nil, true, true},
		{"other database included", []string{"other.*"}, nil, false, false},
		{"collection exclude", nil, []string{"db.orders"}, true, true},
		{"wildcard exclude", nil, []string{"db.*"}, false, false},
		{"collection exclude under wildcard include", []string{"db.*"}, []string{"db.orders"}, true, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			scope := sel.NewScope(tt.include, tt.exclude)
			assert.Equal(t, tt.selected, scope.DatabaseSelected("db"))
			assert.Equal(t, tt.hasSelected, scope.HasSelectedCollection("db"))
		})
	}
}

func TestScope_RenameKind(t *testing.T) {
	t.Parallel()

	scope := sel.NewScope([]string{"db.a", "db.b", "archive.*"}, []string{"archive.hidden"})

	for _, tt := range []struct {
		fromDB, from, toDB, to string
		want                   sel.RenameKind
	}{
		{"db", "a", "db", "b", sel.RenameInside},
		{"db", "a", "archive", "a", sel.RenameInside},
		{"db", "x", "db", "y", sel.RenameOutside},
		{"db", "a", "db", "x", sel.RenameOutOfScope},
		{"db", "a", "archive", "hidden", sel.RenameOutOfScope},
		{"db", "x", "db", "a", sel.RenameIntoScope},
		{"other", "a", "archive", "a", sel.RenameIntoScope},
	} {
		t.Run(tt.fromDB+"."+tt.from+" to "+tt.toDB+"."+tt.to, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, scope.Rename(tt.fromDB, tt.from, tt.toDB, tt.to))
		})
	}
}

// Server temporary collections take the names the source server generates.
// Names from MongoDB 6.0, 7.0 and 8.0.
func TestIsServerTemporary(t *testing.T) {
	t.Parallel()

	for name, want := range map[string]bool{
		"tmp.agg_out.4b1c8c4e-5a0f-4b3d-9b52-3a7d0f1e2c11": true, // $out, mapReduce replace
		"tmpAb3x9.convertToCapped.orders":                  true,
		"tmpAb3x9.convertToCapped.with.dots":               true,
		"tmpAb3x9.renameCollection":                        true,
		"tmp.agg_out.":                                     false,
		"tmp.agg_out":                                      false,
		"tmpAb3x.renameCollection":                         false,
		"tmpAb3x9.renameCollection.orders":                 false,
		"tmp_orders":                                       false,
		"orders":                                           false,
		"tmp.mr.orders_0":                                  false,
	} {
		assert.Equal(t, want, sel.IsServerTemporary(name), name)
	}
}

// Under the failing collision resolutions a server temporary collection is in
// scope whenever its database can hold a selected collection, so $out into a
// selected collection under an exact include is a rename inside the scope.
func TestScope_ServerTemporaryCollections(t *testing.T) {
	t.Parallel()

	include := []string{"db.report"}
	temporary := "tmp.agg_out.4b1c8c4e-5a0f-4b3d-9b52-3a7d0f1e2c11"

	byName := sel.NewScope(include, nil)
	assert.False(t, byName.Selected("db", temporary), "by name, an exact include hides the temporary collection")
	assert.Equal(t, sel.RenameIntoScope, byName.Rename("db", temporary, "db", "report"))

	failing := sel.NewScope(include, nil, sel.WithServerTemporaryCollections())
	assert.True(t, failing.Selected("db", temporary))
	assert.Equal(t, sel.RenameInside, failing.Rename("db", temporary, "db", "report"))
	assert.Equal(t, sel.RenameOutOfScope, failing.Rename("db", temporary, "db", "hidden"))
	assert.False(t, failing.Selected("other", temporary), "its database must hold a selected collection")
	assert.False(t, failing.Selected("db", "other"), "the option changes nothing else")

	excluded := sel.NewScope(nil, []string{"db.*"}, sel.WithServerTemporaryCollections())
	assert.False(t, excluded.Selected("db", temporary))
}

// An explicit exclusion wins over a temporary-looking name: the application
// may have created the collection under it.
func TestScope_ServerTemporaryNameExplicitlyExcluded(t *testing.T) {
	t.Parallel()

	temporary := "tmp.agg_out.1234"

	excluded := sel.NewScope([]string{"db.*"}, []string{"db." + temporary}, sel.WithServerTemporaryCollections())
	assert.False(t, excluded.Selected("db", temporary))
	assert.True(t, excluded.Selected("db", "tmp.agg_out.5678"))

	noInclude := sel.NewScope(nil, []string{"db." + temporary}, sel.WithServerTemporaryCollections())
	assert.False(t, noInclude.Selected("db", temporary))

	allExcluded := sel.NewScope([]string{"db.report"}, []string{"db.report"}, sel.WithServerTemporaryCollections())
	assert.False(t, allExcluded.HasSelectedCollection("db"), "every exact include of the database is excluded")
	assert.False(t, allExcluded.Selected("db", "tmp.agg_out.5678"))
}
