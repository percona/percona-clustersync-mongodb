package catalog //nolint:testpackage // Tests the unexported ownership decision core.

import (
	"fmt"
	"maps"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMappingCollisionError(t *testing.T) {
	t.Parallel()

	assert.EqualError(t, MappingCollisionError{Owner: "a", Claimant: "b", Target: "b"},
		`mapping collision: source databases "a" and "b" both resolve to target database "b"`)
}

// One pair per position, and a source database named again reuses the pair
// built for it. Pairs are never merged by target database: the mapping
// collision of two source databases must stay visible.
func TestPairsOf(t *testing.T) {
	t.Parallel()

	mapping := map[string]string{"a": "b", "c": "b"}

	for _, tt := range []struct {
		name      string
		sourceDBs []string
		want      []databasePair
		resolved  []string
	}{
		{"none", nil, []databasePair{}, nil},
		{"one", []string{"a"}, []databasePair{{"a", "b"}}, []string{"a"}},
		{
			"rename inside one database",
			[]string{"a", "a"},
			[]databasePair{{"a", "b"}, {"a", "b"}},
			[]string{"a"},
		},
		{
			"rename inside an unmapped database",
			[]string{"x", "x"},
			[]databasePair{{"x", "x"}, {"x", "x"}},
			[]string{"x"},
		},
		{
			"two sources of one target stay two pairs",
			[]string{"a", "c"},
			[]databasePair{{"a", "b"}, {"c", "b"}},
			[]string{"a", "c"},
		},
		{
			"a source and the database its target is named after",
			[]string{"a", "b"},
			[]databasePair{{"a", "b"}, {"b", "b"}},
			[]string{"a", "b"},
		},
		{
			"repeats apart keep their positions",
			[]string{"a", "x", "a", "c", "x"},
			[]databasePair{{"a", "b"}, {"x", "x"}, {"a", "b"}, {"c", "b"}, {"x", "x"}},
			[]string{"a", "x", "c"},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var resolved []string

			got := pairsOf(tt.sourceDBs, func(sourceDB string) databasePair {
				resolved = append(resolved, sourceDB)
				target, mapped := mapping[sourceDB]
				if !mapped {
					target = sourceDB
				}

				return databasePair{source: sourceDB, target: target}
			})

			assert.Equal(t, tt.want, got)
			assert.Equal(t, tt.resolved, resolved, "each source database is resolved once, in order")
		})
	}
}

func TestTargetOwnersClass(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name   string
		record targetOwners
		pair   databasePair
		want   ownerClass
	}{
		{"nil record", nil, databasePair{"a", "b"}, ownerNone},
		{"other target recorded", targetOwners{"c": "a"}, databasePair{"a", "b"}, ownerNone},
		{"recorded for the source", targetOwners{"b": "a"}, databasePair{"a", "b"}, ownerSame},
		{"unmapped, recorded for itself", targetOwners{"a": "a"}, databasePair{"a", "a"}, ownerSame},
		{"recorded for another source", targetOwners{"b": "a"}, databasePair{"b", "b"}, ownerOther},
		{"mapped onto another's target", targetOwners{"b": "b"}, databasePair{"a", "b"}, ownerOther},
		// The record is keyed by target: the source name of a pair is never
		// looked up as a key.
		{"source name is another target", targetOwners{"a": "x"}, databasePair{"a", "b"}, ownerNone},
		// Names compare exactly; case-only variants are left to the server.
		{"target differs by case", targetOwners{"B": "x"}, databasePair{"a", "b"}, ownerNone},
		{"source differs by case", targetOwners{"b": "A"}, databasePair{"a", "b"}, ownerOther},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.record.class(tt.pair))
		})
	}
}

func TestTargetOwnersAcquisitionConflict(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name   string
		record targetOwners
		pairs  []databasePair
		want   *MappingCollisionError
	}{
		{"no pairs", targetOwners{"b": "a"}, nil, nil},
		{"no owner", nil, []databasePair{{"a", "b"}}, nil},
		{"same source", targetOwners{"b": "a"}, []databasePair{{"a", "b"}}, nil},
		{
			"other source",
			targetOwners{"b": "a"},
			[]databasePair{{"b", "b"}},
			&MappingCollisionError{Owner: "a", Claimant: "b", Target: "b"},
		},
		{
			"two sources, one target, no record",
			nil,
			[]databasePair{{"a", "b"}, {"b", "b"}},
			&MappingCollisionError{Owner: "a", Claimant: "b", Target: "b"},
		},
		{
			"two sources, one target, reversed",
			nil,
			[]databasePair{{"b", "b"}, {"a", "b"}},
			&MappingCollisionError{Owner: "b", Claimant: "a", Target: "b"},
		},
		{"one source twice", nil, []databasePair{{"a", "b"}, {"a", "b"}}, nil},
		{"one recorded source twice", targetOwners{"b": "a"}, []databasePair{{"a", "b"}, {"a", "b"}}, nil},
		{"chain a=b,b=c", nil, []databasePair{{"a", "b"}, {"b", "c"}}, nil},
		{"chain with its records", targetOwners{"b": "a", "c": "b"}, []databasePair{{"a", "b"}, {"b", "c"}}, nil},
		{
			"second pair against the record",
			targetOwners{"b": "a"},
			[]databasePair{{"a", "b"}, {"b", "b"}},
			&MappingCollisionError{Owner: "a", Claimant: "b", Target: "b"},
		},
		{
			"first conflict in pair order wins",
			targetOwners{"c": "x"},
			[]databasePair{{"a", "b"}, {"b", "b"}, {"y", "c"}},
			&MappingCollisionError{Owner: "a", Claimant: "b", Target: "b"},
		},
		{
			"record conflict of an earlier pair wins",
			targetOwners{"c": "x"},
			[]databasePair{{"y", "c"}, {"a", "b"}, {"b", "b"}},
			&MappingCollisionError{Owner: "x", Claimant: "y", Target: "c"},
		},
		{"targets differing by case", nil, []databasePair{{"a", "b"}, {"c", "B"}}, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			before := maps.Clone(tt.record)

			got, collides := tt.record.acquisitionConflict(tt.pairs)
			if tt.want == nil {
				assert.False(t, collides)
				assert.Equal(t, MappingCollisionError{}, got)
			} else {
				assert.True(t, collides)
				assert.Equal(t, *tt.want, got)
			}
			assert.Equal(t, before, tt.record, "the decision must not change the record")
		})
	}
}

func TestTargetOwnersPreparationConflict(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name   string
		record targetOwners
		pairs  []databasePair
		want   *MappingCollisionError
	}{
		{"no pairs", nil, nil, nil},
		{"distinct targets", nil, []databasePair{{"a", "a"}, {"b", "b"}}, nil},
		{"chain a=b,b=c", nil, []databasePair{{"a", "b"}, {"b", "c"}}, nil},
		{
			"mapped and unmapped on one target",
			nil,
			[]databasePair{{"a", "b"}, {"b", "b"}},
			&MappingCollisionError{Owner: "a", Claimant: "b", Target: "b"},
		},
		{
			"later pairs collide",
			nil,
			[]databasePair{{"a", "a"}, {"x", "z"}, {"y", "z"}},
			&MappingCollisionError{Owner: "x", Claimant: "y", Target: "z"},
		},
		// A preparation discards earlier records, so they decide nothing.
		{"earlier record for another source", targetOwners{"b": "a"}, []databasePair{{"b", "b"}}, nil},
		{
			"earlier record does not hide a collision among the pairs",
			targetOwners{"b": "a"},
			[]databasePair{{"a", "b"}, {"b", "b"}},
			&MappingCollisionError{Owner: "a", Claimant: "b", Target: "b"},
		},
		{"targets differing by case", nil, []databasePair{{"a", "b"}, {"c", "B"}}, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, collides := tt.record.preparationConflict(tt.pairs)
			if tt.want == nil {
				assert.False(t, collides)
				assert.Equal(t, MappingCollisionError{}, got)
			} else {
				assert.True(t, collides)
				assert.Equal(t, *tt.want, got)
			}
		})
	}
}

// sourceDropAction names what a source dropDatabase does. The catalog decides
// it in [Catalog.ApplySourceDropDatabase] and the collision policy; a test
// tells the actions apart by what the target is sent and by what is left of
// the record and of the catalog entries.
type sourceDropAction int

const (
	// The first five send nothing and change nothing. They differ in why:
	// the target database belongs to another source database, the drop is
	// stale, the database is not recorded, the drop is hidden inside the
	// clone window, or dropColls has nothing to do.
	sourceDropOtherSource sourceDropAction = iota
	sourceDropStale
	sourceDropUnrecorded
	sourceDropHidden
	sourceDropNothing
	// sourceDropCollections drops every collection of the target database
	// and removes the entries of the source database.
	sourceDropCollections
	// sourceDropCollectionsThenRelease does the same, then removes the
	// record.
	sourceDropCollectionsThenRelease
	// sourceDropReleaseRecord removes the record and sends nothing.
	sourceDropReleaseRecord
	// sourceDropRelease drops the target database and removes the record
	// and the entries.
	sourceDropRelease
)

// responses are the target's answers to the commands the action sends to
// target database target.
func (a sourceDropAction) responses(target string) []bson.D {
	switch a {
	case sourceDropCollections, sourceDropCollectionsThenRelease:
		return []bson.D{mockListCollections(target, "orders"), {{"ok", 1}}}
	case sourceDropRelease:
		return []bson.D{{{"ok", 1}}}
	case sourceDropOtherSource, sourceDropStale, sourceDropUnrecorded, sourceDropHidden, sourceDropNothing,
		sourceDropReleaseRecord:
	}

	return nil
}

// commands are the commands the action sends, all to target database target.
func (a sourceDropAction) commands(target string) []sentCommand {
	switch a {
	case sourceDropCollections, sourceDropCollectionsThenRelease:
		return []sentCommand{{"listCollections", target}, {"drop", target}}
	case sourceDropRelease:
		return []sentCommand{{"dropDatabase", target}}
	case sourceDropOtherSource, sourceDropStale, sourceDropUnrecorded, sourceDropHidden, sourceDropNothing,
		sourceDropReleaseRecord:
	}

	return nil
}

// releases reports whether the action removes the record of the target
// database.
func (a sourceDropAction) releases() bool {
	return a == sourceDropCollectionsThenRelease || a == sourceDropReleaseRecord || a == sourceDropRelease
}

// removesEntries reports whether the action removes the catalog entries of
// the source database.
func (a sourceDropAction) removesEntries() bool {
	return a == sourceDropCollections || a == sourceDropCollectionsThenRelease || a == sourceDropRelease
}

// Every combination of resolution, class, selected, afterClone, stale and
// hasCollections is decided: the rows hold the two classes that can act, for
// a drop that is not stale, and the loop adds the two overriding rules. The
// decision is read from what [Catalog.ApplySourceDropDatabase] does.
func TestApplySourceDropDatabaseAction(t *testing.T) {
	t.Parallel()

	const (
		none = ownerNone
		same = ownerSame
	)

	classNames := map[ownerClass]string{ownerNone: "none", ownerSame: "same", ownerOther: "other"}
	pair := databasePair{source: "a", target: "b"}
	records := map[ownerClass]targetOwners{
		ownerNone:  {},
		ownerSame:  {"b": "a"},
		ownerOther: {"b": "x"},
	}

	for _, tt := range []struct {
		resolution           CollisionResolution
		class                ownerClass
		selected, afterClone bool
		// emptied and populated are the actions when the catalog entry of
		// the source database holds no collection and when it holds one.
		emptied, populated sourceDropAction
	}{
		{CollisionFailDatabases, none, false, false, sourceDropUnrecorded, sourceDropUnrecorded},
		{CollisionFailDatabases, none, false, true, sourceDropUnrecorded, sourceDropUnrecorded},
		{CollisionFailDatabases, none, true, false, sourceDropUnrecorded, sourceDropUnrecorded},
		{CollisionFailDatabases, none, true, true, sourceDropUnrecorded, sourceDropUnrecorded},
		{CollisionFailDatabases, same, false, false, sourceDropHidden, sourceDropHidden},
		{CollisionFailDatabases, same, false, true, sourceDropRelease, sourceDropRelease},
		{CollisionFailDatabases, same, true, false, sourceDropCollections, sourceDropCollections},
		{CollisionFailDatabases, same, true, true, sourceDropRelease, sourceDropRelease},

		{CollisionDropDatabases, none, false, false, sourceDropUnrecorded, sourceDropUnrecorded},
		{CollisionDropDatabases, none, false, true, sourceDropUnrecorded, sourceDropUnrecorded},
		{CollisionDropDatabases, none, true, false, sourceDropUnrecorded, sourceDropUnrecorded},
		{CollisionDropDatabases, none, true, true, sourceDropUnrecorded, sourceDropUnrecorded},
		{CollisionDropDatabases, same, false, false, sourceDropHidden, sourceDropHidden},
		{CollisionDropDatabases, same, false, true, sourceDropRelease, sourceDropRelease},
		{CollisionDropDatabases, same, true, false, sourceDropCollections, sourceDropCollections},
		{CollisionDropDatabases, same, true, true, sourceDropRelease, sourceDropRelease},

		{CollisionDropCollections, none, false, false, sourceDropNothing, sourceDropNothing},
		{CollisionDropCollections, none, false, true, sourceDropNothing, sourceDropNothing},
		{CollisionDropCollections, none, true, false, sourceDropCollections, sourceDropCollections},
		{CollisionDropCollections, none, true, true, sourceDropCollections, sourceDropCollections},
		{CollisionDropCollections, same, false, false, sourceDropNothing, sourceDropNothing},
		{CollisionDropCollections, same, false, true, sourceDropReleaseRecord, sourceDropNothing},
		{CollisionDropCollections, same, true, false, sourceDropCollections, sourceDropCollections},
		{
			CollisionDropCollections, same, true, true,
			sourceDropCollectionsThenRelease, sourceDropCollectionsThenRelease,
		},
	} {
		for _, hasCollections := range []bool{false, true} {
			for _, stale := range []bool{false, true} {
				for _, class := range []ownerClass{tt.class, ownerOther} {
					name := fmt.Sprintf("%s/row=%s/class=%s/selected=%t/afterClone=%t/stale=%t/hasCollections=%t",
						tt.resolution, classNames[tt.class], classNames[class],
						tt.selected, tt.afterClone, stale, hasCollections)

					t.Run(name, func(t *testing.T) {
						t.Parallel()

						want := tt.emptied
						if hasCollections {
							want = tt.populated
						}

						switch {
						case class == ownerOther:
							want = sourceDropOtherSource
						case stale:
							want = sourceDropStale
						}

						// A command beyond the action's own fails the drop.
						cat, sent := newMockTargetCatalog(t, tt.resolution,
							mappedResolver(t, map[string]string{pair.source: pair.target}),
							want.responses(pair.target)...)
						cat.targetDBs = maps.Clone(records[class])
						if hasCollections {
							cat.addCollectionToCatalog(t.Context(), pair.source, "orders", false)
						}

						require.NoError(t, cat.ApplySourceDropDatabase(t.Context(), pair.source,
							tt.selected, tt.afterClone, stale))

						wantRecord := maps.Clone(records[class])
						if want.releases() {
							delete(wantRecord, pair.target)
						}

						assert.Equal(t, want.commands(pair.target), sent.all())
						assert.Equal(t, wantRecord, cat.targetDBs)
						assert.Equal(t, hasCollections && !want.removesEntries(),
							cat.CollectionExists(pair.source, "orders"))
					})
				}
			}
		}
	}
}

// A drop of a source database whose target database is recorded for another
// source database never sends a command and never changes the record or the
// entries.
func TestApplySourceDropDatabaseOfOtherSourceNeverActs(t *testing.T) {
	t.Parallel()

	for _, resolution := range allResolutions {
		for mask := range 16 {
			selected, afterClone := mask&1 != 0, mask&2 != 0
			stale, hasCollections := mask&4 != 0, mask&8 != 0
			name := fmt.Sprintf("%s/selected=%t/afterClone=%t/stale=%t/hasCollections=%t",
				resolution, selected, afterClone, stale, hasCollections)

			t.Run(name, func(t *testing.T) {
				t.Parallel()

				// No response is queued: any command fails the drop.
				cat, sent := newMockTargetCatalog(t, resolution, mappedResolver(t, map[string]string{"a": "b"}))
				cat.targetDBs = targetOwners{"b": "a"}
				if hasCollections {
					cat.addCollectionToCatalog(t.Context(), "b", "orders", false)
				}

				require.NoError(t, cat.ApplySourceDropDatabase(t.Context(), "b", selected, afterClone, stale))

				assert.Empty(t, sent.all())
				assert.Equal(t, targetOwners{"b": "a"}, cat.targetDBs)
				assert.Equal(t, hasCollections, cat.CollectionExists("b", "orders"))
			})
		}
	}
}

// CheckMappingCollision classifies the databases of one operation together,
// against each other and the record, and changes nothing: no command, no
// record.
func TestCheckMappingCollision(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name    string
		record  targetOwners
		dbs     []string
		wantErr string
	}{
		{name: "fresh databases that resolve apart", dbs: []string{"a", "c"}},
		{name: "one database twice", dbs: []string{"a", "a"}},
		{
			name: "each other, mapped first", dbs: []string{"a", "b"},
			wantErr: `mapping collision: source databases "a" and "b" both resolve to target database "b"`,
		},
		{
			name: "each other, mapped second", dbs: []string{"b", "a"},
			wantErr: `mapping collision: source databases "b" and "a" both resolve to target database "b"`,
		},
		{
			name: "the record, second database", record: targetOwners{"b": "a"}, dbs: []string{"c", "b"},
			wantErr: `mapping collision: source databases "a" and "b" both resolve to target database "b"`,
		},
		{name: "the record, its own", record: targetOwners{"b": "a"}, dbs: []string{"a", "c"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// No response is queued: any command fails.
			cat, sent := newMockTargetCatalog(t, CollisionDropDatabases, mappedResolver(t, map[string]string{"a": "b"}))
			record := targetOwners{}
			maps.Copy(record, tt.record)
			cat.targetDBs = maps.Clone(record)

			err := cat.CheckMappingCollision(tt.dbs...)

			assert.Empty(t, sent.all())
			assert.Equal(t, record, cat.targetDBs, "the record changed")

			if tt.wantErr == "" {
				require.NoError(t, err)

				return
			}

			require.EqualError(t, err, tt.wantErr)
			assert.True(t, IsTargetDatabaseError(err))
		})
	}
}
