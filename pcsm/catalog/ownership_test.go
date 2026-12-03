package catalog //nolint:testpackage // Tests the unexported ownership decision core.

import (
	"fmt"
	"maps"
	"testing"

	"github.com/stretchr/testify/assert"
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

// Every combination of resolution, class, selected, afterClone, stale and
// hasCollections is decided: the rows hold the two classes that can act, for
// a drop that is not stale, and the loop adds the two overriding rules.
func TestTargetOwnersSourceDropAction(t *testing.T) {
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
		{CollisionFail, none, false, false, sourceDropUnrecorded, sourceDropUnrecorded},
		{CollisionFail, none, false, true, sourceDropUnrecorded, sourceDropUnrecorded},
		{CollisionFail, none, true, false, sourceDropUnrecorded, sourceDropUnrecorded},
		{CollisionFail, none, true, true, sourceDropUnrecorded, sourceDropUnrecorded},
		{CollisionFail, same, false, false, sourceDropHidden, sourceDropHidden},
		{CollisionFail, same, false, true, sourceDropRelease, sourceDropRelease},
		{CollisionFail, same, true, false, sourceDropCollections, sourceDropCollections},
		{CollisionFail, same, true, true, sourceDropRelease, sourceDropRelease},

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
					drop := sourceDrop{
						pair:           pair,
						selected:       tt.selected,
						afterClone:     tt.afterClone,
						stale:          stale,
						hasCollections: hasCollections,
					}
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

						assert.Equal(t, want, records[class].sourceDropAction(tt.resolution, drop))
					})
				}
			}
		}
	}
}

// Only these actions send a command or change the record.
func TestSourceDropActionsThatAct(t *testing.T) {
	t.Parallel()

	acting := map[sourceDropAction]bool{
		sourceDropCollections:            true,
		sourceDropCollectionsThenRelease: true,
		sourceDropReleaseRecord:          true,
		sourceDropRelease:                true,
	}

	// A target database recorded for another source database never yields
	// one of them.
	for _, resolution := range []CollisionResolution{CollisionFail, CollisionDropDatabases, CollisionDropCollections} {
		for mask := range 16 {
			drop := sourceDrop{
				pair:           databasePair{source: "b", target: "b"},
				selected:       mask&1 != 0,
				afterClone:     mask&2 != 0,
				stale:          mask&4 != 0,
				hasCollections: mask&8 != 0,
			}
			action := targetOwners{"b": "a"}.sourceDropAction(resolution, drop)
			assert.False(t, acting[action], "%s %+v", resolution, drop)
		}
	}
}
