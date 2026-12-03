package catalog

// databasePair is a source database and the target database it resolves to.
// An operation builds its pairs once ([Catalog.pairs]) and uses them from then
// on: the target of a pair is never resolved again.
type databasePair struct {
	source string
	target string
}

// pairsOf returns one pair per position of sourceDBs, in their order. A
// source database named more than once, as by a rename inside one database,
// is resolved once and its pair reused. Pairs are never merged by target
// database: two source databases with one target database stay two pairs,
// which is the mapping collision the pairs are checked for.
func pairsOf(sourceDBs []string, resolve func(sourceDB string) databasePair) []databasePair {
	pairs := make([]databasePair, len(sourceDBs))
	// first is the first position of each source database.
	first := make(map[string]int, len(sourceDBs))

	for i, db := range sourceDBs {
		earlier, seen := first[db]
		if seen {
			pairs[i] = pairs[earlier]

			continue
		}

		first[db] = i
		pairs[i] = resolve(db)
	}

	return pairs
}

// ownerClass says, by the record, whose the target database of a pair is.
type ownerClass int

const (
	// ownerNone means the record does not hold the target database.
	ownerNone ownerClass = iota
	// ownerSame means the target database is recorded for the pair's source
	// database.
	ownerSame
	// ownerOther means the target database is recorded for another source
	// database.
	ownerOther
)

// MappingCollisionError reports two source databases of the run that resolve
// to one target database at the same time. It fails the run under every
// collision resolution.
type MappingCollisionError struct {
	// Owner is the source database the target database is recorded for, or
	// the one named first when both are named by one operation.
	Owner string
	// Claimant is the source database that was about to use the target
	// database too.
	Claimant string
	// Target is the target database both resolve to.
	Target string
}

func (e MappingCollisionError) Error() string {
	return `mapping collision: source databases "` + e.Owner + `" and "` + e.Claimant +
		`" both resolve to target database "` + e.Target + `"`
}

// sourceDropAction is what a source dropDatabase does on the target.
type sourceDropAction int

const (
	// sourceDropNothing does nothing: under [CollisionDropCollections] the
	// filter hides the drop and there is no record to release.
	sourceDropNothing sourceDropAction = iota
	// sourceDropOtherSource does nothing: the target database is recorded
	// for another source database.
	sourceDropOtherSource
	// sourceDropStale does nothing: the drop predates the database's current
	// use.
	sourceDropStale
	// sourceDropUnrecorded does nothing: the run does not use the target
	// database.
	sourceDropUnrecorded
	// sourceDropHidden does nothing: the drop is inside the clone window and
	// the filter hides it.
	sourceDropHidden
	// sourceDropCollections drops every collection of the target database
	// and keeps the record.
	sourceDropCollections
	// sourceDropCollectionsThenRelease drops every collection of the target
	// database, then releases the record.
	sourceDropCollectionsThenRelease
	// sourceDropReleaseRecord releases the record and sends nothing.
	sourceDropReleaseRecord
	// sourceDropRelease sends a real dropDatabase and releases the record.
	sourceDropRelease
)

// sourceDrop holds the facts of one source dropDatabase.
type sourceDrop struct {
	pair databasePair
	// selected: the namespace filter selects the drop.
	selected bool
	// afterClone: the drop is strictly after the clone window.
	afterClone bool
	// stale: the drop predates the source database's current use.
	stale bool
	// hasCollections: the catalog entry of the source database holds a
	// collection.
	hasCollections bool
}

// targetOwners is the record of which source database each target database
// is used for, keyed by target database. It decides every question of target
// database ownership and nothing else: it reads no MongoDB and takes no lock,
// so its caller holds the catalog lock while it reads the record.
type targetOwners map[string]string

// class classifies p by the record.
func (o targetOwners) class(p databasePair) ownerClass {
	owner, recorded := o[p.target]

	switch {
	case !recorded:
		return ownerNone
	case owner == p.source:
		return ownerSame
	default:
		return ownerOther
	}
}

// acquisitionConflict returns the first mapping collision among the pairs one
// operation is about to use: a pair whose target database is recorded for
// another source database, or two pairs with one target database and
// different source databases.
func (o targetOwners) acquisitionConflict(pairs []databasePair) (MappingCollisionError, bool) {
	return firstConflict(o, pairs)
}

// preparationConflict returns the first mapping collision among the pairs of
// a preparation. It does not read the record: a preparation discards every
// earlier record, so only the pairs themselves can collide.
func (targetOwners) preparationConflict(pairs []databasePair) (MappingCollisionError, bool) {
	return firstConflict(nil, pairs)
}

// firstConflict walks pairs in order and returns the first one whose target
// database belongs to another source database, by record or by an earlier
// pair.
func firstConflict(record targetOwners, pairs []databasePair) (MappingCollisionError, bool) {
	claimed := make(targetOwners, len(pairs))

	for _, p := range pairs {
		for _, owners := range []targetOwners{record, claimed} {
			if owners.class(p) == ownerOther {
				return MappingCollisionError{Owner: owners[p.target], Claimant: p.source, Target: p.target}, true
			}
		}

		claimed[p.target] = p.source
	}

	return MappingCollisionError{}, false
}

// sourceDropAction decides what source dropDatabase d does under resolution.
//
// A target database recorded for another source database is never touched,
// whatever else holds. A stale drop does nothing either. Otherwise no record
// and a record for the dropped source database act as "not recorded" and
// "recorded":
//
//   - [CollisionDropCollections]: a selected drop drops the collections; a
//     recorded database is released after the clone window, once the catalog
//     holds no collection of it.
//   - [CollisionFail], [CollisionDropDatabases]: only a recorded database is
//     touched. After the clone window it is dropped and released; inside it a
//     selected drop drops the collections.
func (o targetOwners) sourceDropAction(resolution CollisionResolution, d sourceDrop) sourceDropAction {
	class := o.class(d.pair)

	switch {
	case class == ownerOther:
		return sourceDropOtherSource
	case d.stale:
		return sourceDropStale
	}

	recorded := class == ownerSame

	if resolution == CollisionDropCollections {
		release := recorded && d.afterClone

		switch {
		case d.selected && release:
			return sourceDropCollectionsThenRelease
		case d.selected:
			return sourceDropCollections
		case release && !d.hasCollections:
			return sourceDropReleaseRecord
		default:
			return sourceDropNothing
		}
	}

	switch {
	case !recorded:
		return sourceDropUnrecorded
	case d.afterClone:
		return sourceDropRelease
	case d.selected:
		return sourceDropCollections
	default:
		return sourceDropHidden
	}
}
