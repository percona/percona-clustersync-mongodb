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
