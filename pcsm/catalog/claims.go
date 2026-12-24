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

// claimClass classifies the claim on a pair's target database.
type claimClass int

const (
	// claimNone means the target database is not claimed.
	claimNone claimClass = iota
	// claimSame means the target database is claimed for the pair's source
	// database.
	claimSame
	// claimOther means the target database is claimed for another source
	// database.
	claimOther
)

// MappingCollisionError reports two source databases of the migration that resolve
// to one target database at the same time. It fails the migration under every
// collision resolution.
type MappingCollisionError struct {
	// Owner is the source database the target database is claimed for, or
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

// targetClaims maps each claimed target database to its source database.
// It decides every question of target database claims and nothing else:
// it reads no MongoDB and takes no lock, so its caller holds the catalog lock
// while it reads the claims.
type targetClaims map[string]string

// class classifies p by the claims.
func (o targetClaims) class(p databasePair) claimClass {
	owner, recorded := o[p.target]

	switch {
	case !recorded:
		return claimNone
	case owner == p.source:
		return claimSame
	default:
		return claimOther
	}
}

// acquisitionCollision returns the first mapping collision among the pairs one
// operation is about to use: a pair whose target database is claimed for
// another source database, or two pairs with one target database and
// different source databases.
func (o targetClaims) acquisitionCollision(pairs []databasePair) (MappingCollisionError, bool) {
	return firstCollision(o, pairs)
}

// preparationCollision returns the first mapping collision among the pairs of
// a preparation. It does not read existing claims: a preparation discards every
// earlier claim, so only the pairs themselves can collide.
func (targetClaims) preparationCollision(pairs []databasePair) (MappingCollisionError, bool) {
	return firstCollision(nil, pairs)
}

// firstCollision walks pairs in order and returns the first one whose target
// database is claimed for another source database, by an existing claim or an
// earlier pair.
func firstCollision(record targetClaims, pairs []databasePair) (MappingCollisionError, bool) {
	claimed := make(targetClaims, len(pairs))

	for _, p := range pairs {
		for _, owners := range []targetClaims{record, claimed} {
			if owners.class(p) == claimOther {
				return MappingCollisionError{Owner: owners[p.target], Claimant: p.source, Target: p.target}, true
			}
		}

		claimed[p.target] = p.source
	}

	return MappingCollisionError{}, false
}
