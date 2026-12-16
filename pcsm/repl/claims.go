package repl

import "go.mongodb.org/mongo-driver/v2/bson"

// syncClaimedDatabase reconciles the stamp of one affected source database
// after a gate or DDL: it keeps a stamp exactly while the migration uses a
// target database for db. Existing stamps, including clone preparation's zero
// stamp, stay unchanged.
func (r *Repl) syncClaimedDatabase(db string, ts bson.Timestamp) {
	if !r.catalog.IsDatabaseClaimed(db) {
		delete(r.claimedAt, db)

		return
	}

	if _, ok := r.claimedAt[db]; !ok {
		r.claimedAt[db] = ts
	}
}
