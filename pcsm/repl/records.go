package repl

import "go.mongodb.org/mongo-driver/v2/bson"

// syncRecordedDatabase reconciles one affected name after a gate or DDL.
// Existing stamps, including clone preparation's zero stamp, stay unchanged.
func (r *Repl) syncRecordedDatabase(db string, ts bson.Timestamp) {
	if !r.catalog.IsDatabaseRecorded(db) {
		delete(r.recordedAt, db)

		return
	}

	if _, ok := r.recordedAt[db]; !ok {
		r.recordedAt[db] = ts
	}
}
