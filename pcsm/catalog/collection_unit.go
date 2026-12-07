package catalog

import (
	"context"
	"slices"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/log"
	"github.com/percona/percona-clustersync-mongodb/mdb"
)

// CollectionRecord is a failColls run's record of a target collection or view
// it created: the target UUID read right after the create, which can differ
// from the catalog's source UUID, or the view's definition.
//
// The functions of this file take source namespaces, as the rest of the
// catalog does. A record is kept, and the target is read and written, under
// the target namespace the source namespace resolves to ([Catalog.targetNS]);
// catalog entries stay keyed by the source namespace.
type CollectionRecord struct {
	UUID *bson.Binary        `bson:"uuid,omitempty"`
	View *mdb.ViewDefinition `bson:"view,omitempty"`
}

// uuidLength is the length of a collection UUID.
const uuidLength = 16

// identified reports whether rec holds exactly one guard: a collection UUID
// (16 bytes of the UUID binary subtype, as the server takes it in
// collectionUUID), or a view definition naming what the view is on. Every destructive command
// on the run's own name carries that guard; a record without one would let a
// drop be sent against whatever holds the name.
func (rec CollectionRecord) identified() bool {
	switch {
	case rec.UUID != nil && rec.View != nil:
		return false
	case rec.UUID != nil:
		return rec.UUID.Subtype == bson.TypeBinaryUUID && len(rec.UUID.Data) == uuidLength
	case rec.View != nil:
		return rec.View.ViewOn != ""
	default:
		return false
	}
}

type replayKey struct{}

// WithReplay marks ctx as replaying a DDL event that may already have reached
// the target: after a restore, or in a retry after an attempt whose reply was
// lost. Only then does a failColls command take the target holding exactly
// the event's own outcome as already reflected.
func WithReplay(ctx context.Context) context.Context {
	return context.WithValue(ctx, replayKey{}, true)
}

func isReplay(ctx context.Context) bool {
	replay, _ := ctx.Value(replayKey{}).(bool)

	return replay
}

// collectionUnitPolicy is failColls: the run owns only the collections and
// views it created, never a database. The database record only maps the
// target database to its source database; collection admission is done by
// the commands themselves (see the *Owned methods).
type collectionUnitPolicy struct{}

func (collectionUnitPolicy) prepare(_ context.Context, c *Catalog, pairs []databasePair) error {
	return c.recordPairs(pairs...)
}

func (collectionUnitPolicy) admit(_ context.Context, c *Catalog, _ Intent, pair databasePair) error {
	if c.isPairRecorded(pair) {
		return nil
	}

	return c.recordPairs(pair)
}

func (collectionUnitPolicy) sourceDropDatabase(
	ctx context.Context, c *Catalog, pair databasePair, selected, afterClone bool,
) error {
	if !afterClone && !selected {
		log.Ctx(ctx).Debugf("Database %q dropped inside the clone window and excluded; skipped", pair.source)

		return nil
	}

	return c.dropOwnedDatabase(ctx, pair, afterClone)
}

func (collectionUnitPolicy) readsTarget() bool { return true }

func (collectionUnitPolicy) overwritesOnRename(*Catalog, Namespace) bool { return false }

// ownsCollections reports whether the run's collision unit is the collection.
func (c *Catalog) ownsCollections() bool {
	return c.resolution == CollisionFailCollections
}

// recordKey is the key of the record of target namespace ns.
func recordKey(ns Namespace) string {
	return ns.Database + "." + ns.Collection
}

// recordKeyOf is the key of the record of source namespace ns: the record is
// kept under the target namespace.
func (c *Catalog) recordKeyOf(ns Namespace) string {
	return recordKey(c.targetNS(ns))
}

// collision is the error of a write into the occupied target collection or
// view of source namespace ns.
func (c *Catalog) collision(ns Namespace) error {
	return collectionCollision(c.targetNS(ns))
}

// CollectionRecorded reports whether the run recorded creating db.coll.
func (c *Catalog) CollectionRecorded(db, coll string) bool {
	_, ok := c.collectionRecord(Namespace{Database: db, Collection: coll})

	return ok
}

// collectionRecord returns the run's record of source namespace ns. Records
// are kept under the target namespace, so one in a target database recorded
// for another source database is that database's, not ns's.
func (c *Catalog) collectionRecord(ns Namespace) (CollectionRecord, bool) {
	c.lock.RLock()
	defer c.lock.RUnlock()

	return c.collectionRecordLocked(ns)
}

// collectionRecordLocked is collectionRecord for a caller that holds c.lock.
func (c *Catalog) collectionRecordLocked(ns Namespace) (CollectionRecord, bool) {
	p := c.pair(ns.Database)
	if c.targetDBs.class(p) == ownerOther {
		return CollectionRecord{}, false
	}

	rec, ok := c.targetColls[recordKey(Namespace{Database: p.target, Collection: ns.Collection})]

	return rec, ok
}

func (c *Catalog) setCollectionRecord(ns Namespace, rec CollectionRecord) {
	c.lock.Lock()
	defer c.lock.Unlock()

	c.targetColls[c.recordKeyOf(ns)] = rec
}

func (c *Catalog) deleteCollectionRecord(ns Namespace) {
	c.lock.Lock()
	defer c.lock.Unlock()

	delete(c.targetColls, c.recordKeyOf(ns))
}

// guardFailed makes the error of a guarded command final: an unsupported guard
// or an unexpected outcome must never be taken for success or skipped. A
// transient cause stays retryable, since mdb.IsTransient sees through it.
func guardFailed(err error) error {
	if err == nil || IsTargetDatabaseError(err) {
		return err
	}

	return &TargetDatabaseError{Err: err}
}

// collectionCollision is the error of a write into occupied target collection
// or view ns.
func collectionCollision(ns Namespace) error {
	return &TargetDatabaseError{Err: NamespaceCollisionError{Namespaces: []string{ns.String()}}}
}

// listNamespace reads what the target lists under the target namespace of ns.
func (c *Catalog) listNamespace(ctx context.Context, ns Namespace) (mdb.NamespaceState, error) {
	target := c.targetNS(ns)

	states, err := c.port.listCollections(ctx, target.Database, []string{target.Collection})
	if err != nil {
		return mdb.NamespaceState{}, &TargetDatabaseError{Err: errors.Wrapf(err, "check target %s", target)}
	}

	return states[target.Collection], nil
}

// holdsRecord reports whether state is what rec recorded.
func holdsRecord(state mdb.NamespaceState, rec CollectionRecord) bool {
	if !state.Exists {
		return false
	}

	if rec.View != nil {
		return state.View && rec.View.Equal(state.Definition)
	}

	return !state.View && state.UUID != nil && rec.UUID != nil &&
		string(state.UUID.Data) == string(rec.UUID.Data)
}

// recordCreated records ns, which the run has just created: what the target
// lists under it now is the run's. The caller saves the record before the
// first write into ns.
func (c *Catalog) recordCreated(ctx context.Context, ns Namespace) error {
	state, err := c.listNamespace(ctx, ns)
	if err != nil {
		return err
	}

	if !state.Exists {
		return &TargetDatabaseError{Err: errors.Errorf("target %s is gone right after its create", c.targetNS(ns))}
	}

	rec := CollectionRecord{UUID: state.UUID}
	if state.View {
		rec = CollectionRecord{View: state.Definition}
	}

	// Listed with nothing to guard with, such as a time-series collection,
	// the name holds something the run never creates.
	if !rec.identified() {
		return c.collision(ns)
	}

	c.setCollectionRecord(ns, rec)

	return nil
}

// occupiedUnlessOwned reads ns when the run has no record of it. It returns
// the record and true for an owned name; false with a nil error for an absent
// one; a collision for an occupied one.
func (c *Catalog) occupiedUnlessOwned(ctx context.Context, ns Namespace) (CollectionRecord, bool, error) {
	rec, ok := c.collectionRecord(ns)
	if ok {
		return rec, true, nil
	}

	state, err := c.listNamespace(ctx, ns)
	if err != nil {
		return CollectionRecord{}, false, err
	}

	if state.Exists {
		return CollectionRecord{}, false, c.collision(ns)
	}

	return CollectionRecord{}, false, nil
}

// createOwned creates ns under failColls. A name the run did not record must
// be absent; one it recorded and the target still holds is already created,
// as a replayed create finds it. The new collection or view is recorded; the
// caller saves the record before the first write into it.
func (c *Catalog) createOwned(ctx context.Context, ns Namespace, options bson.D) (bool, error) {
	_, err := c.admit(ctx, admission{IntentCreate, ns})
	if err != nil {
		return false, err
	}

	state, err := c.listNamespace(ctx, ns)
	if err != nil {
		return false, err
	}

	rec, recorded := c.collectionRecord(ns)

	switch {
	case state.Exists && recorded && holdsRecord(state, rec):
		return false, nil
	case state.Exists && c.takeUnreadCreate(ns):
		// This run created ns in an attempt that failed before reading its
		// UUID back.
		return true, c.recordCreated(ctx, ns)
	case state.Exists:
		return false, c.collision(ns)
	case recorded:
		// The run's own collection is gone from the target; its record goes
		// with it.
		c.deleteCollectionRecord(ns)
	}

	err = c.port.createCollection(ctx, c.targetNS(ns), options)
	if err != nil {
		if mdb.IsNamespaceExists(err) {
			return false, c.collision(ns)
		}

		return false, guardFailed(err)
	}

	err = c.recordCreated(ctx, ns)
	if err != nil && !isCollision(err) {
		c.markUnreadCreate(ns)
	}

	return true, err
}

// isCollision reports a namespace collision: the target was read and holds
// something that isn't the run's.
func isCollision(err error) bool {
	var collision NamespaceCollisionError

	return errors.As(err, &collision)
}

// markUnreadCreate remembers, in this process only, that the run created ns
// but could not read its UUID back, so a retry records it instead of meeting
// it as occupied. A restore forgets it: a create without a saved record is
// then the documented crash-window collision.
func (c *Catalog) markUnreadCreate(ns Namespace) {
	c.lock.Lock()
	defer c.lock.Unlock()

	if c.unreadCreates == nil {
		c.unreadCreates = make(map[string]struct{})
	}

	c.unreadCreates[c.recordKeyOf(ns)] = struct{}{}
}

func (c *Catalog) takeUnreadCreate(ns Namespace) bool {
	c.lock.Lock()
	defer c.lock.Unlock()

	_, ok := c.unreadCreates[c.recordKeyOf(ns)]
	delete(c.unreadCreates, c.recordKeyOf(ns))

	return ok
}

// ClaimCollection makes ns the run's before a write into it, under failColls:
// an absent name is created with default options and recorded; an occupied
// one the run has no record of is a collision. save, when set, saves the
// record before returning; on a failed save the record is removed again.
// Other resolutions claim nothing.
func (c *Catalog) ClaimCollection(ctx context.Context, ns Namespace, save bool) error {
	if !c.ownsCollections() {
		return nil
	}

	// The records are kept under the target namespace: one found for a
	// target database another source database owns is not ns's.
	err := c.mappingCollision([]databasePair{c.pair(ns.Database)})
	if err != nil {
		return err
	}

	_, owned, err := c.occupiedUnlessOwned(ctx, ns)
	if err != nil || owned {
		return err
	}

	created, err := c.createOwned(ctx, ns, nil)
	if err != nil {
		return err
	}

	if created {
		c.lock.Lock()
		c.addCollectionToCatalog(ctx, ns.Database, ns.Collection, false)
		c.lock.Unlock()
		log.Ctx(ctx).Infof("Created collection %q for its first write", ns)
	}

	if !save {
		return nil
	}

	return c.saveCollectionRecord(ctx, ns)
}

// saveCollectionRecord saves the record of ns just made. On error it removes
// the record again; the collection stays, and a restored run meets it as a
// collision (see the README's recovery).
func (c *Catalog) saveCollectionRecord(ctx context.Context, ns Namespace) error {
	c.lock.RLock()
	save := c.recordSaver
	c.lock.RUnlock()

	if save == nil {
		return nil
	}

	err := save(ctx)
	if err != nil {
		c.deleteCollectionRecord(ns)

		return &TargetDatabaseError{Err: errors.Wrapf(err, "save record of target collection %q", c.targetNS(ns))}
	}

	return nil
}

// requireOwned admits a change to the options or indexes of ns: an owned
// collection, a recorded view whose definition the target still holds, or an
// absent name, which is no change (false). An occupied name is a collision.
func (c *Catalog) requireOwned(ctx context.Context, ns Namespace) (CollectionRecord, bool, error) {
	_, err := c.admit(ctx, admission{IntentModify, ns})
	if err != nil {
		return CollectionRecord{}, false, err
	}

	rec, owned, err := c.occupiedUnlessOwned(ctx, ns)
	if err != nil || !owned {
		return rec, false, err
	}

	if rec.View == nil {
		return rec, true, nil
	}

	state, err := c.listNamespace(ctx, ns)
	if err != nil {
		return rec, false, err
	}

	if !state.Exists {
		return rec, false, nil
	}

	if !holdsRecord(state, rec) {
		return rec, false, c.collision(ns)
	}

	return rec, true, nil
}

// dropOwned drops ns under failColls when it is the run's, guarded by its
// recorded UUID or, for a view, by its recorded definition. An unrecorded
// absent name and an owned one already gone need nothing; an unrecorded
// occupied name, or a recorded one holding something else, is a collision.
func (c *Catalog) dropOwned(ctx context.Context, ns Namespace) error {
	_, err := c.admit(ctx, admission{IntentDrop, ns})
	if err != nil {
		return err
	}

	rec, owned, err := c.occupiedUnlessOwned(ctx, ns)
	if err != nil {
		return err
	}

	if owned {
		err = c.sendOwnedDrop(ctx, ns, rec)
		if err != nil {
			return err
		}

		c.deleteCollectionRecord(ns)
	}

	c.lock.Lock()
	c.deleteCollectionFromCatalog(ctx, ns.Database, ns.Collection)
	c.lock.Unlock()

	return nil
}

// sendOwnedDrop drops the run's own ns. A collection is dropped with its UUID
// guard; a mismatch is told apart by a listing: the name absent means the
// drop took effect, another occupant is a collision. A view has no UUID: its
// definition is compared first.
func (c *Catalog) sendOwnedDrop(ctx context.Context, ns Namespace, rec CollectionRecord) error {
	if rec.View != nil {
		state, err := c.listNamespace(ctx, ns)
		if err != nil {
			return err
		}

		if !state.Exists {
			return nil
		}

		if !holdsRecord(state, rec) {
			return c.collision(ns)
		}

		return guardFailed(c.port.dropCollection(ctx, c.targetNS(ns), nil))
	}

	err := c.port.dropCollection(ctx, c.targetNS(ns), rec.UUID)
	if err == nil || !mdb.IsCollectionUUIDMismatch(err) {
		return guardFailed(err)
	}

	state, err := c.listNamespace(ctx, ns)
	if err != nil {
		return err
	}

	if state.Exists {
		return c.collision(ns)
	}

	return nil
}

// renameOwned renames from onto to under failColls. The old name must be the
// run's (an unrecorded absent one is the NamespaceNotFound of other
// resolutions); the destination must be absent or the run's. Within one
// database the server guards both names by UUID. Across databases it guards
// neither: the rename's feasibility is checked first, the run's destination is
// dropped with its guard, and the rename may not replace anything. The
// destination's record is the old name's UUID within a database and the UUID
// read back across databases.
func (c *Catalog) renameOwned(ctx context.Context, from, to Namespace) error {
	// Both names are admitted together: a mapping collision between their
	// databases is returned before anything is read for either.
	pairs, err := c.admit(ctx, admission{IntentRenameFrom, from}, admission{IntentRenameTo, to})
	if err != nil {
		return err
	}

	fromRec, owned, err := c.occupiedUnlessOwned(ctx, from)
	if err != nil {
		return err
	}

	if !owned {
		log.Ctx(ctx).Warnf("rename of %q: no collection under the old name on the target; skipped", from)

		return nil
	}

	toRec, toOwned, err := c.occupiedUnlessOwned(ctx, to)
	if err != nil {
		return err
	}

	// The server takes UUID guards only within one target database.
	if pairs[0].target == pairs[1].target {
		err = c.renameWithinDatabase(ctx, from, to, fromRec, toRec, toOwned)
	} else {
		err = c.renameAcrossDatabases(ctx, from, to, fromRec, toRec, toOwned)
	}

	if err != nil {
		return err
	}

	c.deleteCollectionRecord(from)
	c.renameCollectionInCatalog(ctx, from.Database, from.Collection, to.Database, to.Collection)

	return nil
}

func (c *Catalog) renameWithinDatabase(
	ctx context.Context, from, to Namespace, fromRec, toRec CollectionRecord, toOwned bool,
) error {
	var dropTarget any = false

	if toOwned {
		if toRec.View != nil {
			// No UUID overwrite is sent against a view: its definition is
			// compared and it is dropped first.
			err := c.sendOwnedDrop(ctx, to, toRec)
			if err != nil {
				return err
			}
		} else {
			dropTarget = *toRec.UUID
		}
	}

	err := c.port.renameCollection(ctx, c.targetNS(from), c.targetNS(to), fromRec.UUID, dropTarget)
	switch {
	case err == nil:
	case mdb.IsNamespaceExists(err) || mdb.IsCommandNotSupportedOnView(err):
		return c.collision(to)
	case mdb.IsCollectionUUIDMismatch(err):
		applied, judgeErr := c.renameApplied(ctx, from, to, fromRec)
		if judgeErr != nil {
			return judgeErr
		}

		if !applied {
			return c.collision(to)
		}
	default:
		return guardFailed(err)
	}

	c.setCollectionRecord(to, fromRec)

	return nil
}

// renameApplied tells a guard mismatch of a rename within a database apart:
// the old name gone and the destination holding the old name's UUID is the
// rename itself, applied by an earlier attempt.
func (c *Catalog) renameApplied(ctx context.Context, from, to Namespace, fromRec CollectionRecord) (bool, error) {
	target := c.targetNS(from)

	states, err := c.port.listCollections(ctx, target.Database, []string{from.Collection, to.Collection})
	if err != nil {
		return false, &TargetDatabaseError{Err: errors.Wrapf(err, "check target %s", target)}
	}

	return !states[from.Collection].Exists && holdsRecord(states[to.Collection], fromRec), nil
}

func (c *Catalog) renameAcrossDatabases(
	ctx context.Context, from, to Namespace, fromRec, toRec CollectionRecord, toOwned bool,
) error {
	// The server takes no UUID guard across databases: the old name must hold
	// the run's collection before anything is dropped or moved for it.
	state, err := c.listNamespace(ctx, from)
	if err != nil {
		return err
	}

	if !holdsRecord(state, fromRec) {
		if !state.Exists {
			return guardFailed(errors.Wrapf(mdb.ErrNotFound, "rename %s to %s: no collection under the old name",
				from, to))
		}

		return c.collision(from)
	}

	if toOwned {
		err = c.port.renameFeasible(ctx, c.targetNS(from), c.targetNS(to))
		if err != nil {
			return &TargetDatabaseError{Err: errors.Wrapf(err, "rename %s to %s", from, to)}
		}

		// The destination's record stays until the rename succeeded: a
		// pending replay judges the destination against it.
		err = c.sendOwnedDrop(ctx, to, toRec)
		if err != nil {
			return err
		}
	}

	err = c.port.renameCollection(ctx, c.targetNS(from), c.targetNS(to), nil, false)
	if err != nil {
		if mdb.IsNamespaceExists(err) || mdb.IsCommandNotSupportedOnView(err) {
			return c.collision(to)
		}

		return guardFailed(err)
	}

	return c.recordCreated(ctx, to)
}

// dropOwnedIndex drops index of the run's own ns with its UUID guard. An
// unrecorded absent name has no index to drop; an occupied one is a
// collision, and so is a guard mismatch: absence settles only a drop.
func (c *Catalog) dropOwnedIndex(ctx context.Context, ns Namespace, index string) error {
	rec, owned, err := c.requireOwned(ctx, ns)
	if err != nil || !owned {
		return err
	}

	err = c.port.dropIndex(ctx, c.targetNS(ns), index, rec.UUID)
	switch {
	case err == nil, mdb.IsIndexNotFound(err):
		return nil
	case mdb.IsCollectionUUIDMismatch(err):
		return c.collision(ns)
	default:
		return guardFailed(err)
	}
}

// refreshViewRecord records the definition the target holds for the run's own
// view ns after a collMod changed it.
func (c *Catalog) refreshViewRecord(ctx context.Context, ns Namespace) error {
	rec, ok := c.collectionRecord(ns)
	if !ok || rec.View == nil {
		return nil
	}

	return c.recordCreated(ctx, ns)
}

// dropOwnedDatabase applies a source dropDatabase of the source database of
// p under failColls: it drops every collection and view of its target
// database the run created, each with its guard, and after the clone window
// releases the target database when all are gone. Collections of other
// writers in it are untouched; no dropDatabase is ever sent. Its caller has
// decided that the target database is not recorded for another source
// database.
func (c *Catalog) dropOwnedDatabase(ctx context.Context, p databasePair, release bool) error {
	c.lock.RLock()

	// owned are source namespaces: the records are kept under the target
	// database, the catalog entries under the source database.
	var owned []Namespace

	for key := range c.targetColls {
		if name, ok := strings.CutPrefix(key, p.target+"."); ok {
			owned = append(owned, Namespace{Database: p.source, Collection: name})
		}
	}

	c.lock.RUnlock()

	slices.SortFunc(owned, func(a, b Namespace) int { return strings.Compare(a.Collection, b.Collection) })

	// Every guarded drop first; the records go only once all succeeded, so a
	// replay of a failed release judges each name against the set it began
	// with.
	for _, ns := range owned {
		rec, ok := c.collectionRecord(ns)
		if !ok {
			continue
		}

		err := c.sendOwnedDrop(ctx, ns, rec)
		if err != nil {
			return err
		}
	}

	c.lock.Lock()
	for _, ns := range owned {
		delete(c.targetColls, c.recordKeyOf(ns))
		c.deleteCollectionFromCatalog(ctx, ns.Database, ns.Collection)
	}
	c.lock.Unlock()

	if !release {
		log.Ctx(ctx).Infof("Collections of database %q created by the run have been dropped", p.source)

		return nil
	}

	c.lock.Lock()
	delete(c.Databases, p.source)
	delete(c.targetDBs, p.target)

	// A note of a create whose read-back failed is the run's word for a name
	// in this target database: the next source database to use it meets
	// whatever is there as any other writer's.
	for key := range c.unreadCreates {
		if strings.HasPrefix(key, p.target+".") {
			delete(c.unreadCreates, key)
		}
	}
	c.lock.Unlock()

	log.Ctx(ctx).Infof("Collections of target database %q created by the run dropped and released", p.target)

	return nil
}

// CheckCollections is the clone's start check under failColls: it lists every
// inventory name once and fails with one collision naming every occupied
// namespace, before any copy write. It records nothing: a name absent now can
// be taken before the clone reaches it, and only the run's own create makes a
// record. Other resolutions check nothing here.
func (c *Catalog) CheckCollections(ctx context.Context, nss []Namespace) error {
	if !c.ownsCollections() {
		return nil
	}

	// byDB groups the names by target database.
	byDB := map[string][]string{}
	for _, ns := range nss {
		target := c.targetNS(ns)
		byDB[target.Database] = append(byDB[target.Database], target.Collection)
	}

	var occupied []string

	for db, colls := range byDB {
		states, err := c.port.listCollections(ctx, db, colls)
		if err != nil {
			return &TargetDatabaseError{Err: errors.Wrapf(err, "check target collections of %q", db)}
		}

		for _, coll := range colls {
			if states[coll].Exists {
				occupied = append(occupied, db+"."+coll)
			}
		}
	}

	if len(occupied) == 0 {
		return nil
	}

	slices.Sort(occupied)

	return &TargetDatabaseError{Err: NamespaceCollisionError{Namespaces: occupied}}
}
