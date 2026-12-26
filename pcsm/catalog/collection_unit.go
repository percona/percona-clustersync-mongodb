package catalog

import (
	"bytes"
	"context"
	"slices"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/log"
	"github.com/percona/percona-clustersync-mongodb/mdb"
)

// CollectionClaim is a failColls migration's claim on a target collection or view
// it created: the target UUID read right after the create, which can differ
// from the catalog's source UUID, or the view's definition.
//
// The functions of this file take source namespaces, as the rest of the
// catalog does. A claim is kept, and the target is read and written, under
// the target namespace the source namespace resolves to ([Catalog.targetNS]);
// catalog entries stay keyed by the source namespace.
type CollectionClaim struct {
	UUID *bson.Binary        `bson:"uuid,omitempty"`
	View *mdb.ViewDefinition `bson:"view,omitempty"`
}

// uuidLength is the length of a collection UUID.
const uuidLength = 16

// identified reports whether rec holds exactly one guard: a collection UUID
// (16 bytes of the UUID binary subtype, as the server takes it in
// collectionUUID), or a view definition naming what the view is on.
// Destructive commands use UUID guards where the server accepts them;
// view definitions are compared before sending a command. A claim without
// either would let a drop be sent against whatever holds the name.
func (rec CollectionClaim) identified() bool {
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

// collectionUnitPolicy is failColls: its collision unit is the collection.
// The migration claims target databases to prevent mapping collisions, but
// judges no database occupied. It claims the collections and views it creates;
// the commands admit each name themselves (see the *Owned methods).
type collectionUnitPolicy struct{ claimOnlyPolicy }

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

// ownsCollections reports whether the migration uses failColls collection claims.
func (c *Catalog) ownsCollections() bool {
	return c.resolution == CollisionFailCollections
}

// CollectionClaimed reports whether the migration claims the target name of
// source namespace db.coll. It does not check what the target lists there.
func (c *Catalog) CollectionClaimed(db, coll string) bool {
	_, ok := c.collectionClaim(Namespace{Database: db, Collection: coll})

	return ok
}

// createOwned creates ns under failColls. An unclaimed name must be absent;
// a claimed one the target still holds is already created, as a replayed
// create finds it. The new collection or view is claimed; the caller saves
// the claim before the first write into it.
func (c *Catalog) createOwned(ctx context.Context, ns Namespace, options bson.D) (bool, error) {
	_, err := c.admit(ctx, ns)
	if err != nil {
		return false, err
	}

	state, err := c.listNamespace(ctx, ns)
	if err != nil {
		return false, err
	}

	rec, recorded := c.collectionClaim(ns)

	switch {
	case state.Exists && recorded && holdsClaim(state, rec):
		return false, nil
	case state.Exists && c.takeUnreadCreate(ns):
		// This migration created ns in an attempt that failed before reading its
		// UUID back.
		return true, c.claimCreated(ctx, ns)
	case state.Exists:
		return false, c.collision(ns)
	case recorded:
		// The migration's own collection is gone from the target; its claim goes
		// with it.
		c.deleteCollectionClaim(ns)
	}

	return c.createAndClaim(ctx, ns, options)
}

// takeUnreadCreate reports whether [Catalog.markUnreadCreate] marked ns, and
// removes the mark.
func (c *Catalog) takeUnreadCreate(ns Namespace) bool {
	c.lock.Lock()
	defer c.lock.Unlock()

	_, ok := c.unreadCreates[c.claimKeyOf(ns)]
	delete(c.unreadCreates, c.claimKeyOf(ns))

	return ok
}

// createAndClaim creates ns on the target and claims it. It reports whether the
// collection was created.
func (c *Catalog) createAndClaim(ctx context.Context, ns Namespace, options bson.D) (bool, error) {
	err := c.port.createCollection(ctx, c.targetNS(ns), options)
	if err != nil {
		if mdb.IsNamespaceExists(err) {
			return false, c.collision(ns)
		}

		return false, guardFailed(err)
	}

	err = c.claimCreated(ctx, ns)
	if err != nil && !isCollision(err) {
		c.markUnreadCreate(ns)
	}

	return true, err
}

// isCollision reports a namespace collision: the target was read and holds
// something that isn't the migration's.
func isCollision(err error) bool {
	var collision NamespaceCollisionError

	return errors.As(err, &collision)
}

// markUnreadCreate remembers, in this process only, that the migration created
// ns but could not read its guard back, so a retry claims it instead of meeting
// it as occupied. A restore forgets it: a create without a saved claim is
// then the documented crash-window collision.
func (c *Catalog) markUnreadCreate(ns Namespace) {
	c.lock.Lock()
	defer c.lock.Unlock()

	if c.unreadCreates == nil {
		c.unreadCreates = make(map[string]struct{})
	}

	c.unreadCreates[c.claimKeyOf(ns)] = struct{}{}
}

// ClaimCollection claims ns before a write into it, under failColls:
// an absent name is created with default options and claimed; an unclaimed
// occupied one is a collision. save, when set, saves a new claim before
// returning; on a failed save the claim is removed again.
// Under other resolutions this method does nothing.
func (c *Catalog) ClaimCollection(ctx context.Context, ns Namespace, save bool) error {
	if !c.ownsCollections() {
		return nil
	}

	// The claims are kept under the target namespace: one found for a
	// target database claimed for another source database is not ns's.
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

	return c.saveCollectionClaim(ctx, ns)
}

// saveCollectionClaim saves the claim on ns just made. On error it removes
// the claim again; the collection stays, and a restored migration meets it as a
// collision (see the README's recovery).
func (c *Catalog) saveCollectionClaim(ctx context.Context, ns Namespace) error {
	c.lock.RLock()
	save := c.claimSaver
	c.lock.RUnlock()

	if save == nil {
		return nil
	}

	err := save(ctx)
	if err != nil {
		c.deleteCollectionClaim(ns)

		return &TargetDatabaseError{Err: errors.Wrapf(err, "save claim on target collection %q", c.targetNS(ns))}
	}

	return nil
}

// dropOwned drops a claimed collection or view under failColls, guarded by
// its UUID or view definition. Absence is success; a different occupant is
// a collision.
func (c *Catalog) dropOwned(ctx context.Context, ns Namespace) error {
	_, err := c.admit(ctx, ns)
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

		c.deleteCollectionClaim(ns)
	}

	c.lock.Lock()
	c.deleteCollectionFromCatalog(ctx, ns.Database, ns.Collection)
	c.lock.Unlock()

	return nil
}

// renameOwned renames from onto to under failColls. An unclaimed absent old
// name is skipped; otherwise the old name must be claimed. The new name must
// be absent or claimed. Within one database the server guards collections by
// UUID; a claimed view under the new name is compared and dropped first.
// Across databases the server accepts no UUID guards: the old collection is
// checked, and before dropping a claimed destination the rename's feasibility
// is checked. The destination is dropped with its guard, and the rename may
// not replace anything. The new name's claim keeps the old UUID within a
// database and uses the UUID read back across databases.
func (c *Catalog) renameOwned(ctx context.Context, from, to Namespace) error {
	// Both names are admitted together, the old one first: a mapping
	// collision between their databases is returned before anything is read
	// for either.
	pairs, err := c.admit(ctx, from, to)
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

	c.deleteCollectionClaim(from)
	c.renameCollectionInCatalog(ctx, from.Database, from.Collection, to.Database, to.Collection)

	return nil
}

func (c *Catalog) renameWithinDatabase(
	ctx context.Context, from, to Namespace, fromRec, toRec CollectionClaim, toOwned bool,
) error {
	var dropTarget any = false

	if toOwned {
		var err error

		dropTarget, err = c.clearRenameTarget(ctx, to, toRec)
		if err != nil {
			return err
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

	c.setCollectionClaim(to, fromRec)

	return nil
}

// clearRenameTarget prepares the migration's own collection or view under to for
// a rename onto it, and returns the dropTarget value of the rename.
func (c *Catalog) clearRenameTarget(ctx context.Context, to Namespace, rec CollectionClaim) (any, error) {
	if rec.View == nil {
		return *rec.UUID, nil
	}

	// No UUID overwrite is sent against a view: its definition is compared and
	// it is dropped first.
	return false, c.sendOwnedDrop(ctx, to, rec)
}

// renameApplied tells a guard mismatch of a rename within a database apart:
// the old name gone and the destination holding the old name's UUID is the
// rename itself, applied by an earlier attempt.
func (c *Catalog) renameApplied(ctx context.Context, from, to Namespace, fromRec CollectionClaim) (bool, error) {
	target := c.targetNS(from)

	states, err := c.port.listCollections(ctx, target.db, []string{from.Collection, to.Collection})
	if err != nil {
		return false, &TargetDatabaseError{Err: errors.Wrapf(err, "check target %s", target)}
	}

	return !states[from.Collection].Exists && holdsClaim(states[to.Collection], fromRec), nil
}

func (c *Catalog) renameAcrossDatabases(
	ctx context.Context, from, to Namespace, fromRec, toRec CollectionClaim, toOwned bool,
) error {
	// The server takes no UUID guard across databases: the old name must hold
	// the claimed collection before anything is dropped or moved for it.
	state, err := c.listNamespace(ctx, from)
	if err != nil {
		return err
	}

	if !holdsClaim(state, fromRec) {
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

		// The destination's claim stays until the rename succeeded: a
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

	return c.claimCreated(ctx, to)
}

// dropOwnedIndex drops an index on a claimed collection using its UUID guard.
// An unclaimed absent name has no index to drop; an occupied one is a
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

// refreshViewClaim updates the view claim with the target definition after collMod.
func (c *Catalog) refreshViewClaim(ctx context.Context, ns Namespace) error {
	rec, ok := c.collectionClaim(ns)
	if !ok || rec.View == nil {
		return nil
	}

	return c.claimCreated(ctx, ns)
}

// dropOwnedDatabase applies a source dropDatabase of the source database of
// p under failColls: it drops every collection and view of its target
// database the migration claimed, each with its guard. After the clone window
// it disowns the target database when all guarded drops succeed. Collections
// of other writers in it are untouched; no dropDatabase is ever sent.
// Its caller has decided that the target database is not claimed for another
// source database.
func (c *Catalog) dropOwnedDatabase(ctx context.Context, p databasePair, release bool) error {
	c.lock.RLock()

	// Claims are keyed by target namespace, but the guarded drops and catalog
	// updates take source namespaces.
	var owned []Namespace

	for key := range c.targetColls {
		if name, ok := strings.CutPrefix(key, p.target+"."); ok {
			owned = append(owned, Namespace{Database: p.source, Collection: name})
		}
	}

	c.lock.RUnlock()

	slices.SortFunc(owned, func(a, b Namespace) int { return strings.Compare(a.Collection, b.Collection) })

	// Every guarded drop first; the claims go only once all succeeded, so a
	// replay of a failed disownment judges each name against the set it began
	// with.
	for _, ns := range owned {
		rec, ok := c.collectionClaim(ns)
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
		delete(c.targetColls, c.claimKeyOf(ns))
		c.deleteCollectionFromCatalog(ctx, ns.Database, ns.Collection)
	}
	c.lock.Unlock()

	if !release {
		log.Ctx(ctx).Infof("Collections of database %q created by the migration have been dropped", p.source)

		return nil
	}

	c.lock.Lock()
	delete(c.Databases, p.source)
	delete(c.targetDBs, p.target)

	// A note of a create whose read-back failed is the migration's word for a name
	// in this target database: the next source database to use it meets
	// whatever is there as any other writer's.
	for key := range c.unreadCreates {
		if strings.HasPrefix(key, p.target+".") {
			delete(c.unreadCreates, key)
		}
	}
	c.lock.Unlock()

	log.Ctx(ctx).Infof("Collections of target database %q created by the migration dropped and disowned", p.target)

	return nil
}

// CheckCollections is the clone's start check under failColls: it lists every
// clone inventory name once and fails with one collision naming every occupied
// namespace, before any copy write. It claims nothing: a name absent now can
// be taken before the clone reaches it, and only the migration's own create
// makes a collection claim. Other resolutions check nothing here.
func (c *Catalog) CheckCollections(ctx context.Context, nss []Namespace) error {
	if !c.ownsCollections() {
		return nil
	}

	// byDB groups the names by target database.
	byDB := map[string][]string{}
	for _, ns := range nss {
		target := c.targetNS(ns)
		byDB[target.db] = append(byDB[target.db], target.coll)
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

// collectionClaim returns the migration's claim on source namespace ns. Claims
// are kept under the target namespace, so one in a target database claimed
// for another source database is that database's, not ns's.
func (c *Catalog) collectionClaim(ns Namespace) (CollectionClaim, bool) {
	c.lock.RLock()
	defer c.lock.RUnlock()

	return c.collectionClaimLocked(ns)
}

// listNamespace reads what the target lists under the target namespace of ns.
func (c *Catalog) listNamespace(ctx context.Context, ns Namespace) (mdb.NamespaceState, error) {
	target := c.targetNS(ns)

	states, err := c.port.listCollections(ctx, target.db, []string{target.coll})
	if err != nil {
		return mdb.NamespaceState{}, &TargetDatabaseError{Err: errors.Wrapf(err, "check target %s", target)}
	}

	return states[target.coll], nil
}

// holdsClaim reports whether state is what claim rec identifies.
func holdsClaim(state mdb.NamespaceState, rec CollectionClaim) bool {
	if !state.Exists {
		return false
	}

	if rec.View != nil {
		return state.View && rec.View.Equal(state.Definition)
	}

	return !state.View && state.UUID != nil && rec.UUID != nil &&
		bytes.Equal(state.UUID.Data, rec.UUID.Data)
}

// claimCreated claims ns, which the migration has just created, using what
// the target lists under it now. The caller saves the claim before the
// first write into ns.
func (c *Catalog) claimCreated(ctx context.Context, ns Namespace) error {
	state, err := c.listNamespace(ctx, ns)
	if err != nil {
		return err
	}

	if !state.Exists {
		return &TargetDatabaseError{Err: errors.Errorf("target %s is gone right after its create", c.targetNS(ns))}
	}

	rec := CollectionClaim{UUID: state.UUID}
	if state.View {
		rec = CollectionClaim{View: state.Definition}
	}

	// Listed with nothing to guard with, such as a time-series collection,
	// the name holds something the migration never creates.
	if !rec.identified() {
		return c.collision(ns)
	}

	c.setCollectionClaim(ns, rec)

	return nil
}

// collision is the error of a write into the occupied target collection or
// view of source namespace ns.
func (c *Catalog) collision(ns Namespace) error {
	return collectionCollision(c.targetNS(ns))
}

func (c *Catalog) deleteCollectionClaim(ns Namespace) {
	c.lock.Lock()
	defer c.lock.Unlock()

	delete(c.targetColls, c.claimKeyOf(ns))
}

// claimKeyOf resolves a source namespace to its collection claim key.
func (c *Catalog) claimKeyOf(ns Namespace) string {
	return claimKey(c.targetNS(ns))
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

// occupiedUnlessOwned returns the claim and true when ns is claimed, without
// checking the target. Otherwise it reads ns: an absent name returns false
// with a nil error; an occupied one returns a collision.
func (c *Catalog) occupiedUnlessOwned(ctx context.Context, ns Namespace) (CollectionClaim, bool, error) {
	rec, ok := c.collectionClaim(ns)
	if ok {
		return rec, true, nil
	}

	state, err := c.listNamespace(ctx, ns)
	if err != nil {
		return CollectionClaim{}, false, err
	}

	if state.Exists {
		return CollectionClaim{}, false, c.collision(ns)
	}

	return CollectionClaim{}, false, nil
}

// sendOwnedDrop uses the claim's UUID to guard a collection drop. After a
// mismatch, a listing distinguishes absence (success) from a different
// occupant (a collision). For a view it compares the definition first.
func (c *Catalog) sendOwnedDrop(ctx context.Context, ns Namespace, rec CollectionClaim) error {
	if rec.View != nil {
		state, err := c.listNamespace(ctx, ns)
		if err != nil {
			return err
		}

		if !state.Exists {
			return nil
		}

		if !holdsClaim(state, rec) {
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

func (c *Catalog) setCollectionClaim(ns Namespace, rec CollectionClaim) {
	c.lock.Lock()
	defer c.lock.Unlock()

	c.targetColls[c.claimKeyOf(ns)] = rec
}

// requireOwned admits a change to the options or indexes of ns: a claimed
// collection, without checking its current target state, or a claimed view
// whose definition the target still holds. An unclaimed absent name or a
// claimed view now absent returns false; an occupied name is a collision.
func (c *Catalog) requireOwned(ctx context.Context, ns Namespace) (CollectionClaim, bool, error) {
	_, err := c.admit(ctx, ns)
	if err != nil {
		return CollectionClaim{}, false, err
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

	if !holdsClaim(state, rec) {
		return rec, false, c.collision(ns)
	}

	return rec, true, nil
}

// collectionClaimLocked is collectionClaim for a caller that holds c.lock.
func (c *Catalog) collectionClaimLocked(ns Namespace) (CollectionClaim, bool) {
	p := c.pair(ns.Database)
	if c.targetDBs.class(p) == claimOther {
		return CollectionClaim{}, false
	}

	rec, ok := c.targetColls[claimKey(p.targetNS(ns.Collection))]

	return rec, ok
}

// collectionCollision is the error of a write into occupied target collection
// or view ns.
func collectionCollision(ns targetNamespace) error {
	return &TargetDatabaseError{Err: NamespaceCollisionError{Namespaces: []string{ns.String()}}}
}

// claimKey keys a collection claim by target namespace.
func claimKey(ns targetNamespace) string {
	return ns.db + "." + ns.coll
}
