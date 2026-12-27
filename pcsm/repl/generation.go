package repl

import (
	"context"
	"encoding/hex"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
)

// UnknownGenerationError stops a migration under a failing collision resolution:
// after the clone window, an event of a collection whose source UUID the migration
// never saw. Its name alone may belong to another collection, and acting on
// it is how documents of one generation reached another.
type UnknownGenerationError struct {
	Op        OperationType
	Namespace catalog.Namespace
}

func (e UnknownGenerationError) Error() string {
	return "source " + string(e.Op) + " on " + e.Namespace.String() +
		" belongs to a collection the migration never created or copied"
}

// generation says how an event that names a collection by source UUID
// relates to the collection the target holds.
type generation int

const (
	// generationActs: act on the event, under change.Namespace.
	generationActs generation = iota
	// generationSkipped: the target already holds what the event made, or
	// the event belongs to a collection gone before the clone listed its
	// inventory.
	generationSkipped
	// generationUnknown: after the clone window, an event of a source UUID
	// the migration never saw, under a failing resolution. The migration
	// fails if the event would write to the target, after the target database
	// check, so an occupied database is reported as the collision it is.
	generationUnknown
)

// matchDDLGeneration matches a parsed DDL event to the generation the target
// holds (ADR 0003). An event without a source UUID (a view, dropDatabase) is
// replayed by name. Inside the clone window:
//   - an event of a view whose name the clone copied a collection under later
//     is skipped;
//   - a create whose UUID the catalog holds under any name was copied by the
//     clone and is skipped, and so is one of a name the clone copied a later
//     generation under;
//   - an event of a known UUID at or before the cluster time the clone
//     captured right before copying that collection is reflected by the copy
//     and is skipped;
//   - a later event of a known UUID acts on the catalog's current name for
//     it; a rename onto the name it already has, or onto a name holding
//     another collection the clone copied after the rename, renames nothing;
//   - an event of an unknown UUID belongs to a collection gone before the
//     inventory and is skipped.
//
// After the window an event of an unknown UUID, other than a create, is
// generationUnknown under the failing resolutions; the dropping ones replay it
// by name. A drop that meets the event's name under another UUID is left to
// the stale phantom drop check.
func (r *Repl) matchDDLGeneration(uuidMap catalog.UUIDMap, change *ChangeEvent) generation {
	if change.OperationType == DropDatabase {
		return generationActs
	}

	inside := r.inCloneWindow(change)

	if change.CollectionUUID == nil {
		return r.matchView(change, inside)
	}

	current, known := lookupGeneration(uuidMap, change)

	switch {
	case change.OperationType == Create:
		return r.matchCreate(change, known, inside)
	case known && inside:
		return r.matchCopiedGeneration(change, current)
	case known:
		return generationActs
	case inside:
		return generationSkipped
	default:
		return r.matchUnknownGeneration(change)
	}
}

// matchCreate skips a create inside the clone window of a collection the clone
// copied, or of one replaced before the copy.
func (r *Repl) matchCreate(change *ChangeEvent, known, inside bool) generation {
	if inside && (known || r.createSuperseded(change)) {
		return generationSkipped
	}

	return generationActs
}

// createSuperseded reports a clone-window create of a name the catalog holds
// under another source UUID, copied by the clone after the create: a later
// generation took the name before the copy, so this create, and every event
// of its generation, is history the copy already passed. It is never a
// movePrimary phantom of the copied collection.
func (r *Repl) createSuperseded(change *ChangeEvent) bool {
	occupant, ok := r.catalog.CollectionUUID(change.Namespace.Database, change.Namespace.Collection)
	if !ok || occupant == nil || change.CollectionUUID == nil || uuidEqual(occupant, change.CollectionUUID) {
		return false
	}

	return !change.ClusterTime.After(
		r.catalog.CollectionAddedAt(change.Namespace.Database, change.Namespace.Collection),
	)
}

// matchView skips an event of a view inside the clone window when the clone
// copied a collection under its name after the event: the collection took the
// name since, and the event must not reach its copy.
func (r *Repl) matchView(change *ChangeEvent, inside bool) generation {
	ns := change.Namespace

	occupant, ok := r.catalog.CollectionUUID(ns.Database, ns.Collection)
	if inside && ok && occupant != nil &&
		!change.ClusterTime.After(r.catalog.CollectionAddedAt(ns.Database, ns.Collection)) {
		return generationSkipped
	}

	return generationActs
}

// matchCopiedGeneration matches an event inside the clone window to the
// collection the catalog holds as current, which has the event's source UUID.
func (r *Repl) matchCopiedGeneration(change *ChangeEvent, current catalog.Namespace) generation {
	if !change.ClusterTime.After(r.catalog.CollectionAddedAt(current.Database, current.Collection)) {
		return generationSkipped // the clone's copy was taken after the event
	}

	if current.Database != change.Namespace.Database || current.Collection != change.Namespace.Collection {
		source := change.Namespace
		change.SourceNamespace = &source
		change.Namespace = catalog.Namespace{Database: current.Database, Collection: current.Collection}
	}

	if change.OperationType == Rename && r.renameSuperseded(change, current) {
		return generationSkipped
	}

	return generationActs
}

// renameSuperseded reports a clone-window rename the target must not apply:
// its destination is already the collection's name, or holds another
// collection the clone copied after the rename, which the rename on the source
// therefore never replaced.
func (r *Repl) renameSuperseded(change *ChangeEvent, current catalog.Namespace) bool {
	to := change.Event.(RenameEvent).OperationDescription.To //nolint:forcetypeassert // DDL parsing supplied it

	if to.Database == current.Database && to.Collection == current.Collection {
		return true
	}

	occupant, ok := r.catalog.CollectionUUID(to.Database, to.Collection)
	if !ok || occupant == nil || uuidEqual(occupant, change.CollectionUUID) {
		return false
	}

	return !change.ClusterTime.After(r.catalog.CollectionAddedAt(to.Database, to.Collection))
}

// matchUnknownGeneration judges an event after the clone window, other than a
// create, whose source UUID the catalog does not hold.
func (r *Repl) matchUnknownGeneration(change *ChangeEvent) generation {
	if !r.catalog.CollisionResolution().Fails() {
		return generationActs
	}

	if change.OperationType == Drop {
		known, ok := r.catalog.CollectionUUID(change.Namespace.Database, change.Namespace.Collection)
		if ok && known != nil {
			return generationActs // a stale phantom drop, suppressed by the drop handler
		}
	}

	return generationUnknown
}

// adoptMovedDMLGeneration runs adoptMovedGeneration for a DML event behind a
// worker barrier. It returns false as its second value when the execution
// must stop.
func (r *Repl) adoptMovedDMLGeneration(ctx context.Context, change *ChangeEvent) (bool, bool) {
	defer r.pool.ReleaseBarrier()

	err := r.pool.Barrier()
	if err != nil {
		if ctx.Err() == nil {
			r.setFailed(err, "Worker error during barrier")
		}

		return false, false
	}

	if ctx.Err() != nil {
		return false, false
	}

	adopted, err := r.adoptMovedGeneration(ctx, change)
	if err != nil {
		if ctx.Err() == nil {
			r.setFailed(err, "Match source generation")
		}

		return false, false
	}

	return adopted, true
}

func unknownGeneration(change *ChangeEvent) error {
	return errors.Wrap(UnknownGenerationError{Op: change.OperationType, Namespace: change.Namespace},
		"match source generation")
}

// matchDMLGeneration resolves the source namespace of a DML event by its
// source UUID (see [Repl.matchDDLGeneration]). An event without a UUID, which
// DML on MongoDB 6.0+ always carries, keeps its own name.
func (r *Repl) matchDMLGeneration(uuidMap catalog.UUIDMap, change *ChangeEvent) (catalog.Namespace, generation) {
	current, known := lookupGeneration(uuidMap, change)

	switch {
	case known:
		return current, generationActs
	case change.CollectionUUID == nil:
		return change.Namespace, generationActs
	case r.inCloneWindow(change):
		return change.Namespace, generationSkipped
	case r.catalog.CollisionResolution().Fails():
		return change.Namespace, generationUnknown
	default:
		// Under the dropping resolutions the event keeps its own name, as
		// before generations were matched.
		return change.Namespace, generationActs
	}
}

// lookupGeneration resolves the source UUID of change in uuidMap. A catalog
// entry without a UUID is never in the map: it is no evidence of a
// generation.
func lookupGeneration(uuidMap catalog.UUIDMap, change *ChangeEvent) (catalog.Namespace, bool) {
	if change.CollectionUUID == nil {
		return catalog.Namespace{}, false
	}

	ns, ok := uuidMap[hex.EncodeToString(change.CollectionUUID.Data)]

	return ns, ok
}

// inCloneWindow reports whether change happened at or before the clone finished:
// it can be older than what the clone copied.
func (r *Repl) inCloneWindow(change *ChangeEvent) bool {
	return !change.ClusterTime.After(r.cloneFinishTS)
}

// adoptMovedGeneration takes the source UUID of a generationUnknown event as
// the new UUID of the collection the catalog holds under the event's name, and
// reports whether it did. movePrimary gives each untracked collection it moves
// a new UUID. MongoDB 8.3 emits no event for it, so the first event of a moved
// collection carries the new UUID; earlier versions leak a create of it, which
// applyDDLChange adopts. The UUID is taken only on a sharded source that
// placed the event's database after the clone window: every drop, rename and
// create of the name since then was seen, while a move inside the window can
// hide those the window skipped. A drop never reaches here for a name the
// catalog holds under a UUID: matchDDLGeneration acts on it.
//
// The caller holds a worker barrier: every event before this one is applied.
// The resume point moves to this event before the catalog takes its UUID, so
// a checkpoint holding the new UUID replays no earlier event of the previous one.
func (r *Repl) adoptMovedGeneration(ctx context.Context, change *ChangeEvent) (bool, error) {
	db, coll := change.Namespace.Database, change.Namespace.Collection

	known, ok := r.catalog.CollectionUUID(db, coll)
	if !r.sourceIsSharded || !ok || known == nil {
		return false, nil
	}

	placed, err := r.placementTime(ctx, db)
	if errors.Is(err, mdb.ErrNotFound) {
		return false, nil
	}

	if err != nil {
		return false, errors.Wrap(err, "read database placement")
	}

	if !placed.After(r.cloneFinishTS) {
		return false, nil
	}

	r.lock.Lock()
	r.advanceCheckpoint(change.ClusterTime)
	r.lock.Unlock()

	r.loggerForEvent(change).Info("Collection moved by movePrimary under a new UUID; updating UUID")
	r.catalog.SetCollectionUUID(ctx, db, coll, change.CollectionUUID)
	r.uuidMap = r.catalog.UUIDMap()

	return true, nil
}
