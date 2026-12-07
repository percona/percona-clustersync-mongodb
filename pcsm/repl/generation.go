package repl

import (
	"encoding/hex"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
)

// UnknownGenerationError stops a run under a failing collision resolution:
// after the clone window, an event of a collection whose source UUID the run
// never saw. Its name alone may belong to another collection, and acting on
// it is how documents of one generation reached another.
type UnknownGenerationError struct {
	Op        OperationType
	Namespace catalog.Namespace
}

func (e UnknownGenerationError) Error() string {
	return "source " + string(e.Op) + " on " + e.Namespace.String() +
		" belongs to a collection the run never created or copied"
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
	// the run never saw, under a failing resolution. The run stops if the
	// event would write to the target, after the target database check, so
	// an occupied database is reported as the collision it is.
	generationUnknown
)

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

// inCloneWindow reports whether change happened before the clone finished:
// it can be older than what the clone copied.
func (r *Repl) inCloneWindow(change *ChangeEvent) bool {
	return !change.ClusterTime.After(r.cloneFinishTS)
}

// matchDDLGeneration matches a parsed DDL event to the generation the target
// holds (ADR 0003). An event without a source UUID (a view, dropDatabase) is
// replayed by name. Inside the clone window:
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
	if change.CollectionUUID == nil || change.OperationType == DropDatabase {
		return generationActs
	}

	current, known := lookupGeneration(uuidMap, change)
	inside := r.inCloneWindow(change)

	switch {
	case change.OperationType == Create:
		if inside && (known || r.createSuperseded(change)) {
			return generationSkipped
		}

		return generationActs

	case known:
		if !inside {
			return generationActs
		}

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

	case inside:
		return generationSkipped

	case !r.catalog.CollisionResolution().Fails():
		return generationActs

	case change.OperationType == Drop:
		if known, ok := r.catalog.CollectionUUID(change.Namespace.Database, change.Namespace.Collection); ok &&
			known != nil {
			return generationActs // a stale phantom drop, suppressed by the drop handler
		}
	}

	return generationUnknown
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

func unknownGeneration(change *ChangeEvent) error {
	return errors.Wrap(UnknownGenerationError{Op: change.OperationType, Namespace: change.Namespace},
		"match source generation")
}

// matchDMLGeneration resolves the target namespace of a DML event by its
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
