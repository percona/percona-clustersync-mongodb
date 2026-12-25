package repl

import (
	"context"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/log"
	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

// RenameIntoScopeError stops a migration under a failing collision resolution:
// a collection outside its scope was renamed onto an in-scope name. Documents
// written before the rename may never have been copied, and the migration
// cannot prove that the clone copied them under the selected name.
// Recovery requires a new migration.
type RenameIntoScopeError struct {
	From, To catalog.Namespace
}

func (e RenameIntoScopeError) Error() string {
	return "rename of " + e.From.String() + " to " + e.To.String() +
		" moves a collection the migration does not replicate into its scope; " +
		"its earlier documents were never copied: start a new migration"
}

// leavesScope reports a rename that, under a failing resolution, only drops
// the migration's own collection under the old name: its destination is
// outside the scope and the migration writes nothing there.
func (r *Repl) leavesScope(change *ChangeEvent) bool {
	return r.catalog.CollisionResolution().Fails() && r.renameKind(change) == sel.RenameOutOfScope
}

// checkRenameIntoScope fails the migration, under a failing resolution, on a
// rename of an unselected collection onto a selected name, inside the clone
// window too: a catalog entry or a claim there is no proof the clone copied
// the renamed collection. It parses the rename, which the dispatcher has not
// selected, and returns false after failing the migration.
func (r *Repl) checkRenameIntoScope(change *ChangeEvent) bool {
	if change.OperationType != Rename || !r.catalog.CollisionResolution().Fails() {
		return true
	}

	err := parseChangeEvent(change.RawData, change)
	if err != nil {
		r.setFailed(err, "Parse DDL event")

		return false
	}

	if r.renameKind(change) != sel.RenameIntoScope {
		return true
	}

	event := change.Event.(RenameEvent) //nolint:forcetypeassert // parsed above
	r.setFailed(errors.Wrap(RenameIntoScopeError{From: change.Namespace, To: event.OperationDescription.To},
		string(change.OperationType)), "Rename into scope")

	return false
}

// applyRename applies a rename event. Under a failing resolution a rename out
// of scope only drops the migration's own copy under the old name. A replayed
// rename the target already reflects sends nothing. done reports an outcome
// that needs no further error classification; otherwise err goes through the
// DDL error filter.
func (r *Repl) applyRename(ctx context.Context, change *ChangeEvent, replay *PendingDDL) (bool, error) {
	lg := log.Ctx(ctx)
	event := change.Event.(RenameEvent) //nolint:forcetypeassert // DDL parsing supplied the rename body.

	if r.leavesScope(change) {
		err := r.catalog.DropCollection(ctx, change.Namespace.Database, change.Namespace.Collection)
		if err != nil {
			return false, err //nolint:wrapcheck // classified by applyDDLChange
		}

		lg.Warnf("Collection %q was renamed to %q, outside the replicated namespaces; "+
			"its copy on the target was dropped", change.eventNamespace(), event.OperationDescription.To)

		return true, nil
	}

	reflected, err := r.renameReflected(ctx, change, replay)
	if err != nil || reflected {
		return true, err
	}

	err = r.catalog.Rename(ctx,
		change.Namespace.Database,
		change.Namespace.Collection,
		event.OperationDescription.To.Database,
		event.OperationDescription.To.Collection)
	if mdb.IsNamespaceNotFound(err) {
		return true, r.renameSourceMissing(ctx, change)
	}

	if err != nil {
		return false, err //nolint:wrapcheck // classified by applyDDLChange
	}

	lg.Infof("Collection %q has been renamed to %q", change.Namespace, event.OperationDescription.To)

	return true, nil
}

// renameSourceMissing settles a rename whose old name the target no longer
// lists when it is sent, against the target state saved with the pending
// event: an attempt whose reply was lost may have applied it. Applied, the
// catalog and its claims follow it; not there before either, nothing is
// renamed, as before; anything else fails the migration.
func (r *Repl) renameSourceMissing(ctx context.Context, change *ChangeEvent) error {
	r.lock.Lock()
	pending := r.pending
	r.lock.Unlock()

	if pending == nil || len(pending.Pre) != renamePreStates {
		log.Ctx(ctx).Warnf("rename of %q: no collection under the old name on the target; skipped",
			change.Namespace)

		return nil
	}

	outcome, err := r.judgeRename(ctx, pending)
	if err != nil {
		return errors.Wrap(err, string(change.OperationType))
	}

	if outcome == renameNotStarted {
		if pending.Pre[0].State.Exists {
			return errors.Wrapf(ErrAmbiguousRename, "%s: the old name is listed but the rename did not find it",
				pending)
		}

		log.Ctx(ctx).Warnf("rename of %q: no collection under the old name on the target; skipped",
			change.Namespace)

		return nil
	}

	event := change.Event.(RenameEvent) //nolint:forcetypeassert // DDL parsing supplied the rename body.

	err = r.catalog.ReconcileRename(ctx, change.Namespace.Database, change.Namespace.Collection,
		event.OperationDescription.To.Database, event.OperationDescription.To.Collection)
	if err != nil {
		return errors.Wrap(err, string(change.OperationType))
	}

	log.Ctx(ctx).Infof("Rename of %q to %q was applied by an earlier attempt", change.Namespace,
		event.OperationDescription.To)

	return nil
}

// renameKind classifies a parsed rename by the source names it carries.
func (r *Repl) renameKind(change *ChangeEvent) sel.RenameKind {
	event := change.Event.(RenameEvent) //nolint:forcetypeassert // DDL parsing supplied the rename body.
	from := change.eventNamespace()
	to := event.OperationDescription.To

	return r.resolver.Scope().Rename(from.Database, from.Collection, to.Database, to.Collection)
}
