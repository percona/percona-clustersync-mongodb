package repl

import (
	"context"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/log"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

// RenameIntoScopeError stops a run under a failing collision resolution: a
// collection the run does not replicate was renamed onto a name it does. The
// documents written before the rename were never copied, and nothing records
// which collection the clone copied, so the run cannot tell whether they are
// on the target. Recovery is a new run.
type RenameIntoScopeError struct {
	From, To catalog.Namespace
}

func (e RenameIntoScopeError) Error() string {
	return "rename of " + e.From.String() + " to " + e.To.String() +
		" moves a collection the run does not replicate into its scope; " +
		"its earlier documents were never copied: start a new run"
}

// renameKind classifies a parsed rename by the source names it carries.
func (r *Repl) renameKind(change *ChangeEvent) sel.RenameKind {
	event := change.Event.(RenameEvent) //nolint:forcetypeassert // DDL parsing supplied the rename body.
	from := change.eventNamespace()
	to := event.OperationDescription.To

	return r.scope.Rename(from.Database, from.Collection, to.Database, to.Collection)
}

// leavesScope reports a rename that, under a failing resolution, only drops
// the run's own collection under the old name: its destination is outside the
// scope and the run writes nothing there.
func (r *Repl) leavesScope(change *ChangeEvent) bool {
	return r.catalog.CollisionResolution().Fails() && r.renameKind(change) == sel.RenameOutOfScope
}

// checkRenameIntoScope fails the run, under a failing resolution, on a rename
// of an unselected collection onto a selected name, inside the clone window
// too: a catalog entry or a record there is no proof the clone copied the
// renamed collection. It parses the rename, which the dispatcher has not
// selected, and returns false after failing the run.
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
// of scope only drops the run's own copy under the old name. A replayed rename
// the target already reflects sends nothing. done reports an outcome that
// needs no further error classification; otherwise err goes through the DDL
// error filter.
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
	if err != nil {
		return false, err //nolint:wrapcheck // classified by applyDDLChange
	}

	lg.Infof("Collection %q has been renamed to %q", change.Namespace, event.OperationDescription.To)

	return true, nil
}
