package repl

import (
	"context"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/log"
	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
)

// PendingDDL is a DDL event saved before it is sent to the target:
// the checkpoint holding it resumes right before the event, so after a restore
// it is the first event replayed, and Pre is the target state it acted on.
type PendingDDL struct {
	Op          OperationType  `bson:"op"`
	ClusterTime bson.Timestamp `bson:"ts"`
	DB          string         `bson:"db"`
	Coll        string         `bson:"coll,omitempty"`
	ToDB        string         `bson:"toDb,omitempty"`
	ToColl      string         `bson:"toColl,omitempty"`
	// Source is the event's own namespace when it acts on DB.Coll, the
	// catalog's current name for its source UUID, instead.
	Source *catalog.Namespace `bson:"source,omitempty"`
	// Pre is what the target listed under the names the event acts on, read
	// at the event's barrier before it was sent: for a rename, the old name
	// first and the destination second.
	Pre []TargetNamespace `bson:"pre,omitempty"`
}

// TargetNamespace is what the target listed under one name.
type TargetNamespace struct {
	DB    string             `bson:"db"`
	Coll  string             `bson:"coll"`
	State mdb.NamespaceState `bson:"state"`
}

// matchesHeader compares the parts of change every event header carries.
func (p *PendingDDL) matchesHeader(change *ChangeEvent) bool {
	ns := catalog.Namespace{Database: p.DB, Collection: p.Coll}
	if p.Source != nil {
		ns = *p.Source
	}

	event := change.eventNamespace()

	return p.Op == change.OperationType && p.ClusterTime == change.ClusterTime &&
		ns.Database == event.Database && ns.Collection == event.Collection
}

// matches reports whether the parsed change is the redelivery of the pending
// event. Events are compared by cluster time, type and names, not by their
// _id: an event's _id changes form between server versions.
func (p *PendingDDL) matches(change *ChangeEvent) bool {
	if !p.matchesHeader(change) {
		return false
	}

	if change.OperationType != Rename {
		return true
	}

	event, ok := change.Event.(RenameEvent)

	return ok && p.ToDB == event.OperationDescription.To.Database &&
		p.ToColl == event.OperationDescription.To.Collection
}

func (p *PendingDDL) String() string {
	ns := catalog.Namespace{Database: p.DB, Collection: p.Coll}.String()
	if p.Op == Rename {
		ns += " -> " + catalog.Namespace{Database: p.ToDB, Collection: p.ToColl}.String()
	}

	return fmt.Sprintf("%s %s at %d.%d", p.Op, ns, p.ClusterTime.T, p.ClusterTime.I)
}

// renamePreStates is the length of [PendingDDL.Pre] of a rename: the old name,
// then the new one.
const renamePreStates = 2

// newPendingDDL describes change before it is sent. A rename also reads the
// target state of both names, under every collision resolution: after a crash
// inside the rename, names alone cannot tell not started, applied and partial
// apart.
func (r *Repl) newPendingDDL(ctx context.Context, change *ChangeEvent) (*PendingDDL, error) {
	pending := &PendingDDL{
		Op:          change.OperationType,
		ClusterTime: change.ClusterTime,
		DB:          change.Namespace.Database,
		Coll:        change.Namespace.Collection,
		Source:      change.SourceNamespace,
	}

	if change.OperationType != Rename {
		return pending, nil
	}

	event := change.Event.(RenameEvent) //nolint:forcetypeassert // DDL parsing supplied the rename body.
	pending.ToDB = event.OperationDescription.To.Database
	pending.ToColl = event.OperationDescription.To.Collection

	oldState, newState, err := r.renameStates(ctx, pending)
	if err != nil {
		return nil, err
	}

	pending.Pre = []TargetNamespace{
		{DB: pending.DB, Coll: pending.Coll, State: oldState},
		{DB: pending.ToDB, Coll: pending.ToColl, State: newState},
	}

	return pending, nil
}

// renamedInto reports whether the destination, now in state, holds what the
// rename moved. A rename within a database keeps the collection; one across
// databases makes a new collection, so the destination must only have changed.
func (p *PendingDDL) renamedInto(state mdb.NamespaceState) bool {
	if !state.Exists {
		return false
	}

	if p.DB == p.ToDB {
		return state.SameAs(p.Pre[0].State)
	}

	return !state.SameAs(p.Pre[1].State)
}

// ddlTargetDatabases returns the source database names whose resolved target
// databases a parsed DDL event may send a command to, and whether it may send
// anything at all. A command's databases are checked before the event is saved,
// so no claim save runs while the event is being applied. The names mean nothing
// when nothing is sent. A source dropDatabase follows its own disownment rules and
// gates nothing.
func (r *Repl) ddlTargetDatabases(change *ChangeEvent) ([]string, bool) {
	db := change.Namespace.Database

	switch change.OperationType { //nolint:exhaustive // The other events send nothing to the target.
	case Create:
		event := change.Event.(CreateEvent) //nolint:forcetypeassert // DDL parsing supplied the create body.

		// A create leaked by a movePrimary is catalog bookkeeping only.
		return []string{db}, !event.IsTimeseries() && !r.isMovePrimaryCreate(change)

	case Drop:
		return []string{db}, !r.isMovePrimaryDrop(change)

	case DropDatabase:
		return nil, true

	case CreateIndexes:
		event := change.Event.(CreateIndexesEvent) //nolint:forcetypeassert // DDL parsing supplied the createIndexes body.

		return []string{db}, slices.ContainsFunc(event.OperationDescription.Indexes,
			func(index *mdb.IndexSpecification) bool { return index.Name != catalog.IDIndex })

	case DropIndexes:
		return []string{db}, true

	case Modify:
		event := change.Event.(ModifyEvent) //nolint:forcetypeassert // DDL parsing supplied the modify body.

		return []string{db}, modifySends(&event.OperationDescription)

	case Rename:
		return r.renameTargetDatabases(change), true

	case ShardCollection:
		return []string{db}, r.targetIsSharded
	}

	return nil, false
}

// modifySends reports whether doModify sends a command for opts, or has to be
// saved as if it did. An index change sends none: it is recorded in the catalog
// and applied at finalize. A new TTL is saved nevertheless: finalizing with the old
// one makes the target delete documents written after the change.
func modifySends(opts *modifyOpDesc) bool {
	if opts.ChangeStreamPreAndPostImages != nil ||
		opts.Validator != nil || opts.ValidationLevel != nil || opts.ValidationAction != nil {
		return true
	}

	switch {
	case opts.Index != nil:
		return opts.Index.ExpireAfterSeconds != nil
	case opts.CappedSize != nil || opts.CappedMax != nil:
		return true
	case opts.ViewOn != "":
		return !strings.HasPrefix(opts.ViewOn, catalog.TimeseriesPrefix)
	}

	return false
}

// renameTargetDatabases returns the database of the old name and, when the
// rename moves the collection to another database in scope, that one.
func (r *Repl) renameTargetDatabases(change *ChangeEvent) []string {
	db := change.Namespace.Database

	//nolint:forcetypeassert // DDL parsing supplied the rename body.
	to := change.Event.(RenameEvent).OperationDescription.To.Database
	if to == db || r.leavesScope(change) {
		return []string{db}
	}

	return []string{db, to}
}

// saveCheckpoint has the migration's checkpoint saved and returns once the
// save is acknowledged. Without a saver (unit tests) nothing is saved.
func (r *Repl) saveCheckpoint(ctx context.Context) error {
	r.lock.Lock()
	save := r.saver
	r.lock.Unlock()

	if save == nil {
		return nil
	}

	err := save(ctx)

	return errors.Wrap(err, "save checkpoint")
}

// cloneRaw copies a resume token out of a buffer that is written again.
func cloneRaw(raw bson.Raw) bson.Raw {
	if raw == nil {
		return nil
	}

	return append(bson.Raw(nil), raw...)
}

// renameReflected judges a replayed rename against the target. One the target
// already reflects only moves its catalog entry and reports true; on a first
// delivery, or one not started, the rename is to be sent.
func (r *Repl) renameReflected(ctx context.Context, change *ChangeEvent, replay *PendingDDL) (bool, error) {
	if replay == nil {
		return false, nil
	}

	outcome, err := r.judgeRename(ctx, replay)
	if err != nil {
		return false, errors.Wrap(err, string(change.OperationType))
	}

	if outcome != renameApplied {
		return false, nil
	}

	event := change.Event.(RenameEvent) //nolint:forcetypeassert // DDL parsing supplied the rename body.

	err = r.catalog.ReconcileRename(ctx, change.Namespace.Database, change.Namespace.Collection,
		event.OperationDescription.To.Database, event.OperationDescription.To.Collection)
	if err != nil {
		return false, errors.Wrap(err, string(change.OperationType))
	}

	log.Ctx(ctx).Infof("Replayed rename of %q to %q already reflected on the target",
		change.Namespace, event.OperationDescription.To)

	return true, nil
}

// renameStates reads what the target lists under both names of a rename, in
// one listing when they share a database.
func (r *Repl) renameStates(ctx context.Context, p *PendingDDL) (mdb.NamespaceState, mdb.NamespaceState, error) {
	if p.DB == p.ToDB {
		states, err := r.catalog.TargetNamespaceStates(ctx, p.DB, p.Coll, p.ToColl)
		if err != nil {
			return mdb.NamespaceState{}, mdb.NamespaceState{}, errors.Wrapf(err, "read target state of %s", p)
		}

		return states[p.Coll], states[p.ToColl], nil
	}

	oldState, err := r.catalog.TargetNamespaceStates(ctx, p.DB, p.Coll)
	if err != nil {
		return mdb.NamespaceState{}, mdb.NamespaceState{}, errors.Wrapf(err, "read target state of %s", p)
	}

	newState, err := r.catalog.TargetNamespaceStates(ctx, p.ToDB, p.ToColl)
	if err != nil {
		return mdb.NamespaceState{}, mdb.NamespaceState{}, errors.Wrapf(err, "read target state of %s", p)
	}

	return oldState[p.Coll], newState[p.ToColl], nil
}

// renameOutcome is what the target shows about a replayed rename.
type renameOutcome int

const (
	// renameNotStarted: both names as the pre-state saved them.
	renameNotStarted renameOutcome = iota
	// renameApplied: the old name is gone and the destination holds what the
	// rename put there.
	renameApplied
)

// ErrAmbiguousRename is returned for a replayed rename whose outcome the
// target cannot prove from its saved pre-state and current listings. A
// partial cross-database rename is one such outcome; guessing can lose data.
var ErrAmbiguousRename = errors.New("replayed rename has an ambiguous outcome on the target")

// judgeRename compares the target now with the pre-state saved before the
// rename was first sent. A same-database rename keeps the collection's UUID;
// a cross-database rename gives the destination a new one and publishes it
// before it drops the old name.
func (r *Repl) judgeRename(ctx context.Context, pending *PendingDDL) (renameOutcome, error) {
	if len(pending.Pre) != renamePreStates {
		return 0, errors.Errorf("pending %s has no saved target state", pending)
	}

	preOld, preNew := pending.Pre[0].State, pending.Pre[1].State

	oldNow, newNow, err := r.renameStates(ctx, pending)
	if err != nil {
		return 0, err
	}

	switch {
	case oldNow.SameAs(preOld) && newNow.SameAs(preNew):
		return renameNotStarted, nil

	case oldNow.SameAs(preOld) && !newNow.Exists:
		// The destination was cleared for the rename, which has not run.
		return renameNotStarted, nil

	case preOld.Exists && !oldNow.Exists && pending.renamedInto(newNow):
		return renameApplied, nil
	}

	return 0, errors.Wrapf(ErrAmbiguousRename,
		"%s: before %s, now %s", pending, describeStates(preOld, preNew), describeStates(oldNow, newNow))
}

func describeStates(oldName, newName mdb.NamespaceState) string {
	return "old " + describeState(oldName) + ", destination " + describeState(newName)
}

func describeState(s mdb.NamespaceState) string {
	switch {
	case !s.Exists:
		return "absent"
	case s.View:
		return "view"
	case s.UUID == nil:
		return "present"
	default:
		return "uuid " + hex.EncodeToString(s.UUID.Data)
	}
}
