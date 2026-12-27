package catalog

import (
	"context"
	"slices"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/log"
	"github.com/percona/percona-clustersync-mongodb/mdb"
)

// IndexUnsuccessfulType describes why an index ended up unsuccessful at finalize time.
type IndexUnsuccessfulType string

const (
	// IndexFailed means the index failed to create on the target cluster.
	IndexFailed IndexUnsuccessfulType = "failed"
	// IndexIncomplete means the index was seen building on the source.
	IndexIncomplete IndexUnsuccessfulType = "incomplete"
	// IndexInconsistent means the index was inconsistent across shards on the source cluster.
	IndexInconsistent IndexUnsuccessfulType = "inconsistent"
)

const (
	finalizeReasonNoLongerPresent         = "no longer present on source"
	finalizeReasonSourceIndexBuilding     = "index is still building on one or more source shards"
	finalizeReasonSourceIndexInconsistent = "index is missing on one or more source shards"
)

// UnsuccessfulIndex describes an index that did not complete cleanly during the migration
// and was not recovered during finalize.
type UnsuccessfulIndex struct {
	// Namespace is the source namespace of the index.
	Namespace string
	// TargetNamespace is the namespace of the index on the target. It is set
	// only when the source database has another name on the target.
	TargetNamespace string
	Name            string
	Keys            bson.Raw
	Type            IndexUnsuccessfulType
	Reason          string
}

// finalizeUnsuccessfulIndexes finalizes indexes that were unsuccessful during
// the migration. Failed entries are recreated from their stored specs. Other
// entries are recreated from their current source specs only after current
// source state confirms that they are complete and consistent.
//
// The source checks and recreate are not atomic: change replication is
// paused, but source DDL is not blocked, so the current-source-state decision
// is best-effort.
func (c *Catalog) finalizeUnsuccessfulIndexes(ctx context.Context, targets []finalizeTarget) []UnsuccessfulIndex {
	log.Ctx(ctx).Info("Finalizing unsuccessful indexes")

	var report []UnsuccessfulIndex

	for _, entry := range targets {
		unsuccessful, ok := c.finalizeUnsuccessfulIndex(ctx, entry)
		if !ok {
			report = append(report, unsuccessful)
		}
	}

	return report
}

// finalizeUnsuccessfulIndex recreates one index on the target and returns true,
// or returns its report entry when it was not recreated.
func (c *Catalog) finalizeUnsuccessfulIndex(ctx context.Context, entry finalizeTarget) (UnsuccessfulIndex, bool) {
	db, coll, index := entry.ns.Database, entry.ns.Collection, entry.index

	// db keys the catalog and names the source database every probe
	// below reads. Only the recreate addresses the target database.
	p := c.pair(db)
	lg := p.withTargetNS(log.Ctx(ctx).With(log.NS(db, coll)), coll)

	unsuccessful := UnsuccessfulIndex{
		Namespace:       db + "." + coll,
		TargetNamespace: p.targetNSForReport(coll),
		Name:            index.Name,
		Keys:            index.KeysDocument,
		Type:            index.unsuccessfulType(),
	}

	spec := index.IndexSpecification
	if unsuccessful.Type == IndexFailed {
		lg.Infof("Index %s on %s.%s failed to create during the migration, trying to recreate it",
			index.Name, db, coll)
	} else {
		spec, unsuccessful.Type, unsuccessful.Reason = c.validSourceIndex(ctx, entry, unsuccessful.Type)
		if spec == nil {
			lg.Warnf("Index %s on %s.%s was not recreated during finalize: %s",
				index.Name, db, coll, unsuccessful.Reason)

			return unsuccessful, false
		}

		lg.Infof("Index %s on %s.%s is valid on source, trying to recreate it",
			index.Name, db, coll)
	}

	target := c.targetHandle(p)
	recreate := func(ctx context.Context) error {
		// The catalog keeps spec as it is; see targetIndexSpec.
		err := target.RunCommand(ctx, bson.D{
			{"createIndexes", coll},
			{writeConcernOption, bson.D{{"w", majorityWriteConcern}}},
			{"indexes", bson.A{p.targetIndexSpec(spec, coll)}},
		}).Err()

		return errors.Wrapf(err, "recreate index %s.%s.%s", db, coll, index.Name)
	}

	//nolint:forbidigo // Finalize retries existing catalog indexes without acquiring claims.
	err := mdb.RunWithRetry(ctx, recreate, mdb.DefaultRetryInterval, mdb.DefaultMaxRetries)
	if err != nil {
		lg.Warnf("Failed to recreate unsuccessful index %s on %s.%s: %v",
			index.Name, db, coll, err)

		unsuccessful.Keys = spec.KeysDocument
		unsuccessful.Reason = err.Error()

		return unsuccessful, false
	}

	lg.Infof("Recreated index %s on %s.%s", index.Name, db, coll)

	// Change replication is paused and finalize is the sole catalog writer here;
	// checkpoint callers may hold the catalog read lock while marshaling.
	// MongoDB I/O above remains outside this write lock.
	c.lock.Lock()
	c.addIndexesToCatalog(lg.WithContext(ctx), db, coll, []indexCatalogEntry{{IndexSpecification: spec}})
	c.lock.Unlock()

	return UnsuccessfulIndex{}, true
}

// validSourceIndex returns the index of entry as the source has it now, or nil
// with the type and reason to report when it can't be recreated from there.
// recorded is the type the catalog holds.
func (c *Catalog) validSourceIndex(
	ctx context.Context,
	entry finalizeTarget,
	recorded IndexUnsuccessfulType,
) (*mdb.IndexSpecification, IndexUnsuccessfulType, string) {
	ns, name := entry.ns, entry.index.Name

	inProgress, err := c.sourceIndexInProgress(ctx, ns, name)
	if err != nil {
		return nil, recorded, err.Error()
	}

	if inProgress {
		return nil, IndexIncomplete, finalizeReasonSourceIndexBuilding
	}

	inconsistent, err := c.sourceIndexInconsistent(ctx, ns, name)
	if err != nil {
		return nil, recorded, err.Error()
	}

	if inconsistent {
		return nil, IndexInconsistent, finalizeReasonSourceIndexInconsistent
	}

	sourceIndexes, err := mdb.ListIndexes(ctx, c.source, ns.Database, ns.Collection)
	if err != nil && !errors.Is(err, mdb.ErrNotFound) {
		return nil, recorded, errors.Wrap(err, "list source indexes").Error()
	}

	spec := findIndexByName(sourceIndexes, name)
	if spec == nil {
		return nil, recorded, finalizeReasonNoLongerPresent
	}

	return spec, recorded, ""
}

func (c *Catalog) sourceIndexInProgress(ctx context.Context, namespace Namespace, name string) (bool, error) {
	inProgress, err := mdb.ListInProgressIndexBuilds(ctx, c.source, namespace.Database, namespace.Collection)
	if err != nil {
		return false, errors.Wrap(err, "list source in-progress index builds")
	}

	return slices.Contains(inProgress, name), nil
}

func (c *Catalog) sourceIndexInconsistent(ctx context.Context, namespace Namespace, name string) (bool, error) {
	inconsistent, err := mdb.ListInconsistentIndexes(ctx, c.source, namespace.Database, namespace.Collection)
	if mdb.IsNamespaceNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, errors.Wrap(err, "list source inconsistent indexes")
	}

	return findIndexByName(inconsistent, name) != nil, nil
}

func (i indexCatalogEntry) unsuccessfulType() IndexUnsuccessfulType {
	switch {
	case i.Failed:
		return IndexFailed
	case i.Incomplete:
		return IndexIncomplete
	case i.Inconsistent:
		return IndexInconsistent
	default:
		return ""
	}
}

func findIndexByName(indexes []*mdb.IndexSpecification, name string) *mdb.IndexSpecification {
	idx := slices.IndexFunc(indexes, func(spec *mdb.IndexSpecification) bool {
		return spec != nil && spec.Name == name
	})
	if idx == -1 {
		return nil
	}

	return indexes[idx]
}
