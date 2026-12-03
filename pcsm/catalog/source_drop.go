package catalog

import (
	"context"

	"github.com/percona/percona-clustersync-mongodb/log"
)

// ApplySourceDropDatabase handles the drop of source database db using the
// namespace filter, clone window and current-use facts supplied by the
// dispatcher. It acts on the target database db resolves to, and only when
// that database is not recorded for another source database: such a drop does
// nothing and replay continues. A stale drop predates the database's current
// use and must never affect its newer data.
func (c *Catalog) ApplySourceDropDatabase(ctx context.Context, db string, selected, afterClone, stale bool) error {
	lg := log.Ctx(ctx)
	p := c.pair(db)

	c.lock.RLock()
	owner := c.targetDBs[p.target]
	action := c.targetDBs.sourceDropAction(c.resolution, sourceDrop{
		pair:           p,
		selected:       selected,
		afterClone:     afterClone,
		stale:          stale,
		hasCollections: len(c.Databases[p.source].Collections) != 0,
	})
	c.lock.RUnlock()

	switch action {
	case sourceDropOtherSource:
		lg.Debugf("Source database %q dropped, but its target database %q is in use for source database %q; skipped",
			p.source, p.target, owner)

		return nil
	case sourceDropStale:
		lg.Debugf("Database %q dropped before its current use (redelivered); skipped", db)

		return nil
	case sourceDropUnrecorded:
		lg.Debugf("Database %q is not in use on the target; skipped", db)

		return nil
	case sourceDropHidden:
		lg.Debugf("Database %q dropped inside the clone window and excluded; skipped", db)

		return nil
	case sourceDropNothing:
		return nil
	case sourceDropRelease:
		return c.releaseDatabase(ctx, p)
	case sourceDropReleaseRecord:
		c.releaseDatabaseRecord(ctx, p)

		return nil
	case sourceDropCollections, sourceDropCollectionsThenRelease:
		err := c.dropDatabaseCollections(ctx, p)
		if err != nil {
			return err
		}

		lg.Infof("Database %q has been dropped", db)

		if action == sourceDropCollectionsThenRelease {
			c.releaseDatabaseRecord(ctx, p)
		}

		return nil
	}

	return nil
}
