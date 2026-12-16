package catalog

import (
	"context"

	"github.com/percona/percona-clustersync-mongodb/log"
)

// ApplySourceDropDatabase handles the drop of source database db using the
// namespace filter, clone window and current-use facts supplied by the
// dispatcher. It acts on the target database db resolves to, and only when
// that database is not claimed for another source database: such a drop does
// nothing and replay continues, whatever else holds. A stale drop predates
// the database's current use and must never affect its newer data; the migration's
// collision resolution decides what any other drop does.
func (c *Catalog) ApplySourceDropDatabase(ctx context.Context, db string, selected, afterClone, stale bool) error {
	lg := log.Ctx(ctx)
	p := c.pair(db)

	c.lock.RLock()
	class := c.targetDBs.class(p)
	owner := c.targetDBs[p.target]
	c.lock.RUnlock()

	if class == claimOther {
		lg.Debugf("Source database %q dropped, but its target database %q is in use for source database %q; skipped",
			p.source, p.target, owner)

		return nil
	}

	if stale {
		lg.Debugf("Database %q dropped before its current use (redelivered); skipped", db)

		return nil
	}

	return c.policy.sourceDropDatabase(ctx, c, p, selected, afterClone)
}
