package catalog

import (
	"context"

	"github.com/percona/percona-clustersync-mongodb/log"
)

// ApplySourceDropDatabase handles a source drop using the namespace filter,
// clone window and current-use facts supplied by the dispatcher. A stale drop
// predates the database's current use and must never affect its newer data;
// the run's collision resolution decides what any other drop does.
func (c *Catalog) ApplySourceDropDatabase(ctx context.Context, db string, selected, afterClone, stale bool) error {
	if stale {
		log.Ctx(ctx).Debugf("Database %q dropped before its current use (redelivered); skipped", db)

		return nil
	}

	return c.policy.sourceDropDatabase(ctx, c, db, selected, afterClone)
}
