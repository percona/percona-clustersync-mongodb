package catalog

import (
	"context"

	"github.com/percona/percona-clustersync-mongodb/log"
)

// ApplySourceDropDatabase handles a source drop using the namespace filter,
// clone window and current-use facts supplied by the dispatcher. A stale drop
// predates the database's current use and must never affect its newer data.
func (c *Catalog) ApplySourceDropDatabase(ctx context.Context, db string, selected, afterClone, stale bool) error {
	lg := log.Ctx(ctx)
	if stale {
		lg.Debugf("Database %q dropped before its current use (redelivered); skipped", db)

		return nil
	}

	recorded := c.IsDatabaseRecorded(db)

	if c.resolution == CollisionDropCollections {
		if selected {
			err := c.DropDatabase(ctx, db)
			if err != nil {
				return err
			}

			lg.Infof("Database %q has been dropped", db)
		}

		if recorded && afterClone {
			c.releaseDatabaseRecord(ctx, db)
		}

		return nil
	}

	switch {
	case !recorded:
		lg.Debugf("Database %q is not in use on the target; skipped", db)

		return nil
	case afterClone:
		return c.releaseDatabase(ctx, db)
	case selected:
		err := c.DropDatabase(ctx, db)
		if err != nil {
			return err
		}

		lg.Infof("Database %q has been dropped", db)

		return nil
	default:
		lg.Debugf("Database %q dropped inside the clone window and excluded; skipped", db)

		return nil
	}
}
