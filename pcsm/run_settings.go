package pcsm

import (
	"fmt"
	"slices"

	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"

	"github.com/percona/percona-clustersync-mongodb/config"
	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/pcsm/clone"
	"github.com/percona/percona-clustersync-mongodb/pcsm/repl"
	"github.com/percona/percona-clustersync-mongodb/sel"
)

// runSettings is what a run keeps from its start to its end: the target
// data-write concern, the namespace lists and the resolver built from them,
// the collision resolution and the requested clone and repl tuning. Start
// admits them from the request (newRunSettings) and Recover decodes them from
// the checkpoint (checkpoint.settings); newComponents builds the run's
// components from them. The checkpoint stores the namespace lists, never the
// resolver. pauseOnInitialSync is not one of them: the run clears it once it
// pauses.
type runSettings struct {
	writeConcern          *writeconcern.WriteConcern
	nsInclude             []string
	nsExclude             []string
	resolver              sel.Resolver
	nsCollisionResolution catalog.CollisionResolution
	// clone and repl are the tuning as requested, without a write concern.
	// Zero values stay auto, so a checkpoint never pins the values resolved
	// for one host.
	clone clone.Options
	repl  repl.Options
}

// newRunSettings admits the settings of a start request. A rule only a new
// run must pass belongs here, not in checkpoint.settings, so that a run an
// older binary admitted stays restorable. The namespace lists are copied:
// the writer may install the run after the caller has stopped waiting.
func newRunSettings(opts *StartOptions) (runSettings, error) {
	wc, err := config.ParseTargetWriteConcern(opts.TargetWriteConcern)
	if err != nil {
		return runSettings{}, errors.Wrap(err, "start target write concern")
	}

	resolution, err := catalog.ParseCollisionResolution(string(opts.NSCollisionResolution))
	if err != nil {
		return runSettings{}, errors.Wrap(err, "start")
	}

	nsInclude := slices.Clone(opts.IncludeNamespaces)
	nsExclude := slices.Clone(opts.ExcludeNamespaces)

	resolver, err := sel.NewResolver(nsInclude, nsExclude, nil)
	if err != nil {
		return runSettings{}, errors.Wrap(err, "start")
	}

	s := runSettings{
		writeConcern:          wc,
		nsInclude:             nsInclude,
		nsExclude:             nsExclude,
		resolver:              resolver,
		nsCollisionResolution: resolution,
		clone:                 opts.Clone,
		repl:                  opts.Repl,
	}
	// The components take writeConcern, and a checkpoint never stores these.
	s.clone.WriteConcern = nil
	s.repl.WriteConcern = nil

	return s, nil
}

// settings decodes the settings the checkpointed run was started with. The
// write concern and the collision resolution are parsed as at start: their
// rules are the same for both. A checkpoint written before options were
// persisted restores auto tuning.
func (cp *checkpoint) settings() (runSettings, error) {
	wc, err := config.ParseTargetWriteConcern(cp.TargetWriteConcern)
	if err != nil {
		return runSettings{}, errors.Wrap(err, "recover target write concern")
	}

	resolution, err := catalog.ParseCollisionResolution(string(cp.NSCollisionResolution))
	if err != nil {
		return runSettings{}, errors.Wrap(err, "recover namespace collision resolution")
	}

	resolver, err := sel.RestoreResolver(cp.NSInclude, cp.NSExclude, nil)
	if err != nil {
		return runSettings{}, errors.Wrap(err, "recover")
	}

	var tuning runOptions
	if cp.Options != nil {
		tuning = *cp.Options
	}

	return runSettings{
		writeConcern:          wc,
		nsInclude:             cp.NSInclude,
		nsExclude:             cp.NSExclude,
		resolver:              resolver,
		nsCollisionResolution: resolution,
		clone:                 tuning.cloneOptions(),
		repl:                  tuning.replOptions(),
	}, nil
}

// checkpoint returns a checkpoint of a run with these settings in state,
// without component progress. A majority write concern is not stored, and
// neither is the zero settings' nil one.
func (s *runSettings) checkpoint(state State, pauseOnInitialSync bool) *checkpoint {
	cp := &checkpoint{
		NSInclude:             s.nsInclude,
		NSExclude:             s.nsExclude,
		NSCollisionResolution: s.nsCollisionResolution,
		Options:               newRunOptions(pauseOnInitialSync, &s.clone, &s.repl),
		State:                 state,
	}
	if s.writeConcern != nil && s.writeConcern.W != "majority" {
		cp.TargetWriteConcern = fmt.Sprint(s.writeConcern.W)
	}

	return cp
}
