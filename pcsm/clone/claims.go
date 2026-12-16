package clone

import (
	"context"
	"sync"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
)

// nameClaims serializes clone tasks by source namespace while they write
// their target copies. A rename can move a collection onto a name another
// task is copying; the later task waits for the earlier one, then works on
// the migration's own copy through the catalog. These process-local holds
// are separate from the catalog's checkpointed claims.
type nameClaims struct {
	mu   sync.Mutex
	held map[string]chan struct{}
}

// claim waits until ns is free, takes it and returns its release, which may
// be called more than once.
func (n *nameClaims) claim(ctx context.Context, ns catalog.Namespace) (func(), error) {
	key := ns.String()

	for {
		n.mu.Lock()
		if n.held == nil {
			n.held = make(map[string]chan struct{})
		}

		busy, ok := n.held[key]
		if !ok {
			done := make(chan struct{})
			n.held[key] = done
			n.mu.Unlock()

			return sync.OnceFunc(func() {
				n.mu.Lock()
				delete(n.held, key)
				n.mu.Unlock()
				close(done)
			}), nil
		}
		n.mu.Unlock()

		select {
		case <-busy:
		case <-ctx.Done():
			return func() {}, errors.Wrapf(ctx.Err(), "wait for target name %s", ns)
		}
	}
}

// tryClaim takes ns when it is free and reports whether it did. It never
// waits: a task holding one name may not wait for another.
func (n *nameClaims) tryClaim(ns catalog.Namespace) (func(), bool) {
	key := ns.String()

	n.mu.Lock()
	defer n.mu.Unlock()

	if n.held == nil {
		n.held = make(map[string]chan struct{})
	}

	if _, busy := n.held[key]; busy {
		return func() {}, false
	}

	done := make(chan struct{})
	n.held[key] = done

	return sync.OnceFunc(func() {
		n.mu.Lock()
		delete(n.held, key)
		n.mu.Unlock()
		close(done)
	}), true
}
