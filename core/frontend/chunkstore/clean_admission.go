package chunkstore

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// cleanAdmission is process-local scheduling, never layout authority. It is
// shared by one catalog's stores/remotes for the same full volume identity.
// No storage call is made with mu held. Publishers register before waiting;
// their cancellation always withdraws the mark, so cleaning cannot be orphaned.
type cleanAdmission struct {
	mu         sync.Mutex
	changed    chan struct{}
	cleaning   bool
	publishers uint64
}

func (g *cleanAdmission) signal() {
	if g.changed != nil {
		close(g.changed)
	}
	g.changed = make(chan struct{})
}

func (g *cleanAdmission) publisher(ctx context.Context) (func(), error) {
	// Synchronous work carrying this exact live batch lease cannot wait on
	// itself. This bypasses scheduling only; the kernel still decides whether
	// its HEAD transition is legal while clean activity is open.
	owned, _ := ctx.Value(heldCleanAdmissionKey{}).(*cleanAdmissionLease)
	g.mu.Lock()
	// Do not form a cross-volume wait cycle while a callback holds a clean
	// lease elsewhere. The caller can retry after releasing that activity.
	if owned != nil && !owned.released.Load() && owned.gate != g && g.cleaning {
		g.mu.Unlock()
		return nil, layout.ErrBusy
	}
	g.publishers++
	g.signal()
	done := func() { g.mu.Lock(); g.publishers--; g.signal(); g.mu.Unlock() }
	for {
		if err := ctx.Err(); err != nil {
			g.mu.Unlock()
			done()
			return nil, err
		}
		if !g.cleaning || owned != nil && owned.gate == g && !owned.released.Load() {
			g.mu.Unlock()
			return done, nil
		}
		changed := g.changed
		g.mu.Unlock()
		select {
		case <-ctx.Done():
			g.mu.Lock()
			g.publishers--
			g.signal()
			g.mu.Unlock()
			return nil, ctx.Err()
		case <-changed:
		}
		g.mu.Lock()
	}
}

func (g *cleanAdmission) batch(ctx context.Context) (func(), error) {
	g.mu.Lock()
	for {
		if err := ctx.Err(); err != nil {
			g.mu.Unlock()
			return nil, err
		}
		if !g.cleaning && g.publishers == 0 {
			g.cleaning = true
			g.mu.Unlock()
			return func() { g.mu.Lock(); g.cleaning = false; g.signal(); g.mu.Unlock() }, nil
		}
		if g.changed == nil {
			g.signal()
		}
		changed := g.changed
		g.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-changed:
		}
		g.mu.Lock()
	}
}

// acquirePublishers marks every HEAD this catalog operation can publish. These
// are interests, not exclusive writer locks: nested/duplicate volume interests
// can coexist and never wait on each other. Only a held cleaner delays them.
// The operation's existing HEAD CAS/session remains the publication authority.
func (c *BCatalog) acquirePublishers(ctx context.Context, volumes ...VolumeRef) (func(), error) {
	releases := make([]func(), 0, len(volumes))
	done := func() {
		for i := len(releases) - 1; i >= 0; i-- {
			releases[i]()
		}
	}
	for _, volume := range volumes {
		release, err := c.cleaningCursor(volume).admission.publisher(ctx)
		if err != nil {
			done()
			return nil, err
		}
		releases = append(releases, release)
	}
	return done, nil
}

type initialCleanAdmissionKey struct{}
type heldCleanAdmissionKey struct{}
type cleanAdmissionLease struct {
	once     sync.Once
	done     func()
	gate     *cleanAdmission
	released atomic.Bool
}

func (a *cleanAdmissionLease) release() { a.once.Do(func() { a.released.Store(true); a.done() }) }

// The initial remote activity transfers admission at its first durable close,
// before the catalog acquires per-page admission. The remote also defers the
// same idempotent release for an error or a callback that is not the catalog.
func releaseInitialCleanAdmission(ctx context.Context) {
	if a, ok := ctx.Value(initialCleanAdmissionKey{}).(*cleanAdmissionLease); ok {
		a.release()
	}
}
