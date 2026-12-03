package chunkstore

import (
	"context"
	"sync"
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
	g.mu.Lock()
	g.publishers++
	g.signal()
	done := func() { g.mu.Lock(); g.publishers--; g.signal(); g.mu.Unlock() }
	for {
		if err := ctx.Err(); err != nil {
			g.mu.Unlock()
			done()
			return nil, err
		}
		if !g.cleaning {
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
