package durable

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// ErrMaintenanceNoProgress is a pass that exhausted its inactivity window.
// Cancellation still joins the callback before the next pass can start.
var ErrMaintenanceNoProgress = errors.New("durable: maintenance no_progress")

// maintenancePass has no total deadline. Only a new completed object renews
// the window; one pass never earns progress twice for the same full identity.
func maintenancePass(ctx context.Context, layer storage.ChunkLayer, current func() bool, window time.Duration, fn func(context.Context) error) error {
	passCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var mu sync.Mutex
	last := time.Now()
	seen := make(map[string]struct{})
	closed := false
	var timer *time.Timer
	stall := func() { cancel(fmt.Errorf("%w: %w", ErrMaintenanceNoProgress, context.DeadlineExceeded)) }
	timer = time.AfterFunc(window, func() {
		mu.Lock()
		defer mu.Unlock()
		if closed {
			return
		}
		if left := window - time.Since(last); left > 0 {
			timer.Reset(left)
			return
		}
		stall()
	})
	passCtx = layout.WithMaintenanceProgress(passCtx, func(identity string) {
		mu.Lock()
		defer mu.Unlock()
		if closed || passCtx.Err() != nil {
			return
		}
		if time.Since(last) >= window {
			stall()
			return
		}
		if _, ok := seen[identity]; ok {
			return
		}
		seen[identity] = struct{}{}
		last = time.Now()
		timer.Reset(window)
		if slot, _ := ctx.Value(maintenanceContextKey{}).(*maintenanceSlot); slot != nil {
			slot.mu.Lock()
			slot.result.Processed++
			slot.mu.Unlock()
		}
	})
	err := boundedPass(passCtx, layer, current, 0, fn)
	mu.Lock()
	if passCtx.Err() == nil && time.Since(last) >= window {
		stall()
	}
	closed = true
	timer.Stop()
	cause := context.Cause(passCtx)
	mu.Unlock()
	if errors.Is(cause, ErrMaintenanceNoProgress) {
		return cause
	}
	if err == nil {
		return cause
	}
	return err
}
