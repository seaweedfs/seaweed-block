package volume

import (
	"context"
	"crypto/rand"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// handleKindDetach marks an observed plain detach's handle (CutTime r7).
const handleKindDetach = "detach"

// detachHandleLimit is the detach slot reserved outside the manual cut
// handles, so handles_full never refuses a stop.
const detachHandleLimit = 1

// mirrorPoll is how often a waiting detach looks for the window of a manual
// cut still in its admission, to link to it.
const mirrorPoll = 5 * time.Millisecond

type cutPreempter interface {
	PreemptScheduledCapture(volumeID string) bool
}

// handlesOfKindLocked counts the live handles of kind ("" = manual cut).
func (c *chunkControl) handlesOfKindLocked(kind string) int {
	n := 0
	for _, h := range c.cuts {
		if h.kind == kind {
			n++
		}
	}
	return n
}

// startPlainDetach admits an observed plain detach under a handle in the
// reserved detach slot (CutTime r7). Its window starts at admission. A
// running scheduled cut is preempted (its staged uploads are reused by the
// detach's final cut); a running manual cut is never preempted: the detach
// queues behind it, and its sequence rises with each of that cut's completed
// steps and once at that cut's end, then with its own final cut's steps. The
// detach runs in a worker the control owns, bounded only by deadline.
func (c *chunkControl) startPlainDetach(volume string, window time.Duration, deadline time.Time) (*manualCutHandle, error) {
	c.opMu.Lock()
	if c.opClosed {
		c.opMu.Unlock()
		return nil, storage.ErrChunkLayerClosed
	}
	c.retireManualCutsLocked(time.Now())
	if c.handlesOfKindLocked(handleKindDetach) >= detachHandleLimit {
		c.opMu.Unlock()
		return nil, &storage.CutBusyError{Reason: "detach_in_progress"}
	}
	var blocker *manualCutHandle
	for _, h := range c.cuts {
		if h.kind == "" && h.ended.IsZero() {
			blocker = h
		}
	}
	if c.cuts == nil {
		c.cuts = make(map[string]*manualCutHandle)
	}
	h := &manualCutHandle{id: rand.Text(), volume: volume, kind: handleKindDetach, done: make(chan struct{}), retention: window + manualCutObservationSlack}
	c.cuts[h.id] = h
	c.opAdmissions++
	root := c.opCtx
	c.opMu.Unlock()
	stopDeadline := func() {}
	if !deadline.IsZero() {
		root, stopDeadline = context.WithDeadline(root, deadline)
	}
	ctx, stopWindow := storage.WithCutProgressWindow(root, window)
	c.opMu.Lock()
	h.ctx = ctx
	c.opMu.Unlock()
	if blocker == nil {
		if p, ok := c.p.(cutPreempter); ok {
			p.PreemptScheduledCapture(volume)
		}
	}
	mirrored := make(chan struct{})
	go func() {
		defer close(mirrored)
		if blocker != nil {
			c.mirrorBlockingCut(ctx, blocker)
		}
	}()
	go func() {
		res, err := c.DetachPlain(ctx, volume)
		err = storage.CutWindowError(ctx, err)
		stopWindow()
		stopDeadline()
		<-mirrored
		c.opMu.Lock()
		h.detach, h.err, h.ended = res, err, time.Now()
		close(h.done)
		c.opAdmissions--
		c.maybeJoinSnapshotOperationsLocked()
		c.opMu.Unlock()
	}()
	return h, nil
}

// mirrorBlockingCut links the detach's window to the manual cut it is
// queued behind (the capture owner): each step that cut completes from now
// on also renews the detach and raises its sequence; steps before the link
// are not credited. At that cut's end, whichever outcome, the link is
// removed and the end counts as one step. The detach's own cancellation
// removes it too.
func (c *chunkControl) mirrorBlockingCut(ctx context.Context, blocker *manualCutHandle) {
	tick := time.NewTicker(mirrorPoll)
	defer tick.Stop()
	unlink := func() {}
	for linked := false; ; {
		if !linked {
			c.opMu.Lock()
			bctx := blocker.ctx
			c.opMu.Unlock()
			if bctx != nil {
				unlink, linked = storage.LinkCutProgress(ctx, bctx), true
			}
		}
		select {
		case <-blocker.done:
			unlink()
			storage.MirrorCutStep(ctx) // the blocking cut's end, whichever outcome
			return
		case <-ctx.Done():
			unlink()
			return
		case <-tick.C:
		}
	}
}
