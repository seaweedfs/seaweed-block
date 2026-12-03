package volume

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/engine"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable/testutil"
)

// gatedProjector is the replica adapter seen from the view: its projection
// blocks while the gate is closed, as the adapter's does while another
// goroutine holds the adapter's lock. It signals each read's start
// (entered) and counts the reads in progress.
type gatedProjector struct {
	mu      sync.Mutex
	gate    chan struct{}
	healthy bool
	entered chan struct{}
	active  atomic.Int64
}

func newGatedProjector() *gatedProjector {
	g := &gatedProjector{gate: make(chan struct{}), healthy: true, entered: make(chan struct{}, 256)}
	close(g.gate)
	return g
}

func (g *gatedProjector) hold() {
	g.mu.Lock()
	g.gate = make(chan struct{})
	g.mu.Unlock()
}

func (g *gatedProjector) release() {
	g.mu.Lock()
	select {
	case <-g.gate:
	default:
		close(g.gate)
	}
	g.mu.Unlock()
}

func (g *gatedProjector) setHealthy(h bool) {
	g.mu.Lock()
	g.healthy = h
	g.mu.Unlock()
}

func (g *gatedProjector) Projection() engine.ReplicaProjection {
	g.active.Add(1)
	defer g.active.Add(-1)
	g.mu.Lock()
	gate, healthy := g.gate, g.healthy
	g.mu.Unlock()
	select {
	case g.entered <- struct{}{}:
	default:
	}
	<-gate
	mode := engine.ModeHealthy
	if !healthy {
		mode = engine.ModeDegraded
	}
	return engine.ReplicaProjection{Mode: mode, Epoch: 3, EndpointVersion: 1}
}

// drainEntered empties the read-start signals seen so far.
func (g *gatedProjector) drainEntered() {
	for {
		select {
		case <-g.entered:
		default:
			return
		}
	}
}

// awaitEntered waits for a projection read to start, at most d; on expiry it
// releases the gate and fails.
func (g *gatedProjector) awaitEntered(t *testing.T, d time.Duration, what string) {
	t.Helper()
	select {
	case <-g.entered:
	case <-time.After(d):
		g.release()
		t.Fatalf("%s never read the projection", what)
	}
}

// awaitDrained waits until no projection read is in progress, at most d.
func (g *gatedProjector) awaitDrained(t *testing.T, d time.Duration) {
	t.Helper()
	deadline := time.Now().Add(d)
	for g.active.Load() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%d projection reads still in progress after the release", g.active.Load())
		}
		time.Sleep(time.Millisecond)
	}
}

// gatedVolume is a walstore-chunk volume v1 under the real provider, whose
// view is the host's real AdapterProjectionView over a gated projector, with
// one block written; ctl cuts it. At the test's end the gate is released and
// the provider closed under the test's own 20 s watchdog.
func gatedVolume(t *testing.T) (*gatedProjector, *durable.DurableProvider, ChunkControl) {
	t.Helper()
	ctx := context.Background()
	fixture := testutil.NewLayoutFixture(t, "v1", 256, 16)
	cfg := durable.ProviderConfig{Impl: durable.ImplWALStoreChunk, StorageRoot: t.TempDir(), BlockSize: 4096, NumBlocks: 256, ChunkBlocks: 16}
	fixture.Configure(&cfg)
	proj := newGatedProjector()
	dp, err := durable.NewDurableProvider(cfg, NewAdapterProjectionView(proj, "v1", "r1", nil))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		proj.release()
		closed := make(chan error, 1)
		go func() { closed <- dp.Close() }()
		select {
		case <-closed:
		case <-time.After(20 * time.Second):
			t.Error("the provider did not close within 20 s at the test's end")
		}
	})
	s, err := dp.EnsureStorage("v1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dp.RecoverVolume(ctx, "v1"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(1, make([]byte, 4096)); err != nil {
		t.Fatal(err)
	}
	return proj, dp, NewChunkControl(dp, fixture.Catalog, fixture.Ref)
}

// cutAsync starts a cut of v1 under a cancellable context, cancelled at the
// test's end at the latest; it returns the cut's result channel and cancel.
func cutAsync(t *testing.T, ctl ChunkControl) (chan error, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() {
		_, err := ctl.Cut(ctx, "v1", 0)
		done <- err
	}()
	return done, cancel
}

// joinCut waits for a cut's result at most d; on expiry it releases the gate
// and cancels the cut, waits d more, and fails either way (fail-stop).
func joinCut(t *testing.T, proj *gatedProjector, done chan error, cancel context.CancelFunc, d time.Duration, what string) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(d):
	}
	proj.release()
	cancel()
	select {
	case <-done:
		t.Fatalf("%s: still waiting after %v (the capture stayed held behind the projection); it ended only after the release", what, d)
	case <-time.After(d):
		t.Fatalf("%s: still waiting after %v, and after the release and its cancellation", what, d)
	}
	return nil
}

// A cut whose capture admission is waiting on the projection (the adapter's
// lock held elsewhere) ends when the cut is cancelled, with the
// cancellation, instead of holding the capture until the lock frees; the
// next cut, with the lock free, publishes. Control: the admission still
// refuses a primary that is not healthy.
func TestACutWaitingOnTheProjectionEndsWhenCancelled(t *testing.T) {
	proj, _, ctl := gatedVolume(t)
	proj.drainEntered()
	proj.hold()
	done, cancel := cutAsync(t, ctl)
	proj.awaitEntered(t, 3*time.Second, "the cut's admission")
	cancel()
	if err := joinCut(t, proj, done, cancel, 3*time.Second, "cancelled cut"); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled cut: %v; want context.Canceled", err)
	}
	proj.release()
	proj.awaitDrained(t, 3*time.Second)
	done, cancel = cutAsync(t, ctl)
	if err := joinCut(t, proj, done, cancel, 30*time.Second, "next cut"); err != nil {
		t.Fatalf("the next cut, with the lock free: %v", err)
	}
	proj.setHealthy(false)
	done, cancel = cutAsync(t, ctl)
	if err := joinCut(t, proj, done, cancel, 30*time.Second, "unhealthy cut"); !errors.Is(err, durable.ErrChunkNotPrimary) {
		t.Fatalf("a cut on a primary that is not healthy: %v; want ErrChunkNotPrimary", err)
	}
}

// Close returns, without error, while a capture admission's projection read
// is blocked on the adapter's lock: shutdown never waits on that lock. The
// test's own watchdog (20 s) bounds it, independent of Close's bound; the
// read ends after the release.
func TestCloseReturnsWhileTheProjectionIsHeld(t *testing.T) {
	proj, dp, ctl := gatedVolume(t)
	proj.drainEntered()
	proj.hold()
	done, cancel := cutAsync(t, ctl)
	proj.awaitEntered(t, 3*time.Second, "the cut's admission")
	cancel()
	joinCut(t, proj, done, cancel, 3*time.Second, "cancelled cut")
	closed := make(chan error, 1)
	go func() { closed <- dp.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(20 * time.Second):
		proj.release()
		t.Fatal("Close waited on the blocked projection read past its bound")
	}
	if proj.active.Load() != 1 {
		t.Fatalf("%d reads in progress after Close; want the one blocked read", proj.active.Load())
	}
	proj.release()
	proj.awaitDrained(t, 3*time.Second)
}
