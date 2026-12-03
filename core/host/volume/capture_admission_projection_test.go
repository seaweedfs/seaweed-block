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
// (entered) and counts the reads in progress and the most at once.
type gatedProjector struct {
	mu      sync.Mutex
	gate    chan struct{}
	healthy bool
	entered chan struct{}
	active  atomic.Int64
	most    atomic.Int64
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
	a := g.active.Add(1)
	for {
		m := g.most.Load()
		if a <= m || g.most.CompareAndSwap(m, a) {
			break
		}
	}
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

// gatedVolume is a walstore-chunk volume v1 under the real provider, whose
// view is the host's real AdapterProjectionView over a gated projector, with
// one block written; ctl cuts it. The gate is released on every path before
// the provider closes.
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
	t.Cleanup(func() { proj.release(); _ = dp.Close() })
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

// cutAsync starts a cut of v1 and returns its result channel.
func cutAsync(ctl ChunkControl, ctx context.Context) chan error {
	done := make(chan error, 1)
	go func() {
		_, err := ctl.Cut(ctx, "v1", 0)
		done <- err
	}()
	return done
}

// joinCut waits for a cut's result at most d; on expiry it releases the gate,
// joins the cut within d more, and fails.
func joinCut(t *testing.T, proj *gatedProjector, done chan error, d time.Duration, what string) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(d):
		proj.release()
		select {
		case <-done:
		case <-time.After(d):
		}
		t.Fatalf("%s: still waiting after %v (the capture stayed held behind the projection)", what, d)
		return nil
	}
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
	ctx, cancel := context.WithCancel(context.Background())
	done := cutAsync(ctl, ctx)
	select {
	case <-proj.entered: // the cut's admission is in the blocked projection
	case <-time.After(3 * time.Second):
		proj.release()
		joinCut(t, proj, done, 3*time.Second, "cut")
		t.Fatal("the cut's admission never read the projection")
	}
	cancel()
	if err := joinCut(t, proj, done, 3*time.Second, "cancelled cut"); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled cut: %v; want context.Canceled", err)
	}
	proj.release()
	next, stop := context.WithTimeout(context.Background(), 30*time.Second)
	defer stop()
	if err := joinCut(t, proj, cutAsync(ctl, next), 30*time.Second, "next cut"); err != nil {
		t.Fatalf("the next cut, with the lock free: %v", err)
	}
	proj.setHealthy(false)
	if err := joinCut(t, proj, cutAsync(ctl, next), 30*time.Second, "unhealthy cut"); !errors.Is(err, durable.ErrChunkNotPrimary) {
		t.Fatalf("a cut on a primary that is not healthy: %v; want ErrChunkNotPrimary", err)
	}
}

// Twenty cuts cancelled while the projection is held leave at most one
// projection read in progress, and it ends after the release; the capture is
// free for each next cut.
func TestRepeatedCancelledCutsLeaveOneProjectionRead(t *testing.T) {
	proj, _, ctl := gatedVolume(t)
	proj.drainEntered()
	proj.hold()
	for i := 0; i < 20; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		done := cutAsync(ctl, ctx)
		if i == 0 {
			select {
			case <-proj.entered:
			case <-time.After(3 * time.Second):
				proj.release()
				joinCut(t, proj, done, 3*time.Second, "cut 0")
				t.Fatal("the first cut's admission never read the projection")
			}
		} else {
			time.Sleep(5 * time.Millisecond)
		}
		cancel()
		err := joinCut(t, proj, done, 3*time.Second, "cancelled cut")
		if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("cancelled cut %d: %v; want the cancellation", i, err)
		}
	}
	if got := proj.most.Load(); got != 1 {
		t.Fatalf("%d projection reads in progress at once after 20 cancelled cuts; want 1", got)
	}
	proj.release()
	deadline := time.Now().Add(3 * time.Second)
	for proj.active.Load() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%d projection reads still in progress after the release", proj.active.Load())
		}
		time.Sleep(time.Millisecond)
	}
}

// Close returns within its bound while a capture admission's projection read
// is blocked on the adapter's lock: shutdown never waits on that lock.
func TestCloseReturnsWhileTheProjectionIsHeld(t *testing.T) {
	proj, dp, ctl := gatedVolume(t)
	proj.drainEntered()
	proj.hold()
	ctx, cancel := context.WithCancel(context.Background())
	done := cutAsync(ctl, ctx)
	select {
	case <-proj.entered:
	case <-time.After(3 * time.Second):
		proj.release()
		joinCut(t, proj, done, 3*time.Second, "cut")
		t.Fatal("the cut's admission never read the projection")
	}
	cancel()
	joinCut(t, proj, done, 3*time.Second, "cancelled cut")
	// Close joins the read for at most its bound (5 s), then proceeds; 20 s
	// is far past it, and far short of the read, which never returns here.
	closed := make(chan error, 1)
	go func() { closed <- dp.Close() }()
	select {
	case <-closed:
	case <-time.After(20 * time.Second):
		proj.release()
		select {
		case <-closed:
		case <-time.After(5 * time.Second):
		}
		t.Fatal("Close waited on the blocked projection read past its bound")
	}
	proj.release()
}
