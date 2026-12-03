package volume

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/engine"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable/testutil"
)

// gatedProjector is the replica adapter seen from the view: its projection
// blocks while the gate is closed, as the adapter's does while another
// goroutine holds the adapter's lock.
type gatedProjector struct {
	mu      sync.Mutex
	open    chan struct{}
	healthy bool
}

func newGatedProjector() *gatedProjector {
	g := &gatedProjector{open: make(chan struct{}), healthy: true}
	close(g.open)
	return g
}

func (g *gatedProjector) close() {
	g.mu.Lock()
	g.open = make(chan struct{})
	g.mu.Unlock()
}

func (g *gatedProjector) release() {
	g.mu.Lock()
	select {
	case <-g.open:
	default:
		close(g.open)
	}
	g.mu.Unlock()
}

func (g *gatedProjector) setHealthy(h bool) {
	g.mu.Lock()
	g.healthy = h
	g.mu.Unlock()
}

func (g *gatedProjector) Projection() engine.ReplicaProjection {
	g.mu.Lock()
	open, healthy := g.open, g.healthy
	g.mu.Unlock()
	<-open
	mode := engine.ModeHealthy
	if !healthy {
		mode = engine.ModeDegraded
	}
	return engine.ReplicaProjection{Mode: mode, Epoch: 3, EndpointVersion: 1}
}

// gatedVolume is a walstore-chunk volume v1 under the real provider, whose
// view is the host's real AdapterProjectionView over a gated projector, with
// one block written; ctl cuts it.
func gatedVolume(t *testing.T) (*gatedProjector, ChunkControl) {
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
	return proj, NewChunkControl(dp, fixture.Catalog, fixture.Ref)
}

// A cut whose capture admission waits on the projection (the adapter's lock
// held elsewhere) ends when the cut is cancelled, with the cancellation,
// instead of holding the capture until the lock frees; the capture is free
// again at once, and the next cut, with the lock free, publishes. Control:
// the admission still refuses a primary that is not healthy.
func TestACutWaitingOnTheProjectionEndsWhenCancelled(t *testing.T) {
	proj, ctl := gatedVolume(t)
	proj.close() // the adapter's lock is held elsewhere
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := ctl.Cut(ctx, "v1", 0)
		done <- err
	}()
	time.Sleep(100 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled cut: %v; want context.Canceled", err)
		}
	case <-time.After(3 * time.Second):
		proj.release()
		<-done
		t.Fatal("a cancelled cut kept waiting on the projection (the capture stayed held)")
	}
	proj.release()
	if r, err := ctl.Cut(context.Background(), "v1", 0); err != nil || r.HeadGen == 0 {
		t.Fatalf("the next cut, with the lock free: %+v %v", r, err)
	}

	proj.setHealthy(false)
	if _, err := ctl.Cut(context.Background(), "v1", 0); !errors.Is(err, durable.ErrChunkNotPrimary) {
		t.Fatalf("a cut on a primary that is not healthy: %v; want ErrChunkNotPrimary", err)
	}
}
