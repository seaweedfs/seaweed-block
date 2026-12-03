package durable

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
)

// countingView's projection blocks while its gate is closed, counts its
// reads (each answer's Epoch is that read's number), the reads in progress
// and the most ever in progress at once, and signals each read's start.
type countingView struct {
	mu      sync.Mutex
	gate    chan struct{}
	reads   atomic.Uint64
	active  atomic.Int64
	most    atomic.Int64
	entered chan struct{}
	fenced  atomic.Bool // read at a read's start: a read started after the fence answers not healthy
}

func newCountingView() *countingView {
	g := make(chan struct{})
	close(g)
	return &countingView{gate: g, entered: make(chan struct{}, 64)}
}

func (v *countingView) hold() {
	v.mu.Lock()
	v.gate = make(chan struct{})
	v.mu.Unlock()
}

func (v *countingView) release() {
	v.mu.Lock()
	select {
	case <-v.gate:
	default:
		close(v.gate)
	}
	v.mu.Unlock()
}

func (v *countingView) Projection() frontend.Projection {
	healthy := !v.fenced.Load() // the state this read observes is the state at its start
	n := v.reads.Add(1)
	a := v.active.Add(1)
	for {
		m := v.most.Load()
		if a <= m || v.most.CompareAndSwap(m, a) {
			break
		}
	}
	v.entered <- struct{}{}
	v.mu.Lock()
	g := v.gate
	v.mu.Unlock()
	<-g
	v.active.Add(-1)
	return frontend.Projection{Epoch: n, Healthy: healthy}
}

func waitEntered(t *testing.T, v *countingView) {
	t.Helper()
	select {
	case <-v.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("no projection read started")
	}
}

func waitDrained(t *testing.T, v *countingView) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for v.active.Load() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%d projection reads still in progress after release", v.active.Load())
		}
		time.Sleep(time.Millisecond)
	}
}

// With the projection held, any number of admissions that are cancelled
// leave at most one projection read in progress, never one per admission;
// after the release that one read ends.
func TestCancelledAdmissionsLeaveAtMostOneProjectionRead(t *testing.T) {
	v := newCountingView()
	p := &DurableProvider{view: v}
	v.hold()
	t.Cleanup(v.release)
	for i := 0; i < 20; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { _, err := p.projectionWithin(ctx); done <- err }()
		if i == 0 {
			waitEntered(t, v)
		} else {
			time.Sleep(time.Millisecond)
		}
		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("admission %d: %v; want context.Canceled", i, err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("admission %d kept waiting after its cut was cancelled", i)
		}
	}
	if got := v.most.Load(); got != 1 {
		t.Fatalf("%d projection reads in progress at once; want 1", got)
	}
	v.release()
	waitDrained(t, v)
	if got := v.reads.Load(); got != 1 {
		t.Fatalf("%d projection reads for 20 cancelled admissions; want 1", got)
	}
}

// An admission uses only a projection read that began after it: arriving
// while an older read is in progress, it waits for that read and takes a
// later one (two such admissions may share it). Still one read at a time.
func TestAnAdmissionUsesOnlyAReadThatBeganAfterIt(t *testing.T) {
	v := newCountingView()
	p := &DurableProvider{view: v}
	v.hold()
	t.Cleanup(v.release)
	first := make(chan frontend.Projection, 1)
	go func() { pr, _ := p.projectionWithin(context.Background()); first <- pr }()
	waitEntered(t, v) // read 1 in progress
	late := make(chan frontend.Projection, 2)
	for i := 0; i < 2; i++ {
		go func() { pr, _ := p.projectionWithin(context.Background()); late <- pr }()
	}
	time.Sleep(20 * time.Millisecond)
	v.release()
	if pr := <-first; pr.Epoch != 1 {
		t.Fatalf("first admission took read %d; want 1", pr.Epoch)
	}
	for i := 0; i < 2; i++ {
		select {
		case pr := <-late:
			if pr.Epoch < 2 {
				t.Fatalf("a late admission took read %d, which began before it", pr.Epoch)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("a late admission never got a read")
		}
	}
	waitDrained(t, v)
	if got := v.most.Load(); got != 1 {
		t.Fatalf("%d projection reads in progress at once; want 1", got)
	}
}

// After Close no projection read starts.
func TestNoProjectionReadStartsAfterClose(t *testing.T) {
	v := newCountingView()
	p := &DurableProvider{view: v}
	p.closed = true
	if _, err := p.projectionWithin(context.Background()); !errors.Is(err, errProjectionProviderClosed) {
		t.Fatalf("after close: %v; want errProjectionProviderClosed", err)
	}
	if v.reads.Load() != 0 {
		t.Fatal("a projection read started after close")
	}
}

// An admission that starts while an older read is in flight, with a fence
// landing before that read returns, gets the newer read and sees the fence:
// the older read's healthy answer is not used for it.
func TestAnAdmissionDuringAnOlderReadSeesALaterFence(t *testing.T) {
	v := newCountingView()
	p := &DurableProvider{view: v}
	v.hold()
	t.Cleanup(v.release)
	first := make(chan frontend.Projection, 1)
	go func() { pr, _ := p.projectionWithin(context.Background()); first <- pr }()
	waitEntered(t, v) // read 1 started, observing a healthy primary
	v.fenced.Store(true)
	second := make(chan frontend.Projection, 1)
	go func() { pr, _ := p.projectionWithin(context.Background()); second <- pr }()
	time.Sleep(20 * time.Millisecond)
	v.release()
	if pr := <-first; !pr.Healthy || pr.Epoch != 1 {
		t.Fatalf("first admission: %+v; want read 1, healthy", pr)
	}
	select {
	case pr := <-second:
		if pr.Healthy || pr.Epoch < 2 {
			t.Fatalf("an admission during read 1 got %+v; want a later read, fenced (not healthy)", pr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the second admission never got a read")
	}
}

// Close's join of a projection read blocked on the adapter's lock returns
// within its bound (and reports the read still blocked); once the read
// returns, the join reports it joined.
func TestCloseJoinsABlockedProjectionReadWithinItsBound(t *testing.T) {
	v := newCountingView()
	p := &DurableProvider{view: v}
	v.hold()
	t.Cleanup(v.release)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { _, err := p.projectionWithin(ctx); done <- err }()
	waitEntered(t, v)
	cancel()
	<-done
	start := time.Now()
	if p.joinProjectionReader(100 * time.Millisecond) {
		t.Fatal("the join reported a blocked read as returned")
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("the join took %v; want about its 100 ms bound", d)
	}
	v.release()
	if !p.joinProjectionReader(2 * time.Second) {
		t.Fatal("the join never saw the released read return")
	}
}
