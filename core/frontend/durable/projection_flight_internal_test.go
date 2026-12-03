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
// and the most ever in progress at once, and observes the fence at its start.
type countingView struct {
	mu      sync.Mutex
	gate    chan struct{}
	reads   atomic.Uint64
	active  atomic.Int64
	most    atomic.Int64
	entered chan struct{}
	fenced  atomic.Bool
}

func newCountingView() *countingView {
	g := make(chan struct{})
	close(g)
	return &countingView{gate: g, entered: make(chan struct{}, 256)}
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
	healthy := !v.fenced.Load() // a read observes the state at its start
	n := v.reads.Add(1)
	a := v.active.Add(1)
	for {
		m := v.most.Load()
		if a <= m || v.most.CompareAndSwap(m, a) {
			break
		}
	}
	select {
	case v.entered <- struct{}{}:
	default:
	}
	v.mu.Lock()
	g := v.gate
	v.mu.Unlock()
	<-g
	v.active.Add(-1)
	return frontend.Projection{Epoch: n, Healthy: healthy}
}

// waitEvent is one caller starting to wait on a read.
type waitEvent struct{ seq, arrived uint64 }

// flight is a provider over v with the wait hook installed: every caller
// that starts waiting on a read is reported on waits. The view's gate is
// released, and every read joined, when the test ends.
func flight(t *testing.T, v *countingView) (*DurableProvider, chan waitEvent) {
	t.Helper()
	p := &DurableProvider{view: v}
	waits := make(chan waitEvent, 256)
	old := testProjectionWait
	testProjectionWait = func(r *projectionRead, arrived uint64) { waits <- waitEvent{r.seq, arrived} }
	t.Cleanup(func() {
		testProjectionWait = old
		v.release()
		if !p.joinProjectionReader(5 * time.Second) {
			t.Error("a projection read did not end after the release")
		}
	})
	return p, waits
}

// admitAsync starts an admission under ctx; its result arrives on the
// returned channel. ctx is cancelled when the test ends.
func admitAsync(t *testing.T, p *DurableProvider, ctx context.Context, cancel context.CancelFunc) chan admission {
	t.Helper()
	t.Cleanup(cancel)
	out := make(chan admission, 1)
	go func() {
		pr, err := p.projectionWithin(ctx)
		out <- admission{pr, err}
	}()
	return out
}

type admission struct {
	p   frontend.Projection
	err error
}

// joinAdmission waits for an admission's result at most 3 s, then fails.
func joinAdmission(t *testing.T, ch chan admission, what string) admission {
	t.Helper()
	select {
	case a := <-ch:
		return a
	case <-time.After(3 * time.Second):
		t.Fatalf("%s: no result within 3 s", what)
		return admission{}
	}
}

// nextWait waits for the next caller to start waiting, at most 3 s.
func nextWait(t *testing.T, waits chan waitEvent, what string) waitEvent {
	t.Helper()
	select {
	case w := <-waits:
		return w
	case <-time.After(3 * time.Second):
		t.Fatalf("%s never started waiting on a read", what)
		return waitEvent{}
	}
}

// With the projection held, 20 admissions each confirmed waiting and then
// cancelled leave at most one projection read in progress, never one per
// admission; after the release that one read ends.
func TestCancelledAdmissionsLeaveAtMostOneProjectionRead(t *testing.T) {
	v := newCountingView()
	v.hold()
	p, waits := flight(t, v)
	for i := 0; i < 20; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		done := admitAsync(t, p, ctx, cancel)
		if w := nextWait(t, waits, "admission"); w.seq != 1 {
			t.Fatalf("admission %d waits on read %d; want the one read, 1", i, w.seq)
		}
		cancel()
		if a := joinAdmission(t, done, "cancelled admission"); !errors.Is(a.err, context.Canceled) {
			t.Fatalf("admission %d: %v; want context.Canceled", i, a.err)
		}
	}
	if got := v.most.Load(); got != 1 {
		t.Fatalf("%d projection reads in progress at once; want 1", got)
	}
	v.release()
	if !p.joinProjectionReader(3 * time.Second) {
		t.Fatal("the read did not end after the release")
	}
	if got := v.reads.Load(); got != 1 {
		t.Fatalf("%d projection reads for 20 cancelled admissions; want 1", got)
	}
}

// An admission uses only a projection read that began after it: two
// admissions confirmed waiting on an older read (read 1) take a later one;
// one read at a time throughout.
func TestAnAdmissionUsesOnlyAReadThatBeganAfterIt(t *testing.T) {
	v := newCountingView()
	v.hold()
	p, waits := flight(t, v)
	ctx, cancel := context.WithCancel(context.Background())
	first := admitAsync(t, p, ctx, cancel)
	if w := nextWait(t, waits, "first admission"); w.seq != 1 || w.arrived != 0 {
		t.Fatalf("first admission waits %+v; want read 1, arrived after 0", w)
	}
	var late []chan admission
	for i := 0; i < 2; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		late = append(late, admitAsync(t, p, ctx, cancel))
		if w := nextWait(t, waits, "late admission"); w.seq != 1 || w.arrived != 1 {
			t.Fatalf("late admission waits %+v; want the older read 1, arrived after 1", w)
		}
	}
	v.release()
	if a := joinAdmission(t, first, "first admission"); a.err != nil || a.p.Epoch != 1 {
		t.Fatalf("first admission: %+v; want read 1", a)
	}
	for _, ch := range late {
		if a := joinAdmission(t, ch, "late admission"); a.err != nil || a.p.Epoch < 2 {
			t.Fatalf("a late admission got %+v; want a read that began after it (2 or later)", a)
		}
	}
	if !p.joinProjectionReader(3 * time.Second) {
		t.Fatal("a read did not end")
	}
	if got := v.most.Load(); got != 1 {
		t.Fatalf("%d projection reads in progress at once; want 1", got)
	}
}

// An admission confirmed waiting on an older read, with a fence landing
// before that read returns, gets a later read and sees the fence.
func TestAnAdmissionDuringAnOlderReadSeesALaterFence(t *testing.T) {
	v := newCountingView()
	v.hold()
	p, waits := flight(t, v)
	ctx, cancel := context.WithCancel(context.Background())
	first := admitAsync(t, p, ctx, cancel)
	nextWait(t, waits, "first admission")
	select { // read 1 has started and observed the primary before the fence
	case <-v.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("read 1 never started")
	}
	v.fenced.Store(true)
	ctx2, cancel2 := context.WithCancel(context.Background())
	second := admitAsync(t, p, ctx2, cancel2)
	if w := nextWait(t, waits, "second admission"); w.seq != 1 || w.arrived != 1 {
		t.Fatalf("second admission waits %+v; want the older read 1", w)
	}
	v.release()
	if a := joinAdmission(t, first, "first admission"); a.err != nil || !a.p.Healthy || a.p.Epoch != 1 {
		t.Fatalf("first admission: %+v; want read 1, healthy", a)
	}
	if a := joinAdmission(t, second, "second admission"); a.err != nil || a.p.Healthy || a.p.Epoch < 2 {
		t.Fatalf("an admission during read 1 got %+v; want a later read, fenced", a)
	}
}

// A read that completes while the admission's context ends is refused: the
// cut's end wins. The hook releases the read, waits for it to complete, then
// cancels, so both are ready when the admission decides (50 runs).
func TestAnAdmissionWhoseContextEndedAsItsReadCompletedIsRefused(t *testing.T) {
	for i := 0; i < 50; i++ {
		v := newCountingView()
		v.hold()
		p := &DurableProvider{view: v}
		ctx, cancel := context.WithCancel(context.Background())
		old := testProjectionWait
		testProjectionWait = func(r *projectionRead, _ uint64) {
			v.release()
			select {
			case <-r.done:
			case <-time.After(3 * time.Second):
			}
			cancel()
		}
		_, err := p.projectionWithin(ctx)
		testProjectionWait = old
		cancel()
		v.release()
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("run %d: %v; want context.Canceled (the cut ended as its read completed)", i, err)
		}
		if !p.joinProjectionReader(3 * time.Second) {
			t.Fatalf("run %d: the read did not end", i)
		}
	}
}

// Close's join of a projection read blocked on the adapter's lock returns
// within its bound and reports the read still blocked; once the read
// returns, the join reports it joined. The test's own watchdog bounds both.
func TestCloseJoinsABlockedProjectionReadWithinItsBound(t *testing.T) {
	v := newCountingView()
	v.hold()
	p, waits := flight(t, v)
	ctx, cancel := context.WithCancel(context.Background())
	done := admitAsync(t, p, ctx, cancel)
	nextWait(t, waits, "admission")
	cancel()
	joinAdmission(t, done, "cancelled admission")
	joined := make(chan bool, 1)
	start := time.Now()
	go func() { joined <- p.joinProjectionReader(100 * time.Millisecond) }()
	select {
	case ok := <-joined:
		if ok {
			t.Fatal("the join reported a blocked read as returned")
		}
		if d := time.Since(start); d > time.Second {
			t.Fatalf("the join took %v; want about its 100 ms bound", d)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the join outlived its bound")
	}
	v.release()
	go func() { joined <- p.joinProjectionReader(2 * time.Second) }()
	select {
	case ok := <-joined:
		if !ok {
			t.Fatal("the join never saw the released read return")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the join outlived its bound")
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
