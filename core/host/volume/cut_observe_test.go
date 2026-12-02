package volume

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// steppedCutControl is a chunk control whose cuts run until released: each
// value sent on step reports one completed step of the running cut; release
// ends it with the configured answer; the cut's context ending ends it with
// that context's error.
type steppedCutControl struct {
	fakeChunkControl
	step    chan struct{}
	release chan struct{}
	mu      sync.Mutex
	started int
}

func newSteppedCutControl() *steppedCutControl {
	return &steppedCutControl{fakeChunkControl: fakeChunkControl{cut: ChunkCutResponse{VolumeID: "v1", CutLSN: 12, HeadGen: 3}}, step: make(chan struct{}), release: make(chan struct{})}
}

func (c *steppedCutControl) Cut(ctx context.Context, volumeID string, minLSN uint64) (ChunkCutResponse, error) {
	c.mu.Lock()
	c.started++
	c.mu.Unlock()
	for {
		select {
		case <-c.step:
			storage.NoteCutStep(ctx)
		case <-c.release:
			return c.cut, nil
		case <-ctx.Done():
			return ChunkCutResponse{}, ctx.Err()
		}
	}
}

type cutAnswer struct {
	Code      string `json:"code"`
	Reason    string `json:"reason"`
	CutID     string `json:"cutID"`
	Sequence  uint64 `json:"sequence"`
	Retryable bool   `json:"retryable"`
	CutLSN    uint64 `json:"cutLSN"`
}

func decodeCutAnswer(t *testing.T, raw []byte) cutAnswer {
	t.Helper()
	var a cutAnswer
	if err := json.Unmarshal(raw, &a); err != nil {
		t.Fatalf("cut answer %q: %v", raw, err)
	}
	return a
}

func cutStatus(t *testing.T, s *StatusServer, id string) (int, cutAnswer) {
	t.Helper()
	w := serve(t, s, http.MethodGet, "/chunk/cut?volumeID=v1&cutID="+id, "", "")
	return w.Code, decodeCutAnswer(t, w.Body.Bytes())
}

// waitFor polls cond for up to 5 s.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); !cond(); time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal(what)
		}
	}
}

// An observed cut answers in_progress with its cut id within its window and
// runs on; the read-only status by that id shows each completed step as a
// rise of its sequence, then the terminal answer with the cut id.
func TestObservedCutAnswersInProgressThenItsTerminalAnswerByID(t *testing.T) {
	ctl := newSteppedCutControl()
	s := chunkServer(t, ctl, true)
	w := serve(t, s, http.MethodPost, "/chunk/cut", `{"volumeID":"v1","timeoutMs":20,"observe":true}`, "")
	a := decodeCutAnswer(t, w.Body.Bytes())
	if w.Code != http.StatusAccepted || a.Code != "in_progress" || a.CutID == "" || a.Sequence != 0 {
		t.Fatalf("observed cut admission: %d %s, want 202 in_progress with a cut id at sequence 0", w.Code, w.Body)
	}
	id := a.CutID
	for want := uint64(1); want <= 2; want++ {
		ctl.step <- struct{}{}
		waitFor(t, fmt.Sprintf("sequence %d", want), func() bool { _, got := cutStatus(t, s, id); return got.Sequence == want })
	}
	close(ctl.release)
	waitFor(t, "the terminal answer", func() bool { code, _ := cutStatus(t, s, id); return code == http.StatusOK })
	if _, got := cutStatus(t, s, id); got.CutID != id || got.CutLSN != 12 {
		t.Fatalf("terminal answer %+v, want the cut's result with cut id %s", got, id)
	}
}

// A finished cut's handle is not dropped on sending its answer: a client
// whose reply was lost reads it again. It is retired only once Wc (the answer
// window plus slack) has passed after the cut's end; then the id is unknown,
// typed with the id.
func TestObservedCutHandleOutlivesItsAnswerAndRetiresAfterItsWindow(t *testing.T) {
	ctl := newSteppedCutControl()
	s := chunkServer(t, ctl, true)
	store := s.cutHandles()
	var mu sync.Mutex
	now := time.Now()
	store.now = func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
	advance := func(d time.Duration) { mu.Lock(); now = now.Add(d); mu.Unlock() }
	close(ctl.release)
	w := serve(t, s, http.MethodPost, "/chunk/cut", `{"volumeID":"v1","timeoutMs":1000,"observe":true}`, "")
	a := decodeCutAnswer(t, w.Body.Bytes())
	if w.Code != http.StatusOK || a.CutID == "" {
		t.Fatalf("a cut finished within its window: %d %s, want 200 with its cut id", w.Code, w.Body)
	}
	for i := 0; i < 2; i++ {
		if code, got := cutStatus(t, s, a.CutID); code != http.StatusOK || got.CutID != a.CutID {
			t.Fatalf("read %d of the answered cut: %d %+v, want its answer again", i, code, got)
		}
	}
	wc := time.Second + cutHandleSlack
	advance(wc - time.Millisecond)
	if code, _ := cutStatus(t, s, a.CutID); code != http.StatusOK {
		t.Fatalf("just before Wc after the end: %d, want the answer still kept", code)
	}
	advance(time.Millisecond)
	code, got := cutStatus(t, s, a.CutID)
	if code != http.StatusNotFound || got.Code != "unknown_cut_id" || got.CutID != a.CutID || got.Retryable {
		t.Fatalf("at Wc after the end: %d %+v, want 404 unknown_cut_id naming the id", code, got)
	}
}

// A volume keeps at most cutHandleCap observed cuts. At the cap a new one is
// refused at once (cut_busy, reason handles_full, retryable) and no cut is
// started; no handle is evicted.
func TestObservedCutsAtTheCapAreRefusedWithoutEviction(t *testing.T) {
	ctl := newSteppedCutControl()
	s := chunkServer(t, ctl, true)
	var ids []string
	for i := 0; i < cutHandleCap; i++ {
		w := serve(t, s, http.MethodPost, "/chunk/cut", `{"volumeID":"v1","timeoutMs":1,"observe":true}`, "")
		ids = append(ids, decodeCutAnswer(t, w.Body.Bytes()).CutID)
	}
	waitFor(t, "every admitted cut started", func() bool { ctl.mu.Lock(); defer ctl.mu.Unlock(); return ctl.started == cutHandleCap })
	w := serve(t, s, http.MethodPost, "/chunk/cut", `{"volumeID":"v1","timeoutMs":1,"observe":true}`, "")
	a := decodeCutAnswer(t, w.Body.Bytes())
	if w.Code != http.StatusServiceUnavailable || a.Code != "cut_busy" || a.Reason != "handles_full" || !a.Retryable || a.CutID != "" {
		t.Fatalf("an observed cut at the cap: %d %s, want 503 cut_busy handles_full, retryable, no cut id", w.Code, w.Body)
	}
	ctl.mu.Lock()
	started := ctl.started
	ctl.mu.Unlock()
	if started != cutHandleCap {
		t.Fatalf("the refused cut started a cut: %d started, want %d", started, cutHandleCap)
	}
	for _, id := range ids {
		if code, _ := cutStatus(t, s, id); code != http.StatusAccepted {
			t.Fatalf("handle %s after the refusal: %d, want still in progress (no eviction)", id, code)
		}
	}
	close(ctl.release)
}

// An id the holder does not know (another incarnation: a restarted holder
// starts with no handles) is unknown, typed with the id.
func TestAnotherIncarnationsCutIDIsUnknown(t *testing.T) {
	s := chunkServer(t, newSteppedCutControl(), true)
	code, got := cutStatus(t, s, "id-from-before-a-restart")
	if code != http.StatusNotFound || got.Code != "unknown_cut_id" || got.CutID != "id-from-before-a-restart" || got.Retryable {
		t.Fatalf("an unknown cut id: %d %+v, want 404 unknown_cut_id naming it", code, got)
	}
}

// deadlineNs is the observed cut's only total bound: the cut ends when it
// passes, and its handle answers that end with the cut id.
func TestObservedCutEndsAtItsDeadline(t *testing.T) {
	ctl := newSteppedCutControl()
	s := chunkServer(t, ctl, true)
	body := fmt.Sprintf(`{"volumeID":"v1","timeoutMs":1,"observe":true,"deadlineNs":%d}`, time.Now().Add(50*time.Millisecond).UnixNano())
	id := decodeCutAnswer(t, serve(t, s, http.MethodPost, "/chunk/cut", body, "").Body.Bytes()).CutID
	waitFor(t, "the cut ended at its deadline", func() bool { code, _ := cutStatus(t, s, id); return code != http.StatusAccepted })
	code, got := cutStatus(t, s, id)
	if code == http.StatusOK || got.CutID != id || got.Code == "" {
		t.Fatalf("a cut past its deadline: %d %+v, want its typed failure naming the cut id", code, got)
	}
}

// Without observe the cut keeps a v1.0 client's contract: bounded by the
// request's window, answered in one request, no cut id.
func TestUnobservedCutKeepsItsWindowBound(t *testing.T) {
	ctl := &fakeChunkControl{cut: ChunkCutResponse{VolumeID: "v1", CutLSN: 12, HeadGen: 3}}
	s := chunkServer(t, ctl, true)
	w := serve(t, s, http.MethodPost, "/chunk/cut", `{"volumeID":"v1","timeoutMs":1000}`, "")
	if w.Code != http.StatusOK || ctl.deadline <= 0 || ctl.deadline > time.Second || decodeCutAnswer(t, w.Body.Bytes()).CutID != "" {
		t.Fatalf("an unobserved cut: %d %s (deadline %v), want 200 within its window and no cut id", w.Code, w.Body, ctl.deadline)
	}
}

// Closing the server ends the running observed cuts and joins their workers.
func TestClosingTheServerJoinsObservedCuts(t *testing.T) {
	ctl := newSteppedCutControl()
	s := chunkServer(t, ctl, true)
	serve(t, s, http.MethodPost, "/chunk/cut", `{"volumeID":"v1","timeoutMs":1,"observe":true}`, "")
	waitFor(t, "the cut started", func() bool { ctl.mu.Lock(); defer ctl.mu.Unlock(); return ctl.started == 1 })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.cutHandles().close(ctx); err != nil {
		t.Fatalf("closing the observed cuts: %v, want their workers joined", err)
	}
}
