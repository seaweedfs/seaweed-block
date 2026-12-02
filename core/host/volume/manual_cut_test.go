package volume

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

type handleCutProvider struct {
	fakeChunkProvider
	work  func(context.Context) (storage.ChunkCutResult, error)
	calls int
}

func (p *handleCutProvider) AdmitManualCut(ctx context.Context, _ string, _ uint64, _ string) (func(context.Context) (storage.ChunkCutResult, error), error) {
	p.calls++
	return p.work, nil
}
func cutControlForHandles(p *handleCutProvider) *chunkControl {
	return NewChunkControl(p, nil, chunkstore.VolumeRef{}).(*chunkControl)
}

func TestManualCutHandlesKeepLostTerminalRepliesUntilTheirOwnWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := &handleCutProvider{work: func(context.Context) (storage.ChunkCutResult, error) { return storage.ChunkCutResult{H: 7}, nil }}
		c := cutControlForHandles(p)
		defer c.closeSnapshotOperations(context.Background())
		var first *manualCutHandle
		for i := 0; i < 4; i++ {
			h, err := c.startManualCut(context.Background(), "v1", 0, time.Second, time.Time{})
			if err != nil {
				t.Fatal(err)
			}
			<-h.done
			if i == 0 {
				first = h
			}
			w := httptest.NewRecorder()
			c.writeManualCut(w, h)
			if w.Code != 200 {
				t.Fatal(w.Code)
			}
		}
		_, err := c.startManualCut(context.Background(), "v1", 0, time.Second, time.Time{})
		var busy *storage.CutBusyError
		if !errors.As(err, &busy) || busy.Reason != "handles_full" || p.calls != 4 {
			t.Fatalf("capacity: err=%v calls=%d", err, p.calls)
		}
		time.Sleep(6*time.Second - time.Nanosecond)
		c.opMu.Lock()
		c.retireManualCutsLocked(time.Now())
		kept := c.cuts[first.id]
		c.opMu.Unlock()
		if kept != first {
			t.Fatal("lost reply forgotten before its Wc")
		}
		w := httptest.NewRecorder()
		c.writeManualCut(w, first)
		if w.Code != 200 {
			t.Fatal("lost terminal reply did not replay")
		}
		time.Sleep(time.Nanosecond)
		h, err := c.startManualCut(context.Background(), "v1", 0, time.Second, time.Time{})
		if err != nil {
			t.Fatal(err)
		}
		<-h.done
		if h.id == first.id || len(c.cuts) != 1 {
			t.Fatal("retired identity reused or handles not bounded")
		}
	})
}

func TestManualCutHTTPReturnsHandleAndCloseJoinsWorker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		joined := make(chan struct{})
		p := &handleCutProvider{work: func(ctx context.Context) (storage.ChunkCutResult, error) {
			defer close(joined)
			tick := time.NewTicker(400 * time.Millisecond)
			defer tick.Stop()
			for {
				select {
				case <-ctx.Done():
					return storage.ChunkCutResult{}, ctx.Err()
				case <-tick.C:
					storage.ReportCutObjectVerified(ctx)
				}
			}
		}}
		c := cutControlForHandles(p)
		defer c.closeSnapshotOperations(context.Background())
		server := chunkServer(t, c, true)
		start := time.Now()
		w := serve(t, server, http.MethodPost, "/chunk/cut", `{"observe":true,"volumeID":"v1","timeoutMs":1000}`, "")
		if w.Code != 202 || time.Since(start) != 400*time.Millisecond {
			t.Fatalf("admission HTTP=%d elapsed=%s body=%s", w.Code, time.Since(start), w.Body.String())
		}
		var h *manualCutHandle
		for _, x := range c.cuts {
			h = x
		}
		poll := serve(t, server, http.MethodGet, "/chunk/cut?volumeID=v1&cutID="+h.id, "", "")
		if poll.Code != 202 || storage.CutProgressSequence(h.ctx) != 1 {
			t.Fatalf("poll=%d sequence=%d", poll.Code, storage.CutProgressSequence(h.ctx))
		}
		if err := server.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
		select {
		case <-joined:
		default:
			t.Fatal("Close returned before worker joined")
		}
		if _, err := c.startManualCut(context.Background(), "v1", 0, time.Second, time.Time{}); !errors.Is(err, storage.ErrChunkLayerClosed) {
			t.Fatalf("admission after close: %v", err)
		}
		restarted := cutControlForHandles(p)
		defer restarted.closeSnapshotOperations(context.Background())
		restartServer := chunkServer(t, restarted, true)
		poll = serve(t, restartServer, http.MethodGet, "/chunk/cut?volumeID=v1&cutID="+h.id, "", "")
		if poll.Code != 404 {
			t.Fatalf("restart inherited handle: %s", poll.Body.String())
		}
	})
}

func TestManualCutBusyNamesTheRunningCaptureWithoutQueueing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, fixture, st, _ := limitVolume(t)
		entered := make(chan struct{})
		var once sync.Once
		fixture.Blobs.PutHook = func(ctx context.Context) error { once.Do(func() { close(entered) }); <-ctx.Done(); return ctx.Err() }
		if _, err := st.Write(0, bytes.Repeat([]byte{7}, 4096)); err != nil {
			t.Fatal(err)
		}
		c := NewChunkControl(p, fixture.Catalog, fixture.Ref).(*chunkControl)
		server := chunkServer(t, c, true)
		first := make(chan *httptest.ResponseRecorder, 1)
		go func() {
			first <- serve(t, server, http.MethodPost, "/chunk/cut", `{"observe":true,"volumeID":"v1","timeoutMs":1000}`, "")
		}()
		<-entered
		start := time.Now()
		busy := serve(t, server, http.MethodPost, "/chunk/cut", `{"observe":true,"volumeID":"v1","timeoutMs":1000}`, "")
		var refusal chunkErrorBody
		if err := json.Unmarshal(busy.Body.Bytes(), &refusal); err != nil {
			t.Fatal(err)
		}
		if busy.Code != 409 || refusal.Code != "cut_busy" || refusal.Reason != "capture_held" || refusal.CutID == "" || time.Since(start) != 0 {
			t.Fatalf("manual cut queued: %d %s", busy.Code, busy.Body.String())
		}
		answer := awaitManualCutAnswer(t, server, <-first)
		var terminal chunkErrorBody
		if err := json.Unmarshal(answer.Body.Bytes(), &terminal); err != nil {
			t.Fatal(err)
		}
		if terminal.CutID != refusal.CutID || terminal.Code != "cut_stalled" {
			t.Fatalf("busy named another capture: %s / %s", busy.Body.String(), answer.Body.String())
		}
	})
}

func TestManualCutObserverCancellationDoesNotCancelAdmittedWork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		entered := make(chan struct{})
		p := &handleCutProvider{work: func(ctx context.Context) (storage.ChunkCutResult, error) {
			close(entered)
			select {
			case <-release:
				return storage.ChunkCutResult{H: 9}, nil
			case <-ctx.Done():
				return storage.ChunkCutResult{}, ctx.Err()
			}
		}}
		c := cutControlForHandles(p)
		defer c.closeSnapshotOperations(context.Background())
		server := chunkServer(t, c, true)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		request := httptest.NewRequest(http.MethodPost, "/chunk/cut", strings.NewReader(`{"observe":true,"volumeID":"v1","timeoutMs":1000}`)).WithContext(ctx)
		request.RemoteAddr = "127.0.0.1:1"
		returned := make(chan struct{})
		go func() { defer close(returned); server.chunkMux().ServeHTTP(httptest.NewRecorder(), request) }()
		<-entered
		cancel()
		<-returned
		var h *manualCutHandle
		c.opMu.Lock()
		for _, v := range c.cuts {
			h = v
		}
		c.opMu.Unlock()
		if h.ctx.Err() != nil {
			t.Fatal("observer canceled admitted work")
		}
		close(release)
		<-h.done
		poll := serve(t, server, http.MethodGet, "/chunk/cut?volumeID=v1&cutID="+h.id, "", "")
		if poll.Code != 200 {
			t.Fatalf("admitted result lost: %s", poll.Body.String())
		}
	})
}

func TestManualCutLegacyPostKeepsTerminalAnswerWithoutHandle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := &handleCutProvider{work: func(ctx context.Context) (storage.ChunkCutResult, error) {
			storage.ReportCutObjectVerified(ctx)
			time.Sleep(100 * time.Millisecond)
			return storage.ChunkCutResult{H: 7}, nil
		}}
		p.fakeChunkProvider.cut = storage.ChunkCutResult{H: 7}
		c := cutControlForHandles(p)
		defer c.closeSnapshotOperations(context.Background())
		server := chunkServer(t, c, true)
		w := serve(t, server, http.MethodPost, "/chunk/cut", `{"volumeID":"v1","timeoutMs":1000}`, "")
		if w.Code != http.StatusOK || strings.Contains(w.Body.String(), "cutID") || p.calls != 0 || p.cuts != 1 || len(c.cuts) != 0 {
			t.Fatalf("legacy answer HTTP=%d body=%s admissions=%d cuts=%d handles=%d", w.Code, w.Body.String(), p.calls, p.cuts, len(c.cuts))
		}
	})
}

func TestManualCutLegacyPostRetainsItsRequestDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := &handleCutProvider{}
		p.cutCheck = func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
		c := cutControlForHandles(p)
		defer c.closeSnapshotOperations(context.Background())
		server := chunkServer(t, c, true)
		began := time.Now()
		w := serve(t, server, http.MethodPost, "/chunk/cut", `{"volumeID":"v1","timeoutMs":1000}`, "")
		if time.Since(began) != time.Second || w.Code == http.StatusAccepted || p.calls != 0 || p.cuts != 1 || len(c.cuts) != 0 {
			t.Fatalf("legacy bound elapsed=%s HTTP=%d body=%s admissions=%d cuts=%d", time.Since(began), w.Code, w.Body.String(), p.calls, p.cuts)
		}
	})
}

func TestManualCutHTTPRetentionUsesUncappedClientWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := &handleCutProvider{work: func(context.Context) (storage.ChunkCutResult, error) { return storage.ChunkCutResult{H: 7}, nil }}
		c := cutControlForHandles(p)
		defer c.closeSnapshotOperations(context.Background())
		server := chunkServer(t, c, true)
		w := serve(t, server, http.MethodPost, "/chunk/cut", `{"observe":true,"volumeID":"v1","timeoutMs":600000}`, "")
		var answer ChunkCutResponse
		if err := json.Unmarshal(w.Body.Bytes(), &answer); err != nil || w.Code != 200 || answer.CutID == "" {
			t.Fatalf("admission HTTP=%d body=%s err=%v", w.Code, w.Body.String(), err)
		}
		time.Sleep(10*time.Minute + manualCutObservationSlack - time.Nanosecond)
		poll := serve(t, server, http.MethodGet, "/chunk/cut?volumeID=v1&cutID="+answer.CutID, "", "")
		if poll.Code != 200 {
			t.Fatalf("long-window handle retired early: %d %s", poll.Code, poll.Body.String())
		}
		time.Sleep(time.Nanosecond)
		poll = serve(t, server, http.MethodGet, "/chunk/cut?volumeID=v1&cutID="+answer.CutID, "", "")
		if poll.Code != 404 {
			t.Fatalf("handle retained beyond own window: %d %s", poll.Code, poll.Body.String())
		}
	})
}

func TestManualCutServerCloseCancelsCaptureBeforeJoiningSnapshot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, fixture, st, _ := limitVolume(t)
		entered := make(chan struct{})
		var once sync.Once
		fixture.Blobs.PutHook = func(ctx context.Context) error { once.Do(func() { close(entered) }); <-ctx.Done(); return ctx.Err() }
		if _, err := st.Write(0, bytes.Repeat([]byte{7}, 4096)); err != nil {
			t.Fatal(err)
		}
		c := NewChunkControl(p, fixture.Catalog, fixture.Ref).(*chunkControl)
		server := chunkServer(t, c, true)
		h, err := c.startManualCut(context.Background(), "v1", 0, time.Hour, time.Time{})
		if err != nil {
			t.Fatal(err)
		}
		<-entered
		snapshotDone := make(chan error, 1)
		go func() {
			_, err := c.Snapshot(context.Background(), "v1", ChunkSnapshotRequest{Name: "queued"})
			snapshotDone <- err
		}()
		synctest.Wait()
		select {
		case err := <-snapshotDone:
			t.Fatalf("snapshot did not wait behind capture: %v", err)
		default:
		}
		c.opMu.Lock()
		admissions := c.opAdmissions
		c.opMu.Unlock()
		if admissions != 2 {
			t.Fatalf("wanted cut and snapshot registered: %d", admissions)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := server.Close(ctx); err != nil {
			t.Fatalf("Close joined before canceling capture: %v", err)
		}
		select {
		case <-h.done:
		default:
			t.Fatal("Close left observed cut running")
		}
		select {
		case <-snapshotDone:
		default:
			t.Fatal("Close left snapshot worker running")
		}
	})
}
