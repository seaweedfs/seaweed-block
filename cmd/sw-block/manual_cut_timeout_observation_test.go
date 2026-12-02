package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// The first reply is exactly the retryable deadline class produced by the
// real API witness. A successful second attempt is available to any retry.
func TestManualCutCLIOnlyRetriesAboveTheRequestBound(t *testing.T) {
	oldPause := chunkPauseStart
	chunkPauseStart = time.Millisecond
	defer func() { chunkPauseStart = oldPause }()
	for _, budget := range []string{"default", "5m", "10m"} {
		t.Run(budget, func(t *testing.T) {
			var posts atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.Method == http.MethodGet {
					fmt.Fprint(w, `{"Volumes":[{"Chunk":{"Stats":{"StagedChunks":2,"DirtyChunks":3}}}]}`)
					return
				}
				if r.URL.Path != "/chunk/cut" {
					t.Errorf("unexpected route %s", r.URL.Path)
				}
				if posts.Add(1) == 1 {
					w.WriteHeader(http.StatusServiceUnavailable)
					fmt.Fprint(w, `{"code":"cut_aborted","message":"context deadline exceeded","retryable":true}`)
					return
				}
				fmt.Fprint(w, `{"volumeID":"v1","cutLSN":3}`)
			}))
			defer srv.Close()
			args := []string{"cut", "--volume", "v1", "--status-addr", srv.URL}
			if budget != "default" {
				args = append(args, "--timeout", budget)
			}
			code, out, errs := runChunk(args...)
			t.Logf("manual CLI budget=%s exit=%d POSTs=%d stdout=%s stderr=%s", budget, code, posts.Load(), out, errs)
			if budget == "10m" {
				if code != 0 || posts.Load() != 2 {
					t.Fatalf("long-budget control: exit=%d posts=%d", code, posts.Load())
				}
			} else {
				if code != chunkExitFailed || posts.Load() != 1 || chunkErrorOut(t, out).Code != "cut_aborted" {
					t.Fatalf("failure not relayed: exit=%d posts=%d out=%s", code, posts.Load(), out)
				}
			}
		})
	}
}
