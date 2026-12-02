package main

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

type cutPollTransport func(*http.Request) (*http.Response, error)

func (f cutPollTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func cutPollReply(code int, body string) *http.Response {
	return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header)}
}
func installCutPollTransport(t *testing.T, f cutPollTransport) {
	t.Helper()
	old := chunkHTTPClient
	chunkHTTPClient = &http.Client{Transport: f}
	t.Cleanup(func() { chunkHTTPClient = old })
}
func TestCutCLIStartsOnceThenOnlyPollsTheReturnedID(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		posts, polls := 0, 0
		installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodPost {
				posts++
				if posts > 1 {
					return cutPollReply(503, `{"code":"cut_busy","retryable":true}`), nil
				}
				return cutPollReply(202, `{"code":"in_progress","cutID":"server-cut","sequence":1}`), nil
			}
			if r.Method != http.MethodGet || r.URL.Path != "/chunk/cut" || r.URL.Query().Get("cutID") != "server-cut" || r.URL.Query().Get("volumeID") != "v1" {
				t.Errorf("not a read-only poll of the admitted cut: %s %s", r.Method, r.URL)
			}
			polls++
			return cutPollReply(200, `{"volumeID":"v1","cutID":"server-cut","cutLSN":16,"headGen":4}`), nil
		})
		code, out, errOut := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut", "--deadline", time.Now().Add(2*time.Minute).Format(time.RFC3339Nano))
		if code != 0 || posts != 1 || polls != 1 || !strings.Contains(out, `"cutLSN":16`) || !strings.Contains(errOut, "server-cut") {
			t.Fatalf("code=%d posts=%d polls=%d out=%s stderr=%s", code, posts, polls, out, errOut)
		}
	})
}
func TestCutCLIRestartLosesTheHandleWithoutClaimingFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		posts, polls := 0, 0
		installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodPost {
				posts++
				return cutPollReply(202, `{"code":"in_progress","cutID":"before-restart","sequence":1}`), nil
			}
			polls++
			return cutPollReply(404, `{"code":"unknown_cut_id","cutID":"before-restart","retryable":false}`), nil
		})
		code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut")
		if code != chunkExitUnknown || posts != 1 || polls != 1 || !strings.Contains(out, `"code":"outcome_unknown"`) || strings.Contains(out, "cut_stalled") {
			t.Fatalf("code=%d posts=%d polls=%d out=%s", code, posts, polls, out)
		}
	})
}
func TestCutCLIBusyIsDistinctAndDoesNotStartAnotherCut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
			calls++
			return cutPollReply(503, `{"code":"cut_busy","cutID":"other-cut","retryable":true}`), nil
		})
		code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut")
		if code != chunkExitCutBusy || calls != 1 || !strings.Contains(out, `"code":"cut_busy"`) {
			t.Fatalf("code=%d calls=%d out=%s", code, calls, out)
		}
	})
}
func TestCutCLIAdmissionRedirectCannotReplayThePost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
			calls++
			if calls > 1 {
				return cutPollReply(503, `{"code":"cut_busy","cutID":"own-cut","retryable":true}`), nil
			}
			resp := cutPollReply(http.StatusTemporaryRedirect, "")
			resp.Header.Set("Location", "/redirected")
			return resp, nil
		})
		code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut")
		if calls != 1 || code != chunkExitUnknown || !strings.Contains(out, `"code":"outcome_unknown"`) {
			t.Fatalf("admission replayed across redirect: code=%d calls=%d out=%s", code, calls, out)
		}
	})
}
func TestCutCLIProgressingFor46MinutesPollsOneCutID(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		id := "holder-cut"
		calls := 0
		installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
			calls++
			if calls == 1 && r.Method != http.MethodPost || calls > 1 && (r.Method != http.MethodGet || r.URL.Query().Get("cutID") != id) {
				t.Errorf("cut was restarted or polled with another identity: %s %s", r.Method, r.URL)
			}
			select {
			case <-time.After(50 * time.Second):
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
			if calls == 56 {
				return cutPollReply(200, `{"volumeID":"v1","cutID":"holder-cut","cutLSN":16,"headGen":4}`), nil
			}
			return cutPollReply(202, fmt.Sprintf(`{"code":"in_progress","cutID":%q,"sequence":%d}`, id, calls)), nil
		})
		code, out, errOut := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut")
		if code != 0 || !strings.Contains(out, `"cutLSN":16`) || calls != 56 || time.Since(start) < 46*time.Minute || !strings.Contains(errOut, id) {
			t.Fatalf("progressing default cut: code=%d calls=%d elapsed=%s out=%s stderr=%s", code, calls, time.Since(start), out, errOut)
		}
	})
}
func TestCutCLIUnchangedSequenceCannotRenewItsWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
			select {
			case <-time.After(10 * time.Second):
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
			return cutPollReply(202, `{"code":"in_progress","cutID":"same","sequence":1}`), nil
		})
		code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut", "--deadline", start.Add(3*time.Minute).Format(time.RFC3339Nano))
		if code != 3 || !strings.Contains(out, `"code":"outcome_unknown"`) || time.Since(start) < 75*time.Second || time.Since(start) > 76*time.Second {
			t.Fatalf("fixed sequence renewed silence: code=%d elapsed=%s out=%s", code, time.Since(start), out)
		}
	})
}
func TestCutCLIAbsoluteDeadlineEndsAProgressingCut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		calls := 0
		installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
			select {
			case <-time.After(20 * time.Second):
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
			calls++
			return cutPollReply(202, fmt.Sprintf(`{"code":"in_progress","cutID":"same","sequence":%d}`, calls)), nil
		})
		code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut", "--deadline", start.Add(3*time.Minute).Format(time.RFC3339Nano))
		if code != 3 || !strings.Contains(out, `"code":"outcome_unknown"`) || time.Since(start) != 3*time.Minute {
			t.Fatalf("absolute deadline lost: code=%d elapsed=%s out=%s", code, time.Since(start), out)
		}
	})
}
func TestCutCLIUnansweredRequestEndsUnknownWithinItsOwnWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		calls := 0
		installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
			calls++
			<-r.Context().Done()
			return nil, r.Context().Err()
		})
		code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut", "--deadline", start.Add(3*time.Minute).Format(time.RFC3339Nano))
		if code != 3 || calls != 1 || !strings.Contains(out, `"code":"outcome_unknown"`) || time.Since(start) != 65*time.Second {
			t.Fatalf("silent request: code=%d elapsed=%s out=%s", code, time.Since(start), out)
		}
	})
}

func TestCutCLIForeignSequenceCannotRenewItsWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		n := 0
		installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodPost {
				return cutPollReply(202, `{"code":"in_progress","cutID":"same","sequence":0}`), nil
			}
			select {
			case <-time.After(10 * time.Second):
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
			n++
			return cutPollReply(202, fmt.Sprintf(`{"code":"in_progress","cutID":"foreign","sequence":%d}`, n)), nil
		})
		code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut", "--deadline", start.Add(3*time.Minute).Format(time.RFC3339Nano))
		if code != 3 || !strings.Contains(out, `"code":"outcome_unknown"`) || time.Since(start) != 65*time.Second {
			t.Fatalf("foreign cut renewed silence: code=%d elapsed=%s out=%s", code, time.Since(start), out)
		}
	})
}
func TestCutCLIStalledAnswerIsAFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
			return cutPollReply(503, `{"code":"cut_stalled","message":"upload stopped","retryable":true}`), nil
		})
		code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut")
		if code != 1 || !strings.Contains(out, `"code":"cut_stalled"`) {
			t.Fatalf("terminal stall code=%d out=%s", code, out)
		}
	})
}

func TestCutCLIForeignTerminalCannotSettleThisObservation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{"success", 200, `{"volumeID":"v1","cutID":"foreign","cutLSN":16,"headGen":4}`},
		{"stalled", 503, `{"code":"cut_stalled","cutID":"foreign","retryable":true}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
					if r.Method == http.MethodPost {
						return cutPollReply(202, `{"code":"in_progress","cutID":"same","sequence":0}`), nil
					}
					select {
					case <-time.After(10 * time.Second):
					case <-r.Context().Done():
						return nil, r.Context().Err()
					}
					return cutPollReply(tc.status, tc.body), nil
				})
				code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut", "--deadline", start.Add(3*time.Minute).Format(time.RFC3339Nano))
				if code != 3 || !strings.Contains(out, `"code":"outcome_unknown"`) || time.Since(start) != 65*time.Second {
					t.Fatalf("foreign terminal settled observation: code=%d elapsed=%s out=%s", code, time.Since(start), out)
				}
			})
		})
	}
}
