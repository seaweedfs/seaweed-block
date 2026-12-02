package main

import (
	"encoding/json"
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
func TestCutCLIProgressingFor46MinutesKeepsOneRequestID(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var id string
		calls := 0
		installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
			calls++
			var body struct {
				ID string `json:"requestID"`
			}
			json.NewDecoder(r.Body).Decode(&body)
			if body.ID == "" {
				t.Error("cut has no request identity")
			}
			if id == "" {
				id = body.ID
			} else if id != body.ID {
				t.Error("retry changed cut identity")
			}
			select {
			case <-time.After(50 * time.Second):
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
			if calls == 56 {
				return cutPollReply(200, `{"volumeID":"v1","cutLSN":16,"headGen":4}`), nil
			}
			return cutPollReply(202, fmt.Sprintf(`{"code":"in_progress","cutID":%q,"sequence":%d}`, body.ID, calls)), nil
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
		code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut", "--request-id", "same", "--deadline", start.Add(3*time.Minute).Format(time.RFC3339Nano))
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
		code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut", "--request-id", "same", "--deadline", start.Add(3*time.Minute).Format(time.RFC3339Nano))
		if code != 3 || !strings.Contains(out, `"code":"outcome_unknown"`) || time.Since(start) != 3*time.Minute {
			t.Fatalf("absolute deadline lost: code=%d elapsed=%s out=%s", code, time.Since(start), out)
		}
	})
}
func TestCutCLIUnansweredRequestEndsUnknownWithinItsOwnWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		installCutPollTransport(t, func(r *http.Request) (*http.Response, error) { <-r.Context().Done(); return nil, r.Context().Err() })
		code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut", "--request-id", "same", "--deadline", start.Add(3*time.Minute).Format(time.RFC3339Nano))
		if code != 3 || !strings.Contains(out, `"code":"outcome_unknown"`) || time.Since(start) != 65*time.Second {
			t.Fatalf("silent request: code=%d elapsed=%s out=%s", code, time.Since(start), out)
		}
	})
}

func TestCutCLIForeignSequenceCannotRenewItsWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		n := 0
		installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
			select {
			case <-time.After(10 * time.Second):
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
			n++
			return cutPollReply(202, fmt.Sprintf(`{"code":"in_progress","cutID":"foreign","sequence":%d}`, n)), nil
		})
		code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut", "--request-id", "same", "--deadline", start.Add(3*time.Minute).Format(time.RFC3339Nano))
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
		code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut", "--request-id", "same")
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
					select {
					case <-time.After(10 * time.Second):
					case <-r.Context().Done():
						return nil, r.Context().Err()
					}
					return cutPollReply(tc.status, tc.body), nil
				})
				code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut", "--request-id", "same", "--deadline", start.Add(3*time.Minute).Format(time.RFC3339Nano))
				if code != 3 || !strings.Contains(out, `"code":"outcome_unknown"`) || time.Since(start) != 65*time.Second {
					t.Fatalf("foreign terminal settled observation: code=%d elapsed=%s out=%s", code, time.Since(start), out)
				}
			})
		})
	}
}
