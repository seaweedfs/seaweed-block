package answer_test

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
)

func TestHTTPAdapterKeepsAdmissionEvidence(t *testing.T) {
	t.Run("nothing sent", func(t *testing.T) {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addr := listener.Addr().String()
		listener.Close()
		req, err := http.NewRequest(http.MethodPost, "http://"+addr, strings.NewReader("request"))
		if err != nil {
			t.Fatal(err)
		}
		_, err = answer.DoHTTP(&http.Client{Timeout: 5 * time.Second}, req, answer.Unsent)
		got, check := answer.PolicyOf(err)
		if check != nil || got.Code != "remote_unavailable" || got.Exit != 75 || got.Retry != answer.Resend {
			t.Fatalf("policy=%+v check=%v error=%v", got, check, err)
		}
	})
	t.Run("poll dial cannot erase earlier admission", func(t *testing.T) {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addr := listener.Addr().String()
		listener.Close()
		req, _ := http.NewRequest(http.MethodGet, "http://"+addr, nil)
		_, err = answer.DoHTTP(&http.Client{Timeout: 5 * time.Second}, req, answer.PossiblyAdmitted)
		got, check := answer.PolicyOf(err)
		if check != nil || got.Code != "outcome_unknown" || got.Retry != answer.Recover {
			t.Fatalf("policy=%+v check=%v error=%v", got, check, err)
		}
	})
	t.Run("request received but answer lost", func(t *testing.T) {
		var calls atomic.Int64
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			io.Copy(io.Discard, r.Body)
			conn, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			conn.Close()
		}))
		defer server.Close()
		req, err := http.NewRequest(http.MethodPost, server.URL, strings.NewReader("request"))
		if err != nil {
			t.Fatal(err)
		}
		_, err = answer.DoHTTP(&http.Client{Timeout: 5 * time.Second}, req, answer.Unsent)
		got, check := answer.PolicyOf(err)
		if calls.Load() != 1 || check != nil || got.Code != "outcome_unknown" || got.Exit != 3 || got.Retry != answer.Recover {
			t.Fatalf("calls=%d policy=%+v check=%v error=%v", calls.Load(), got, check, err)
		}
	})
}
