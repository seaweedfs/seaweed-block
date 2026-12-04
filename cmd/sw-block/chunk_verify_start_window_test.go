package main

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
)

// silentFiler accepts connections and never answers on them: a filer that
// is up but makes no progress within the window.
func silentFiler(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var conns []net.Conn
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		ln.Close()
		<-done
		mu.Lock()
		defer mu.Unlock()
		for _, c := range conns {
			c.Close()
		}
	})
	return ln.Addr().String()
}

// The verify answer when --timeout passes inside the single-filer start
// check, through the real census: with the filer accepting connections it is
// the window's answer, deadline_exceeded (retryable, exit 1), as the manual's
// answer table says; a filer that refuses connections stays
// remote_unavailable (exit 75).
func TestOpsChunk_VerifyWindowInTheStartCheckAnswersByTheFiler(t *testing.T) {
	refusing := func(t *testing.T) string {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addr := ln.Addr().String()
		ln.Close()
		return addr
	}
	for _, c := range []struct {
		name    string
		filer   func(*testing.T) string
		code    string
		exit    int
		message string
	}{
		{"filer accepts, no progress", silentFiler, "deadline_exceeded", 1, "no object read completed within the --timeout no-progress window (100ms): single-filer start check"},
		{"filer refuses", refusing, "remote_unavailable", 75, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			exit, out, diag := runChunkWithin(t, 30*time.Second, "verify", "--volume", "v1", "--chunk-filer", c.filer(t), "--depth", "data", "--timeout", "100ms")
			answer := chunkErrorOut(t, out)
			if exit != c.exit || answer.Code != c.code || !answer.Retryable || !strings.Contains(answer.Message, c.message) {
				t.Fatalf("exit=%d answer=%+v stderr=%s; want exit %d, %s, retryable, message with %q", exit, answer, diag, c.exit, c.code, c.message)
			}
		})
	}
}

// Controls, with a filer that accepts connections: a start check refused for
// another reason (a second filer) or ended by the caller's --deadline keeps
// its own answer; only the --timeout window is answered as no progress.
func TestOpsChunk_VerifyStartCheckKeepsOtherAnswersWithAnAcceptingFiler(t *testing.T) {
	prevDial, prevCheck := dialChunkFiler, checkSingleFiler
	t.Cleanup(func() { dialChunkFiler, checkSingleFiler = prevDial, prevCheck })
	dialChunkFiler = func(string) (chunkstore.Filer, func() error, error) {
		return chunkstore.NewMemFiler(), func() error { return nil }, nil
	}
	addr := silentFiler(t)
	t.Run("a second filer", func(t *testing.T) {
		checkSingleFiler = func(context.Context, chunkstore.Filer) error {
			return fmt.Errorf("%w: filer group has 2 filers", chunkstore.ErrNotSingleFiler)
		}
		exit, out, diag := runChunkWithin(t, 30*time.Second, "verify", "--volume", "v1", "--chunk-filer", addr, "--depth", "data", "--timeout", "100ms")
		if answer := chunkErrorOut(t, out); answer.Code != codeBadRequestCLI || answer.Retryable || !strings.Contains(answer.Message, "has 2 filers") {
			t.Fatalf("exit=%d answer=%+v stderr=%s; want the census refusal", exit, answer, diag)
		}
	})
	t.Run("the caller's --deadline", func(t *testing.T) {
		checkSingleFiler = func(ctx context.Context, _ chunkstore.Filer) error {
			<-ctx.Done()
			return ctx.Err()
		}
		exit, out, diag := runChunkWithin(t, 30*time.Second, "verify", "--volume", "v1", "--chunk-filer", addr, "--depth", "data", "--timeout", "1m", "--deadline", "200ms")
		if answer := chunkErrorOut(t, out); exit != 1 || answer.Code != "deadline_exceeded" || !strings.Contains(answer.Message, "--deadline 200ms reached") {
			t.Fatalf("exit=%d answer=%+v stderr=%s; want the caller's deadline named", exit, answer, diag)
		}
	})
}
