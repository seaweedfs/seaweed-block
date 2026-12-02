package main

import (
	"context"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
)

// slowStore answers every lookup after delay (a filer slower than the pass
// is long, never silent), and holds a lookup of stall until its context
// ends (a silent filer).
type slowStore struct {
	*manifestFixtureFiler
	delay time.Duration
	stall string
}

func (s slowStore) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	if s.stall != "" && path.Join(dir, name) == s.stall {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	select {
	case <-time.After(s.delay):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return s.manifestFixtureFiler.LookupEntry(ctx, dir, name)
}

// --timeout is a no-progress window, not a bound on the pass: on a filer
// that answers each read within the window, a pass several windows long
// completes clean, at the names depth and at the data depth. (At the 1 TiB
// cap with 10 snapshots a default pass outlasts a fixed 600 s bound.)
func TestOpsChunk_VerifyTimeoutIsANoProgressWindow(t *testing.T) {
	for _, depth := range []string{"bindings", "data"} {
		t.Run(depth, func(t *testing.T) {
			mem, _ := verifyCLIFixture(t)
			store := slowStore{manifestFixtureFiler: mem, delay: 60 * time.Millisecond}
			dialChunkFiler = func(string) (chunkstore.Filer, func() error, error) {
				return store, func() error { return nil }, nil
			}
			const window = 150 * time.Millisecond
			start := time.Now()
			code, out, errs := runChunk("verify", "--volume", "v1", "--master", "m:1", "--chunk-filer", "filer:18888", "--depth", depth, "--timeout", window.String())
			took := time.Since(start)
			if code != 0 || !decodeVerify(t, out).Complete {
				t.Fatalf("a %s pass of %s with each read inside the %s window: exit %d, out %q, err %q; want clean", depth, took, window, code, out, errs)
			}
			if took < 2*window {
				t.Fatalf("fixture: the pass took %s, not several windows of %s; the test proves nothing", took, window)
			}
		})
	}
}

// The window still ends a silent pass: a read that never answers fails the
// pass within about one window, as incomplete, naming the no-progress cause.
func TestOpsChunk_VerifyStopsAfterAWindowWithoutProgress(t *testing.T) {
	mem, chunk1 := verifyCLIFixture(t)
	store := slowStore{manifestFixtureFiler: mem, stall: chunk1}
	dialChunkFiler = func(string) (chunkstore.Filer, func() error, error) {
		return store, func() error { return nil }, nil
	}
	start := time.Now()
	code, out, errs := runChunk("verify", "--volume", "v1", "--master", "m:1", "--chunk-filer", "filer:18888", "--depth", "data", "--timeout", "200ms")
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("a silent read held verify for %s past its 200ms window", took)
	}
	if code != chunkExitFailed || !strings.Contains(out+errs, "no object read completed") {
		t.Fatalf("a silent pass: exit %d, out %q, err %q; want incomplete with the no-progress cause", code, out, errs)
	}
}

// --deadline bounds the whole pass even while it progresses.
func TestOpsChunk_VerifyDeadlineBoundsAProgressingPass(t *testing.T) {
	mem, _ := verifyCLIFixture(t)
	store := slowStore{manifestFixtureFiler: mem, delay: 60 * time.Millisecond}
	dialChunkFiler = func(string) (chunkstore.Filer, func() error, error) {
		return store, func() error { return nil }, nil
	}
	code, out, errs := runChunk("verify", "--volume", "v1", "--master", "m:1", "--chunk-filer", "filer:18888", "--timeout", "10s", "--deadline", "100ms")
	if code != chunkExitFailed || !strings.Contains(out+errs, "--deadline 100ms reached") {
		t.Fatalf("a progressing pass past its --deadline: exit %d, out %q, err %q; want incomplete naming the deadline", code, out, errs)
	}
	if code, _, _ := runChunk("verify", "--volume", "v1", "--chunk-filer", "filer:18888", "--deadline", "-1s"); code != 2 {
		t.Fatalf("a negative --deadline: exit %d, want usage (2)", code)
	}
}
