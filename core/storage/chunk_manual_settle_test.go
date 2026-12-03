package storage

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestManualCutSettlesLostPublicationWithoutUploadingAgain(t *testing.T) {
	for _, mode := range []fakeCASMode{casAppliedLost, casUnknownNotApplied} {
		t.Run(fmt.Sprint(mode), func(t *testing.T) {
			_, f, l, _ := precopyLayer(t, 1024, 1)
			before := f.stats()
			f.mu.Lock()
			f.casModes = []fakeCASMode{mode}
			f.afterCAS = func(f *fakeChunkRemote) {
				f.failGet = errors.New("lost read-back")
				f.onGetHead = func(f *fakeChunkRemote) {
					// Fail the capture's first read-back, then let its worker settle.
					f.onGetHead = func(f *fakeChunkRemote) { f.failGet = nil }
				}
			}
			f.mu.Unlock()
			ctx, cancel := WithCutProgressWindow(ctTimeout(t), time.Second)
			defer cancel()
			work, err := AdmitManualChunkCut(ctx, l, "settle")
			if err != nil {
				t.Fatal(err)
			}
			r, err := work(ctx)
			if err != nil {
				t.Fatalf("lost publication was not settled: %v", err)
			}
			after := f.stats()
			if r.H == 0 || r.Head.Gen != after.head.Gen || after.puts-before.puts != 1 {
				t.Fatalf("result=%+v puts=%d", r, after.puts-before.puts)
			}
			if CutProgressSequence(ctx) < 2 {
				t.Fatalf("settlement read-back did not raise own progress: %d", CutProgressSequence(ctx))
			}
			wantCAS := 1
			if mode == casUnknownNotApplied {
				wantCAS = 2
			}
			if after.cas-before.cas != wantCAS {
				t.Fatalf("CAS calls=%d, want %d", after.cas-before.cas, wantCAS)
			}
		})
	}
}

func TestManualCutUnansweredSettlementIsUnknownNeverStalled(t *testing.T) {
	_, f, l, _ := precopyLayer(t, 1024, 1)
	f.mu.Lock()
	f.casModes = []fakeCASMode{casAppliedLost}
	f.afterCAS = func(f *fakeChunkRemote) { f.failGet = errors.New("read-back unavailable") }
	f.mu.Unlock()
	ctx, cancel := WithCutProgressWindow(ctTimeout(t), time.Second)
	defer cancel()
	work, err := AdmitManualChunkCut(ctx, l, "unanswered")
	if err != nil {
		t.Fatal(err)
	}
	_, err = work(ctx)
	if !errors.Is(err, ErrChunkCASOutcomeUnknown) || errors.Is(err, ErrCutStalled) || ctx.Err() == nil {
		t.Fatalf("unsettled publication: %v, context=%v; want unknown only after window", err, ctx.Err())
	}
	if mapped := CutWindowError(ctx, err); errors.Is(mapped, ErrCutStalled) {
		t.Fatalf("outer worker turned uncertain publication into failure: %v", mapped)
	}
}
