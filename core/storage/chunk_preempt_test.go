package storage

import (
	"context"
	"errors"
	"testing"
	"time"
)

// A scheduled capture records its preempt cancel together with ownership of
// the capture lock: a preemption cancels it with ErrCutPreempted, and only
// once. An unmarked holder (a manual cut, a detach) is never cancelled, and
// the cancel is cleared when the lock is released.
func TestPreemptCancelsOnlyAScheduledCaptureHolder(t *testing.T) {
	l := &chunkLayerImpl{}
	scheduled, end := preemptibleCapture(WithScheduledCut(context.Background()))
	defer end()
	if !l.capMu.tryLockPreemptible(capturePreempt(scheduled)) {
		t.Fatal("setup: the capture lock is held")
	}
	if !PreemptScheduledCapture(l) {
		t.Fatal("a scheduled holder was not preempted")
	}
	if !errors.Is(context.Cause(scheduled), ErrCutPreempted) {
		t.Fatalf("the preempted capture's cause: %v, want %v", context.Cause(scheduled), ErrCutPreempted)
	}
	if PreemptScheduledCapture(l) {
		t.Fatal("a second preemption of the same holder was requested")
	}
	l.capMu.Unlock()

	manual, endManual := preemptibleCapture(context.Background())
	defer endManual()
	if !l.capMu.tryLockPreemptible(capturePreempt(manual)) {
		t.Fatal("setup: the capture lock is held")
	}
	if PreemptScheduledCapture(l) || manual.Err() != nil {
		t.Fatal("an unmarked holder was preempted")
	}
	l.capMu.Unlock()

	again, endAgain := preemptibleCapture(WithScheduledCut(context.Background()))
	defer endAgain()
	if !l.capMu.tryLockPreemptible(capturePreempt(again)) {
		t.Fatal("setup: the capture lock is held")
	}
	l.capMu.Unlock()
	if PreemptScheduledCapture(l) || again.Err() != nil {
		t.Fatal("a released scheduled holder was still preemptible")
	}
}

// LinkCutProgress credits dst only with the steps src completes after the
// link: each renews dst and raises its sequence. Its unlink is idempotent
// and stops the credit.
func TestLinkedCutProgressCreditsOnlyStepsAfterTheLink(t *testing.T) {
	src, stopSrc := WithCutProgressWindow(context.Background(), time.Minute)
	defer stopSrc()
	dst, stopDst := WithCutProgressWindow(context.Background(), time.Minute)
	defer stopDst()
	reportCompletedCutStep(src)
	reportCompletedCutStep(src)
	unlink := LinkCutProgress(dst, src)
	if got := CutProgressSequence(dst); got != 0 {
		t.Fatalf("dst at the link: %d, want 0 (steps before the link are not credited)", got)
	}
	reportCompletedCutStep(src)
	if got := CutProgressSequence(dst); got != 1 {
		t.Fatalf("dst after one linked step: %d, want 1", got)
	}
	unlink()
	unlink()
	reportCompletedCutStep(src)
	if got, s := CutProgressSequence(dst), CutProgressSequence(src); got != 1 || s != 4 {
		t.Fatalf("after the unlink: dst %d, src %d; want 1 and 4", got, s)
	}
}

// A linked step renews the waiting window: without it, dst would stall in
// its window while src progresses.
func TestALinkedStepRenewsTheWaitingWindow(t *testing.T) {
	src, stopSrc := WithCutProgressWindow(context.Background(), time.Hour)
	defer stopSrc()
	dst, stopDst := WithCutProgressWindow(context.Background(), 60*time.Millisecond)
	defer stopDst()
	defer LinkCutProgress(dst, src)()
	for i := 0; i < 6; i++ {
		time.Sleep(25 * time.Millisecond)
		reportCompletedCutStep(src)
	}
	if err := dst.Err(); err != nil {
		t.Fatalf("the linked window after 150 ms of linked steps: %v (cause %v), want live", err, context.Cause(dst))
	}
}
