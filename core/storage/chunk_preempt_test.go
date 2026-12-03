package storage

import (
	"context"
	"errors"
	"sync/atomic"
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

// A link made while a step is being delivered is not credited with that step:
// the step and the snapshot of its links are one critical section, so the
// link lands after it. Its next step is credited.
func TestALinkMadeDuringAStepIsNotCreditedWithIt(t *testing.T) {
	src, stopSrc := WithCutProgressWindow(context.Background(), time.Minute)
	defer stopSrc()
	dst, stopDst := WithCutProgressWindow(context.Background(), time.Minute)
	defer stopDst()
	linked := make(chan func(), 1)
	cutStepDeliveryHook = func() {
		go func() { linked <- LinkCutProgress(dst, src) }()
		time.Sleep(20 * time.Millisecond) // an unlinearized link lands here
	}
	t.Cleanup(func() { cutStepDeliveryHook = nil })
	reportCompletedCutStep(src)
	cutStepDeliveryHook = nil
	unlink := <-linked
	defer unlink()
	if got := CutProgressSequence(dst); got != 0 {
		t.Fatalf("the link made during the step was credited with it: sequence %d, want 0", got)
	}
	reportCompletedCutStep(src)
	if got := CutProgressSequence(dst); got != 1 {
		t.Fatalf("the step after the link: sequence %d, want 1", got)
	}
}

// A scheduled holder is preemptible from the moment it owns the capture
// lock: ownership and its preempt cancel are published together, so no
// observer of the lock sees a scheduled holder without its cancel.
func TestAScheduledHolderIsPreemptibleTheMomentItOwnsTheLock(t *testing.T) {
	var m captureMutex
	stop, done := make(chan struct{}), make(chan struct{})
	var seen atomic.Bool
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
			}
			m.mu.Lock()
			if m.held && m.preempt == nil {
				seen.Store(true)
			}
			m.mu.Unlock()
		}
	}()
	for i := 0; i < 20000 && !seen.Load(); i++ {
		_, cancel := context.WithCancelCause(context.Background())
		if m.tryLockPreemptible(cancel) {
			m.Unlock()
		}
		cancel(nil)
	}
	close(stop)
	<-done
	if seen.Load() {
		t.Fatal("a scheduled holder owned the capture lock without its preempt cancel")
	}
}
