package storage

import (
	"testing"
	"time"
)

// The guest pause ends at the capture barrier's Unlock. What follows it, the
// flusher hold's release and waking the writers parked on the barrier, is
// reported apart in BarrierReleaseNs. With N writers parked on the barrier
// and a release step made slow (a stand-in for the wake work), the pause
// stays below that step for every N and the release time carries it. (A
// pause read after the release steps carried them: about 100 ms more.)
func TestTheBarrierPauseEndsAtUnlockAndItsReleaseIsReportedApart(t *testing.T) {
	const slowRelease = 100 * time.Millisecond
	for _, n := range []int{1, 64} {
		s, _ := newChunkTestStore(t)
		l := mustAttach(t, s, newFakeChunkRemote(), ctConfig(1)).(*chunkLayerImpl)
		if _, err := l.Cut(ctTimeout(t)); err != nil { // the seed and an empty set
			t.Fatal(err)
		}
		if _, err := s.Write(0, makeBlock(ctBlockSize, 0x41)); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, n)
		l.testAfterBarrierSyncHook = func(uint64) { // under the barrier: these writers park on it
			l.testAfterBarrierSyncHook = nil
			for i := 0; i < n; i++ {
				go func(i int) {
					_, err := s.Write(uint32(1+i%(ctNumBlocks-1)), makeBlock(ctBlockSize, byte(i)))
					done <- err
				}(i)
			}
			time.Sleep(5 * time.Millisecond) // let them reach the barrier
		}
		l.testAfterBarrierUnlockHook = func() { time.Sleep(slowRelease) }
		r, err := l.Cut(ctTimeout(t))
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < n; i++ { // every parked writer finishes, bounded
			select {
			case werr := <-done:
				if werr != nil {
					t.Fatalf("a parked writer failed: %v", werr)
				}
			case <-time.After(ctLocalBound):
				t.Fatalf("N=%d: a parked writer did not finish", n)
			}
		}
		st := r.Stats
		pause, release := time.Duration(st.BarrierPauseNs), time.Duration(st.BarrierReleaseNs)
		t.Logf("N=%d: pause %v (window setup %v), release %v", n, pause, time.Duration(st.WindowSetupNs), release)
		if release < slowRelease {
			t.Errorf("N=%d: release %v, want at least the slow release step %v", n, release, slowRelease)
		}
		if pause >= slowRelease {
			t.Errorf("N=%d: pause %v includes the release step (%v): the pause must end at the Unlock", n, pause, slowRelease)
		}
		if time.Duration(st.WindowSetupNs) >= slowRelease {
			t.Errorf("N=%d: window setup %v includes the release step", n, time.Duration(st.WindowSetupNs))
		}
	}
}
