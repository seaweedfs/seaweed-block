package master

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
)

// r2BuiltAt reports whether the observation host's last build carries r2's
// fact observed at or after since, and what it saw.
func r2BuiltAt(h *Host, since time.Time) (bool, string) {
	b, ok := h.ObservationHost().LastBuild()
	if !ok {
		return false, "no build"
	}
	seen := fmt.Sprintf("volumes %d, unsupported %v", len(b.Snapshot.Volumes), b.Report.Unsupported)
	for _, v := range b.Snapshot.Volumes {
		for _, s := range v.Slots {
			if v.VolumeID == "vol-rf3" && s.ReplicaID == "r2" {
				seen += "; r2 observed " + s.ObservedAt.Format(time.RFC3339Nano)
				if !s.ObservedAt.Before(since) {
					return true, seen
				}
			}
		}
	}
	return false, seen
}

// heartbeatSubmitted ingests a heartbeat with ingest and returns once the
// observation host's own rebuild of it has been SUBMITTED to the
// controller. The host rebuilds one at a time on one goroutine (build, then
// submit), so a later build of a second heartbeat (ingested again) proves
// the first build's submission returned; no elapsed time is assumed.
func heartbeatSubmitted(t *testing.T, h *Host, ingest func()) {
	t.Helper()
	wait := func(since time.Time) {
		deadline := time.Now().Add(3 * time.Second)
		seen := ""
		for time.Now().Before(deadline) {
			var ok bool
			if ok, seen = r2BuiltAt(h, since); ok {
				return
			}
			time.Sleep(2 * time.Millisecond)
		}
		t.Fatalf("the observation host never rebuilt with the heartbeat: last build %s", seen)
	}
	time.Sleep(2 * time.Millisecond) // a strictly newer observation
	since := time.Now().UTC()
	ingest()
	wait(since)
	time.Sleep(2 * time.Millisecond)
	marker := time.Now().UTC()
	ingest() // the same facts again: its build follows the first one's submission
	wait(marker)
}

// heldSupportedTick runs one product tick on a supported volume (every slot
// fresh) whose promotion probe is held while during() runs. The probe is
// released on every path (cleanup), and the tick is joined within a bound.
func heldSupportedTick(t *testing.T, h *Host, during func()) {
	t.Helper()
	p := probeOf(t, h)
	// The current primary does not answer (it is lost, as in the flake):
	// no direct reassign, the decision is the controller's, on the gate's
	// submission.
	p.mu.Lock()
	p.currentUnknown = true
	p.mu.Unlock()
	p.holdNext()
	var once sync.Once
	release := func() { once.Do(func() { close(p.release) }) }
	t.Cleanup(release)
	done := make(chan error, 1)
	go func() {
		_, err := h.RunLifecycleProductTick()
		done <- err
	}()
	select {
	case <-p.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("promotion probe never entered")
	}
	during()
	release()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("product tick: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the product tick did not end after the probe was released")
	}
}

// rf3Topology is vol-rf3's accepted topology, as a cluster spec gives the
// master: with it the observation host submits its own rebuilds (every
// heartbeat), the submissions the gate's evidence competes with.
var rf3Topology = authority.AcceptedTopology{Volumes: []authority.VolumeExpected{{VolumeID: "vol-rf3", Slots: []authority.ExpectedSlot{
	{ReplicaID: "r1", ServerID: "node-a"}, {ReplicaID: "r2", ServerID: "node-b"}, {ReplicaID: "r3", ServerID: "node-c"}}}}}

// notReadyR1 is r1's own process (its first incarnation, whose grace ended
// at its first ready report), now answering not ready: a primary to replace.
var notReadyR1 = rf3Slot{incarnation: "r1-a", reachable: true, eligible: true}

// The promotion gate builds its snapshot before its probe. A heartbeat of
// the same processes landing during the probe is recorded first by the
// observation host's own rebuild; the gate's submission then carried older
// facts, was discarded as stale (#128) with its evidence, and the failover
// never happened, on every tick (the CI flake of
// TestAVolumeThatServedBeforeItsFirstGateTickFailsOver). Its decisions are
// carried onto the facts as they are after the probe: the volume fails over.
func TestGateEvidenceSurvivesASameProcessHeartbeatDuringItsProbe(t *testing.T) {
	h := newBootGraceMaster(t, Config{Topology: rf3Topology, ControllerConfig: authority.TopologyControllerConfig{PrimaryBootGrace: time.Millisecond}})
	defer closeTestMaster(t, h)
	ingestRF3Incarnations(t, h, notReadyR1, readySlot("r2-a"), readySlot("r3-a"))
	time.Sleep(10 * time.Millisecond)
	heldSupportedTick(t, h, func() {
		heartbeatSubmitted(t, h, func() { ingestRF3Incarnations(t, h, notReadyR1, readySlot("r2-a"), readySlot("r3-a")) })
	})
	expectFailoverToR2(t, h, "a heartbeat of the same processes landed during the probe")
}

// A survivor restarted during the probe (a new incarnation) is not the
// process the gate probed: its evidence is dropped and it is not promoted;
// the line stays until a later tick probes the new process.
func TestGateEvidenceOfARestartedSurvivorIsDropped(t *testing.T) {
	h := newBootGraceMaster(t, Config{Topology: rf3Topology, ControllerConfig: authority.TopologyControllerConfig{PrimaryBootGrace: time.Millisecond}})
	defer closeTestMaster(t, h)
	ingestRF3Incarnations(t, h, notReadyR1, readySlot("r2-a"), readySlot("r3-a"))
	time.Sleep(10 * time.Millisecond)
	heldSupportedTick(t, h, func() {
		heartbeatSubmitted(t, h, func() { ingestRF3Incarnations(t, h, notReadyR1, readySlot("r2-b"), readySlot("r3-a")) })
	})
	expectLineStaysR1(t, h, "r2 restarted during the probe")
}

// A heartbeat ready bit LAGS by design (the probe is the later, direct
// question to the same process): the same r2 process's heartbeat saying
// not ready during the probe does not undo the probe's answer, and the
// volume fails over (as TestMountedFailover_ProductLoopRF3ProbeCanAuthorize
// StaleHeartbeatReadiness pins for the plain path).
func TestGateEvidenceSurvivesALaggingNotReadyHeartbeat(t *testing.T) {
	h := newBootGraceMaster(t, Config{Topology: rf3Topology, ControllerConfig: authority.TopologyControllerConfig{PrimaryBootGrace: time.Millisecond}})
	defer closeTestMaster(t, h)
	ingestRF3Incarnations(t, h, notReadyR1, readySlot("r2-a"), readySlot("r3-a"))
	time.Sleep(10 * time.Millisecond)
	heldSupportedTick(t, h, func() {
		lagging := rf3Slot{incarnation: "r2-a", reachable: true, eligible: true}
		heartbeatSubmitted(t, h, func() { ingestRF3Incarnations(t, h, notReadyR1, lagging, readySlot("r3-a")) })
	})
	expectFailoverToR2(t, h, "a lagging not-ready heartbeat of the probed process during the probe")
}

// An explicit fault the process reports travels as an exclusion (Eligible
// false), which the carry never overrides: the same r2 process turning
// ineligible during the probe is not promoted.
func TestGateEvidenceOfAnExcludedSurvivorIsDropped(t *testing.T) {
	h := newBootGraceMaster(t, Config{Topology: rf3Topology, ControllerConfig: authority.TopologyControllerConfig{PrimaryBootGrace: time.Millisecond}})
	defer closeTestMaster(t, h)
	ingestRF3Incarnations(t, h, notReadyR1, readySlot("r2-a"), readySlot("r3-a"))
	time.Sleep(10 * time.Millisecond)
	heldSupportedTick(t, h, func() {
		ineligible := readySlot("r2-a")
		ineligible.eligible = false
		heartbeatSubmitted(t, h, func() { ingestRF3Incarnations(t, h, notReadyR1, ineligible, readySlot("r3-a")) })
	})
	expectLineStaysR1(t, h, "r2 reported an explicit fault (ineligible) during the probe")
}
