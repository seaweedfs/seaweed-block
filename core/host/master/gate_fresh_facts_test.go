package master

import (
	"fmt"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
)

// waitRebuiltAfter waits until the observation host's own rebuild has built
// (and so submitted) r2's fact observed at or after since.
func waitRebuiltAfter(t *testing.T, h *Host, since time.Time) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	seen := "no build"
	for time.Now().Before(deadline) {
		if b, ok := h.ObservationHost().LastBuild(); ok {
			seen = fmt.Sprintf("volumes %d, pending %v, unsupported %v", len(b.Snapshot.Volumes), b.Report.Pending, b.Report.Unsupported)
			for _, v := range b.Snapshot.Volumes {
				for _, s := range v.Slots {
					if v.VolumeID == "vol-rf3" && s.ReplicaID == "r2" {
						seen += fmt.Sprintf("; r2 observed %s (since %s)", s.ObservedAt.Format(time.RFC3339Nano), since.Format(time.RFC3339Nano))
						if !s.ObservedAt.Before(since) {
							time.Sleep(50 * time.Millisecond) // its submission follows its build
							return
						}
					}
				}
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("the observation host never rebuilt with the heartbeat ingested during the probe: last build %s", seen)
}

// heldSupportedTick runs one product tick on a supported volume (every slot
// fresh) whose promotion probe is held while during() runs.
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
	close(p.release)
	if err := <-done; err != nil {
		t.Fatalf("product tick: %v", err)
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
		time.Sleep(5 * time.Millisecond) // a strictly newer observation
		since := time.Now().UTC()
		ingestRF3Incarnations(t, h, notReadyR1, readySlot("r2-a"), readySlot("r3-a"))
		waitRebuiltAfter(t, h, since)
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
		time.Sleep(5 * time.Millisecond)
		since := time.Now().UTC()
		ingestRF3Incarnations(t, h, notReadyR1, readySlot("r2-b"), readySlot("r3-a"))
		waitRebuiltAfter(t, h, since)
	})
	expectLineStaysR1(t, h, "r2 restarted during the probe")
}

// The carry only narrows: the same process reporting NOT ready during the
// probe (a newer fact) is not promoted on the gate's earlier allowance.
func TestGateEvidenceOfASurvivorNowNotReadyIsDropped(t *testing.T) {
	h := newBootGraceMaster(t, Config{Topology: rf3Topology, ControllerConfig: authority.TopologyControllerConfig{PrimaryBootGrace: time.Millisecond}})
	defer closeTestMaster(t, h)
	ingestRF3Incarnations(t, h, notReadyR1, readySlot("r2-a"), readySlot("r3-a"))
	time.Sleep(10 * time.Millisecond)
	heldSupportedTick(t, h, func() {
		time.Sleep(5 * time.Millisecond)
		since := time.Now().UTC()
		notReady := rf3Slot{incarnation: "r2-a", reachable: true, eligible: true}
		ingestRF3Incarnations(t, h, notReadyR1, notReady, readySlot("r3-a"))
		waitRebuiltAfter(t, h, since)
	})
	expectLineStaysR1(t, h, "r2 reported not ready during the probe")
}
