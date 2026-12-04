package master

import (
	"regexp"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
)

// #1061: the state the three failing CI runs logged on their replace tick,
// fed to the gate and a controller bound to r1@1: r1's server is no longer
// in the fresh inventory (its observation expired), the probe does not know
// r1 (current_known=false), and r2 and r3 answer ready at durable LSN 1 and
// are fenced at epoch 2. The gate decides replace(fenced_at=2) with
// primary_lost=false; the controller must enqueue the failover and the
// publisher must publish epoch 2.
func TestTheCIReplaceStateReachesAReassign(t *testing.T) {
	plain := PromotionProbeResult{AckProfile: "sync_quorum", SyncAckKnown: true, Candidates: []PromotionCandidateEvidence{
		{ReplicaID: "r2", Ready: true, DurableLSN: 1},
		{ReplicaID: "r3", Ready: true, DurableLSN: 1},
	}}
	fenced := fencedAs(
		PromotionCandidateEvidence{ReplicaID: "r2", Ready: true, DurableLSN: 1, Floor: 2, TableValid: true},
		PromotionCandidateEvidence{ReplicaID: "r3", Ready: true, DurableLSN: 1, Floor: 2, TableValid: true})
	ctrl, pub, _ := lossCluster(t, authority.TopologyControllerConfig{})
	h, buf := lossMaster(t, &fenceProbe{plain: plain, fenced: fenced})
	h.ctrl = ctrl
	expired := func() authority.ClusterSnapshot {
		snap := rf3DeadPrimary()
		snap.Servers = snap.Servers[1:] // s1's observation expired: not in the fresh inventory
		snap.Volumes[0].Authority, _ = pub.VolumeAuthorityLine("vol-rf3")
		return snap
	}
	t0 := time.Date(2026, 12, 4, 19, 31, 36, 0, time.UTC)
	snap := expired()
	h.notePrimaryLosses(rx(map[string]time.Time{"r1": t0.Add(-89 * time.Second)}, t0), &snap) // the line was first seen at this tick
	h.takeGateReplaces()
	h.applyPromotionEvidenceGate(&snap)
	if l := gateLine(t, buf.String(), "vol-rf3"); !regexp.MustCompile(`primary_lost=false decision=replace\(fenced_at=2\)$`).MatchString(l) {
		t.Fatalf("gate line %q; want primary_lost=false decision=replace(fenced_at=2)", l)
	}
	if err := ctrl.SubmitClusterSnapshot(snap); err != nil {
		t.Fatal(err)
	}
	h.reportReplaces("", nil)
	if !regexp.MustCompile(`decision=replace\(fenced_at=2\) controller: enqueued Reassign r[23] \(failover\)`).MatchString(buf.String()) {
		t.Fatalf("the controller did not enqueue the failover:\n%s", buf.String())
	}
	waitLossLine(t, pub, "vol-rf3", func(l authority.AuthorityBasis) bool { return l.Epoch == 2 && l.ReplicaID != "r1" })
}
