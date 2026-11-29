package authority

import (
	"testing"

	"github.com/seaweedfs/seaweed-block/core/adapter"
)

// The carry's guards, directly: the gate's decisions reach a candidate only
// on the same line (replica and epoch) and the same KNOWN process (a
// non-empty, equal incarnation); otherwise the candidate is cleared (not
// ready, no evidence, no planned move). The current primary keeps its fresh
// fact, a Reachable the gate cleared stays cleared and is never set, and a
// volume the gate did not see is not submitted. Every case keeps the fresh
// fact ready, so only the guard under test decides.
func TestCarryGateDecisionsGuards(t *testing.T) {
	line := AuthorityBasis{Assigned: true, ReplicaID: "r1", Epoch: 3}
	gatedCand := func(inc string) ReplicaCandidate {
		c := candidate("r2", "s2", "d2", "c2", 70)
		c.Incarnation = inc
		return c
	}
	freshCand := func(inc string) ReplicaCandidate {
		c := candidate("r2", "s2", "d2", "c2", 0)
		c.Incarnation = inc
		c.PromotionEvidence, c.PlannedMoveAllowed = adapter.PrimaryEvidence{}, false
		return c
	}
	cur := func(ready bool) ReplicaCandidate {
		c := candidate("r1", "s1", "d1", "c1", 0)
		c.Incarnation, c.ReadyForPrimary, c.PromotionEvidence, c.PlannedMoveAllowed = "r1-a", ready, adapter.PrimaryEvidence{}, false
		return c
	}
	for _, c := range []struct {
		name        string
		gatedLine   AuthorityBasis
		freshLine   AuthorityBasis
		gated       []ReplicaCandidate
		fresh       ReplicaCandidate
		wantCarried bool
	}{
		{"same line, same known process: carried", line, line, []ReplicaCandidate{cur(false), gatedCand("r2-a")}, freshCand("r2-a"), true},
		{"a restart (new incarnation): cleared", line, line, []ReplicaCandidate{cur(false), gatedCand("r2-a")}, freshCand("r2-b"), false},
		{"both incarnations empty (unknown identity): cleared", line, line, []ReplicaCandidate{cur(false), gatedCand("")}, freshCand(""), false},
		{"the probed incarnation empty: cleared", line, line, []ReplicaCandidate{cur(false), gatedCand("")}, freshCand("r2-a"), false},
		{"the line moved to another replica: cleared", line, AuthorityBasis{Assigned: true, ReplicaID: "r3", Epoch: 4}, []ReplicaCandidate{cur(false), gatedCand("r2-a")}, freshCand("r2-a"), false},
		{"the line's epoch moved: cleared", line, AuthorityBasis{Assigned: true, ReplicaID: "r1", Epoch: 4}, []ReplicaCandidate{cur(false), gatedCand("r2-a")}, freshCand("r2-a"), false},
		{"the gate did not see this candidate: cleared", line, line, []ReplicaCandidate{cur(false)}, freshCand("r2-a"), false},
	} {
		t.Run(c.name, func(t *testing.T) {
			gated := ClusterSnapshot{Volumes: []VolumeTopologySnapshot{clusterVolume("v1", c.gatedLine, c.gated...)}}
			fresh := ClusterSnapshot{Volumes: []VolumeTopologySnapshot{clusterVolume("v1", c.freshLine, cur(true), c.fresh)}}
			CarryGateDecisions(&fresh, gated)
			if len(fresh.Volumes) != 1 {
				t.Fatalf("volumes %d", len(fresh.Volumes))
			}
			got, _ := candidateByReplica(fresh.Volumes[0], "r2")
			carried := got.ReadyForPrimary && got.PromotionEvidence.Kind == adapter.PrimaryKindPromotion && got.PromotionEvidence.DurableLSN == 70 && got.PlannedMoveAllowed
			cleared := !got.ReadyForPrimary && got.PromotionEvidence == (adapter.PrimaryEvidence{}) && !got.PlannedMoveAllowed
			if c.wantCarried && !carried || !c.wantCarried && !cleared {
				t.Fatalf("r2 after the carry %+v; want carried %v", got, c.wantCarried)
			}
			// The current primary keeps its fresh fact (ready), whatever the
			// gate's snapshot said of it (not ready).
			if r1, _ := candidateByReplica(fresh.Volumes[0], "r1"); c.freshLine.ReplicaID == "r1" && !r1.ReadyForPrimary {
				t.Fatalf("the current primary's fresh fact was overwritten: %+v", r1)
			}
		})
	}
}

// Reachable is clear-only, and the carry's scope is the gate's: a volume
// only in the fresh snapshot is dropped.
func TestCarryGateDecisionsReachableAndScope(t *testing.T) {
	line := AuthorityBasis{Assigned: true, ReplicaID: "r1", Epoch: 3}
	g := candidate("r2", "s2", "d2", "c2", 70)
	g.Incarnation, g.Reachable = "r2-a", false
	f := candidate("r2", "s2", "d2", "c2", 0)
	f.Incarnation = "r2-a"
	gated := ClusterSnapshot{Volumes: []VolumeTopologySnapshot{clusterVolume("v1", line, g)}}
	fresh := ClusterSnapshot{Volumes: []VolumeTopologySnapshot{clusterVolume("v1", line, f), clusterVolume("v-new", line, f)}}
	CarryGateDecisions(&fresh, gated)
	if len(fresh.Volumes) != 1 || fresh.Volumes[0].VolumeID != "v1" {
		t.Fatalf("volumes %+v; want only the gate's v1", fresh.Volumes)
	}
	if got, _ := candidateByReplica(fresh.Volumes[0], "r2"); got.Reachable {
		t.Fatalf("a Reachable the gate cleared was set again: %+v", got)
	}
	// The gate's Reachable true never makes a fresh unreachable fact reachable.
	g.Reachable, f.Reachable = true, false
	gated = ClusterSnapshot{Volumes: []VolumeTopologySnapshot{clusterVolume("v1", line, g)}}
	fresh = ClusterSnapshot{Volumes: []VolumeTopologySnapshot{clusterVolume("v1", line, f)}}
	CarryGateDecisions(&fresh, gated)
	if got, _ := candidateByReplica(fresh.Volumes[0], "r2"); got.Reachable {
		t.Fatalf("the gate's reachable overrode a fresh unreachable fact: %+v", got)
	}
}

// The carry never touches the fresh exclusions: an explicit fault the
// process reports (Eligible false) or a withdrawal stays as reported; the
// gate's readiness stands over a lagging not-ready heartbeat bit.
func TestCarryGateDecisionsKeepsExclusionsAndTheProbesReadiness(t *testing.T) {
	line := AuthorityBasis{Assigned: true, ReplicaID: "r1", Epoch: 3}
	g := candidate("r2", "s2", "d2", "c2", 70)
	g.Incarnation = "r2-a"
	for _, c := range []struct {
		name   string
		mutate func(*ReplicaCandidate)
		check  func(ReplicaCandidate) bool
	}{
		{"lagging not-ready heartbeat: the probe's readiness stands", func(f *ReplicaCandidate) { f.ReadyForPrimary = false },
			func(r ReplicaCandidate) bool {
				return r.ReadyForPrimary && r.PromotionEvidence.Kind == adapter.PrimaryKindPromotion
			}},
		{"explicit fault (ineligible): kept", func(f *ReplicaCandidate) { f.Eligible = false },
			func(r ReplicaCandidate) bool { return !r.Eligible }},
		{"withdrawn: kept", func(f *ReplicaCandidate) { f.Withdrawn = true },
			func(r ReplicaCandidate) bool { return r.Withdrawn }},
	} {
		f := candidate("r2", "s2", "d2", "c2", 0)
		f.Incarnation = "r2-a"
		c.mutate(&f)
		gated := ClusterSnapshot{Volumes: []VolumeTopologySnapshot{clusterVolume("v1", line, g)}}
		fresh := ClusterSnapshot{Volumes: []VolumeTopologySnapshot{clusterVolume("v1", line, f)}}
		CarryGateDecisions(&fresh, gated)
		if got, _ := candidateByReplica(fresh.Volumes[0], "r2"); !c.check(got) {
			t.Errorf("%s: %+v", c.name, got)
		}
	}
}
