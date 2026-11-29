package authority

import "github.com/seaweedfs/seaweed-block/core/adapter"

// CarryGateDecisions carries the promotion gate's decisions from gated (the
// snapshot the gate probed) onto fresh (built again from the store after the
// probe, SubmitFresh): fresh keeps its newer slot facts, and each CANDIDATE
// slot (every slot but the line's current primary, whose fresh fact stands
// as it is) takes the gate's decisions (ReadyForPrimary, PromotionEvidence,
// PlannedMoveAllowed: the probe's answer stands over a lagging heartbeat
// ready bit), keeps its fresh exclusions (Eligible, Withdrawn: an explicit
// fault the process reports) and loses a Reachable the gate cleared, never
// gaining one; all only while what the gate probed still holds:
//   - the volume's line is the one the gate probed (same replica and epoch),
//     else no slot of it is promotion-ready;
//   - the slot's process is the one the gate probed (the same, non-empty
//     incarnation), else that slot is not promotion-ready: a restart during
//     the probe blocks its promotion, an unknown identity (an older binary
//     reports none) proves nothing, and the next tick probes again.
//
// Only the volumes the gate saw are kept: a volume it did not decide is not
// submitted with its own store-reported readiness.
func CarryGateDecisions(fresh *ClusterSnapshot, gated ClusterSnapshot) {
	byID := make(map[string]VolumeTopologySnapshot, len(gated.Volumes))
	for _, v := range gated.Volumes {
		byID[v.VolumeID] = v
	}
	kept := fresh.Volumes[:0]
	for _, fv := range fresh.Volumes {
		gv, ok := byID[fv.VolumeID]
		if !ok {
			continue
		}
		sameLine := fv.Authority.ReplicaID == gv.Authority.ReplicaID && fv.Authority.Epoch == gv.Authority.Epoch
		for si := range fv.Slots {
			fs := &fv.Slots[si]
			if fs.ReplicaID == fv.Authority.ReplicaID {
				// The current primary's slot keeps its facts as they are now:
				// the gate decides on candidates, never on the current
				// primary, whose fresh fact (recovered, restarted, excluded)
				// the controller must judge as it is.
				continue
			}
			gs, found := candidateByReplica(gv, fs.ReplicaID)
			// The same process only on a KNOWN identity: an empty incarnation
			// (an older binary reports none) proves nothing, so it clears.
			sameProcess := found && gs.Incarnation != "" && gs.Incarnation == fs.Incarnation
			if !sameLine || !sameProcess {
				fs.ReadyForPrimary = false
				fs.PromotionEvidence = adapter.PrimaryEvidence{}
				fs.PlannedMoveAllowed = false
				continue
			}
			// The gate's probe is the later, direct question to the same
			// process: its readiness, evidence and planned-move permission
			// stand (a heartbeat's ready bit lags by design and adds nothing
			// the probe lacks). The carry narrows only by exclusion: the
			// fresh Eligible and Withdrawn are kept as they are (an explicit
			// fault the process reports, unhealthy, a refused rebuild, a
			// retained base, travels as Eligible false), the controller
			// judges them, and a Reachable the gate cleared stays cleared.
			fs.ReadyForPrimary = gs.ReadyForPrimary
			fs.PromotionEvidence = gs.PromotionEvidence
			fs.PlannedMoveAllowed = gs.PlannedMoveAllowed
			if !gs.Reachable {
				fs.Reachable = false
			}
		}
		kept = append(kept, fv)
	}
	fresh.Volumes = kept
}
