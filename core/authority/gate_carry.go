package authority

import "github.com/seaweedfs/seaweed-block/core/adapter"

// CarryGateDecisions carries the promotion gate's decisions from gated (the
// snapshot the gate probed) onto fresh (built again from the store after the
// probe, SubmitFresh): fresh keeps its newer slot facts, and each CANDIDATE
// slot (every slot but the line's current primary, whose fresh fact stands
// as it is) takes the gate's decisions, which may only NARROW it: it is
// promotion-ready (with the gate's PromotionEvidence and PlannedMoveAllowed)
// only when the gate allowed it and its fresh fact still reports ready, and
// a Reachable the gate cleared stays cleared; all only while what the gate
// probed still holds:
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
			// The carry only narrows: the slot stays promotion-ready only when
			// the gate allowed it AND the same process's fresh fact still
			// reports ready (a newer not-ready report wins); its evidence
			// and planned-move permission go with that; a Reachable the gate
			// cleared stays cleared, never set.
			ready := gs.ReadyForPrimary && fs.ReadyForPrimary
			fs.ReadyForPrimary = ready
			fs.PlannedMoveAllowed = gs.PlannedMoveAllowed && ready
			if ready {
				fs.PromotionEvidence = gs.PromotionEvidence
			} else {
				fs.PromotionEvidence = adapter.PrimaryEvidence{}
			}
			if !gs.Reachable {
				fs.Reachable = false
			}
		}
		kept = append(kept, fv)
	}
	fresh.Volumes = kept
}
