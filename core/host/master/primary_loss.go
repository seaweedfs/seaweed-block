package master

import (
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
)

// primaryLoss tracks a volume's current line (primary and epoch) and, once
// recorded, the loss of its primary: no report of the primary's own slot
// reached the master for a freshness window, measured on the master's
// receipt clock from max(last receipt, store start, when the master first
// saw this line) - a line the master has just seen, or a master that just
// started, has heard nothing yet, which is not silence. Like a lease end the
// loss is not revoked within its epoch (a report that returns after it is
// recorded does not clear it: the fencing round it enables fences a live old
// primary too); a line with another primary or epoch starts afresh.
type primaryLoss struct {
	replica string
	epoch   uint64
	seen    time.Time // when the master first saw this line
	lost    bool
	silent  time.Time // the instant the window was measured from (lost only)
	at      time.Time // when the loss was recorded (lost only)
}

// primaryLosses holds each volume's recorded primaryLoss.
type primaryLosses map[string]primaryLoss

// primaryReceipts is the observation store's receipt clock
// (authority.ObservationStore's snapshot).
type primaryReceipts interface {
	SlotSilentSince(serverID, volumeID, replicaID string) time.Time
	EvaluatedAt() time.Time
}

// notePrimaryLosses tracks each replicated volume's current line in snap and
// records the loss of its primary once the primary's own slot has been
// silent for the freshness window; a line with another primary or epoch
// starts afresh. It runs once per product-loop tick, before the promotion
// gate.
func (h *Host) notePrimaryLosses(receipts primaryReceipts, snap *authority.ClusterSnapshot) {
	if receipts == nil || snap == nil {
		return
	}
	window := h.cfg.Freshness.EffectiveFreshnessWindow()
	now := receipts.EvaluatedAt()
	type recorded struct {
		volume string
		loss   primaryLoss
	}
	var logs []recorded
	h.primaryLossMu.Lock()
	if h.primaryLoss == nil {
		h.primaryLoss = primaryLosses{}
	}
	for _, vol := range snap.Volumes {
		if len(vol.Slots) < 2 || !vol.Authority.Assigned {
			continue
		}
		idx := replicaIndex(vol.Slots, vol.Authority.ReplicaID)
		if idx < 0 {
			continue
		}
		cur := vol.Authority
		l, ok := h.primaryLoss[vol.VolumeID]
		if !ok || l.replica != cur.ReplicaID || l.epoch != cur.Epoch {
			l = primaryLoss{replica: cur.ReplicaID, epoch: cur.Epoch, seen: now} // an older line's loss never acts on this one
			h.primaryLoss[vol.VolumeID] = l
		}
		if l.lost {
			continue
		}
		silent := receipts.SlotSilentSince(vol.Slots[idx].ServerID, vol.VolumeID, cur.ReplicaID)
		if silent.Before(l.seen) {
			silent = l.seen
		}
		if now.Sub(silent) < window {
			continue
		}
		l.lost, l.silent, l.at = true, silent, now
		h.primaryLoss[vol.VolumeID] = l
		logs = append(logs, recorded{vol.VolumeID, l})
	}
	h.primaryLossMu.Unlock()
	for _, r := range logs {
		h.log.Printf("blockmaster: promotion gate volume=%s current=%s epoch=%d: primary lost: no report of its slot received for %v (since %s); the gate replaces it (a fencing round, or too-few)",
			r.volume, r.loss.replica, r.loss.epoch, r.loss.at.Sub(r.loss.silent).Round(time.Millisecond), r.loss.silent.UTC().Format(time.RFC3339Nano))
	}
}

// primaryLostAt reports whether a loss of replica as volume's primary at
// epoch is recorded.
func (h *Host) primaryLostAt(volume, replica string, epoch uint64) bool {
	h.primaryLossMu.Lock()
	defer h.primaryLossMu.Unlock()
	l, ok := h.primaryLoss[volume]
	return ok && l.lost && l.replica == replica && l.epoch == epoch
}
