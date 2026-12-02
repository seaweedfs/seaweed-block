package durable

import "github.com/seaweedfs/seaweed-block/core/storage"

// PreemptScheduledCapture requests the cancellation of volumeID's scheduled
// capture (a timer cut or a scheduled snapshot), if one holds its capture
// lock, and reports whether it did; it never waits for the release (CutTime
// r7: a plain detach preempts a scheduled cut, never a manual one). Its
// completed uploads stay staged and the detach's final cut reuses them.
func (p *DurableProvider) PreemptScheduledCapture(volumeID string) bool {
	layer, err := p.chunkLayer(volumeID)
	if err != nil {
		return false
	}
	return storage.PreemptScheduledCapture(layer)
}
