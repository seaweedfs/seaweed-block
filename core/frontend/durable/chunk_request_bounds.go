package durable

import "time"

// DefaultChunkCutTimeout is shared by holder admission and offline resweeps.
const DefaultChunkCutTimeout = 5 * time.Minute

// ChunkSnapshotRequestTimeout is the scheduled snapshot's enclosing request
// bound. Offline reclamation uses this same bound, including when snapshots
// are not currently scheduled, so enabling a schedule cannot shorten safety.
func ChunkSnapshotRequestTimeout(cutTimeout time.Duration) time.Duration {
	timeout := 2 * cutTimeout
	if timeout <= 0 {
		return 2 * DefaultChunkCutTimeout
	}
	return timeout
}
