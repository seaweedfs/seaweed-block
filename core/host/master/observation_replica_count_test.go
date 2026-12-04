package master

import (
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	"github.com/seaweedfs/seaweed-block/core/ops"
)

// A node's replica count is the replica rows that name it, so it agrees
// with the volume rows the same answer shows (a moved primary's row names
// its issued holder); a row with no server counts nowhere.
func TestNodeReplicaCountIsTheRowsThatNameIt(t *testing.T) {
	nodes := []lifecycle.NodeRegistration{{ServerID: "s1"}, {ServerID: "s2"}}
	volumes := []ops.VolumeEvidence{
		{VolumeID: "v1", PrimaryNode: "s2", Replicas: []ops.ReplicaEvidence{{ReplicaID: "r1", ServerID: "s2"}}},
		{VolumeID: "v2", Replicas: []ops.ReplicaEvidence{{ReplicaID: "r1", ServerID: "s2"}, {ReplicaID: "r2", ServerID: ""}}},
	}
	none := func(string) (time.Time, bool) { return time.Time{}, false }
	counts := map[string]int{}
	for _, n := range observationNodes(nodes, volumes, none) {
		counts[n.NodeName] = n.ReplicaCount
	}
	if counts["s1"] != 0 || counts["s2"] != 2 {
		t.Fatalf("replica counts %v, want s1 0 and s2 2", counts)
	}
}
