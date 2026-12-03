package main

import (
	"github.com/seaweedfs/seaweed-block/core/ops"
	"strings"
	"testing"
)

// Manual run 3: an intentionally deleting/deleted old volume must not
// manufacture a failure when checking the remaining healthy volume.
func TestClusterCheckDoesNotProbeDeletingOrDeletedVolumes(t *testing.T) {
	for _, state := range []string{"deleting", "deleted"} {
		for _, local := range []bool{false, true} {
			o := &inspectionObservation{volumes: []inspectedVolume{
				{evidence: ops.VolumeEvidence{VolumeID: "kept", Status: ops.ObservationStatusOK}, local: true},
				{evidence: ops.VolumeEvidence{VolumeID: "gone", Status: state}, local: true},
			}}
			calls := 0
			f := o.each(local, func(v inspectedVolume) checkFinding {
				calls++
				if v.evidence.VolumeID == "gone" {
					return checkFinding{Status: "FAIL", Finding: "deleted holder has no lease or status endpoint"}
				}
				return checkFinding{Status: "ok", Finding: "healthy"}
			})
			if f.Status == "FAIL" || calls != 1 || !strings.Contains(f.Finding, "gone: "+state) {
				t.Fatalf("state=%s local=%v calls=%d result=%+v", state, local, calls, f)
			}
		}
	}
}
