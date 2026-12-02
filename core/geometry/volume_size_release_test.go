//go:build !swblock_lab_bigvol

package geometry

import "testing"

// A build without the lab tag keeps the release cap: 1 TiB.
func TestReleaseBuildKeepsTheCreateCap(t *testing.T) {
	if LabBigVolume || MaxNewVolumeBytes != 1<<40 {
		t.Fatalf("release build: LabBigVolume %v, MaxNewVolumeBytes %d; want false and 1 TiB", LabBigVolume, MaxNewVolumeBytes)
	}
}
