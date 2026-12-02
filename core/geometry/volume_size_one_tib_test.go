//go:build !swblock_lab_bigvol

package geometry

import (
	"errors"
	"testing"
)

// In a release build a new volume of 1 TiB (262,144 chunks of 4 MiB) is
// created; one block or one chunk more is refused, naming the maximum.
func TestANewVolumeOfOneTiBIsCreated(t *testing.T) {
	const oneTiB = uint64(1) << 40
	if err := ValidateNewVolumeSize(oneTiB); err != nil {
		t.Fatalf("a new volume of 1 TiB is refused: %v", err)
	}
	for _, over := range []uint64{4096, 4 << 20} {
		if err := ValidateNewVolumeSize(oneTiB + over); !errors.Is(err, ErrVolumeTooLarge) {
			t.Fatalf("a new volume of 1 TiB + %d bytes: %v, want %v", over, err, ErrVolumeTooLarge)
		}
	}
}
