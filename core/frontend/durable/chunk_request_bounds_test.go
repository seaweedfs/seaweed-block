package durable

import (
	"testing"
	"time"
)

func TestChunkSnapshotRequestTimeout(t *testing.T) {
	for _, tc := range []struct {
		cut, want time.Duration
	}{
		{0, 10 * time.Minute},
		{DefaultChunkCutTimeout, 10 * time.Minute},
		{7 * time.Minute, 14 * time.Minute},
	} {
		if got := ChunkSnapshotRequestTimeout(tc.cut); got != tc.want {
			t.Fatalf("cut %v: request bound %v, want %v", tc.cut, got, tc.want)
		}
	}
}
