package main

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/host/master"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
)

// Manual run 2: a placement-only restore target was never created, then
// removed from the spec. A new start must not retain that unused intent.
func TestClusterSpecImportRemovesUnusedPlacementMissingFromSpec(t *testing.T) {
	h, err := master.New(master.Config{Listen: "127.0.0.1:0", AuthorityStoreDir: t.TempDir(), LifecycleStoreDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		h.Start()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = h.Close(ctx)
	}()
	intent := func(id string) lifecycle.PlacementIntent {
		return lifecycle.PlacementIntent{VolumeID: id, DesiredRF: 1, Slots: []lifecycle.PlacementSlotIntent{{ServerID: "s1", ReplicaID: "r1", Source: lifecycle.PlacementSourceExistingReplica}}}
	}
	if err := importLifecyclePlacementIntents(h, []lifecycle.PlacementIntent{intent("unused"), intent("kept")}); err != nil {
		t.Fatal(err)
	}
	// The next import is the complete desired spec; neither volume has been
	// created, assigned, bound, or queued because this host has not started.
	if err := importLifecyclePlacementIntents(h, []lifecycle.PlacementIntent{intent("kept")}); err != nil {
		t.Fatal(err)
	}
	if _, ok := h.Lifecycle().Placements.GetPlacement("unused"); ok {
		t.Fatal("spec-removed unused restore target still has its placement")
	}
	if _, ok := h.Lifecycle().Placements.GetPlacement("kept"); !ok {
		t.Fatal("current spec placement was removed")
	}
}
