package main

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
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
	if err := h.PruneUnusedSpecPlacements(context.Background(), []string{"kept"}); err != nil {
		t.Fatal(err)
	}
	if _, ok := h.Lifecycle().Placements.GetPlacement("unused"); ok {
		t.Fatal("spec-removed unused restore target still has its placement")
	}
	if _, ok := h.Lifecycle().Placements.GetPlacement("kept"); !ok {
		t.Fatal("current spec placement was removed")
	}
}

func TestClusterSpecCleanupKeepsRecordsBindingsAuthorityAndSeed(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	disk, err := authority.NewFileAuthorityStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := disk.Put(authority.DurableRecord{VolumeID: "line", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1, WriteSeq: 1, DataAddr: "127.0.0.1:19001", CtrlAddr: "127.0.0.1:19002"}); err != nil {
		t.Fatal(err)
	}
	_ = disk.Close()
	h, err := master.New(master.Config{Listen: "127.0.0.1:0", AuthorityStoreDir: dir, LifecycleStoreDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		h.Start()
		closeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		_ = h.Close(closeCtx)
	}()
	var intents []lifecycle.PlacementIntent
	for _, id := range []string{"line", "record", "bound", "reserved", "spec", "seed", "unused"} {
		intents = append(intents, lifecycle.PlacementIntent{VolumeID: id, DesiredRF: 1, Slots: []lifecycle.PlacementSlotIntent{{ServerID: "s1", ReplicaID: "r1", Source: lifecycle.PlacementSourceExistingReplica}}})
	}
	if err := importLifecyclePlacementIntents(h, intents); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Lifecycle().Volumes.CreateVolume(lifecycle.VolumeSpec{VolumeID: "record", SizeBytes: 1 << 20, ReplicationFactor: 1}); err != nil {
		t.Fatal(err)
	}
	if err := h.Lifecycle().WorkspaceBindings.Register(lifecycle.WorkspaceBinding{VolumeID: "bound", ServerID: "s1", DataAddr: "127.0.0.1:19011", CtrlAddr: "127.0.0.1:19012"}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Lifecycle().Deletions.Admit("reserved", "delete"); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Lifecycle().Deletions.Commit("reserved", "delete"); err != nil {
		t.Fatal(err)
	}
	if err := h.PruneUnusedSpecPlacements(ctx, []string{"spec", "seed"}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"line", "record", "bound", "reserved", "spec", "seed"} {
		if _, ok := h.Lifecycle().Placements.GetPlacement(id); !ok {
			t.Errorf("removed %s which still holds work or remains desired", id)
		}
	}
	if _, ok := h.Lifecycle().Placements.GetPlacement("unused"); ok {
		t.Fatal("unused placement remains")
	}
	if !h.Lifecycle().Deletions.CommittedSnapshot("reserved") {
		t.Fatal("committed tombstone lost")
	}
}
