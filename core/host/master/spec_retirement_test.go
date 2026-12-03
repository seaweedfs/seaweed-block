package master

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	"github.com/seaweedfs/seaweed-block/core/ops"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestSpecRetirementReadsHeadOnlyAfterLeaseAndKeepsTombstone(t *testing.T) {
	h, lc, _, _, now := neverCreatedVolume(t, false)
	ctx := context.Background()
	if err := h.VolumeDeleteAuthority("v", "retire").Reserve(ctx); err != nil {
		t.Fatal(err)
	}
	h.specDesired = map[string]bool{}
	var reads atomic.Int32
	headState := "absent"
	h.cfg.LayoutReadHead = func(context.Context, lifecycle.VolumeSpec) (layout.Head, error) {
		reads.Add(1)
		if headState == "absent" {
			return layout.Head{}, layout.ErrHeadAbsent
		}
		return layout.Head{State: headState}, nil
	}
	if err := h.ReconcileDeletedSpecVolumes(ctx); err != nil {
		t.Fatal(err)
	}
	if reads.Load() != 0 {
		t.Fatal("HEAD read before no-live-lease check passed")
	}
	if !slices.Contains(h.volumesServedBy("node-a"), "v") {
		t.Fatal("live creating lease no longer holds work")
	}
	// A late creating holder filled the formerly absent HEAD before its
	// lease ended. Only a new post-barrier read may decide retirement.
	headState = layout.StateLive
	now.Add(int64(2 * time.Minute))
	if err := h.ReconcileDeletedSpecVolumes(ctx); err != nil {
		t.Fatal(err)
	}
	if reads.Load() != 1 {
		t.Fatalf("fresh post-barrier reads=%d", reads.Load())
	}
	if _, ok := h.Lifecycle().Volumes.GetVolume("v"); !ok {
		t.Fatal("retired from stale absent HEAD")
	}
	headState = "absent"
	if err := h.ReconcileDeletedSpecVolumes(ctx); err != nil {
		t.Fatal(err)
	}
	if _, ok := h.Lifecycle().Volumes.GetVolume("v"); ok {
		t.Fatal("retired volume record remains")
	}
	if _, ok := h.Lifecycle().Placements.GetPlacement("v"); ok {
		t.Fatal("retired placement remains")
	}
	if _, ok := h.Publisher().VolumeAuthorityLine("v"); ok {
		t.Fatal("retired authority line remains")
	}
	if _, ok, err := h.Lifecycle().WorkspaceBindings.Get("v"); err != nil || ok {
		t.Fatalf("retired binding: %t %v", ok, err)
	}
	if !h.Lifecycle().Deletions.CommittedSnapshot("v") {
		t.Fatal("tombstone removed")
	}
	if _, err := lc.CreateVolume(ctx, &control.CreateVolumeRequest{VolumeId: "v", SizeBytes: 1 << 20, ReplicationFactor: 1}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("recreate after retirement: %v", err)
	}
	if err := h.ReconcileDeletedSpecVolumes(ctx); err != nil {
		t.Fatal(err)
	}
	if reads.Load() != 2 {
		t.Fatalf("retired volume still causes HEAD reads: %d", reads.Load())
	}
	if err := h.Publisher().NoLiveWorkspaceLease(ctx, "v"); err != nil {
		t.Fatalf("delete cannot resume: %v", err)
	}
}

func TestSpecRetirementRequiresDeletedOrAbsentAndReadableHead(t *testing.T) {
	for _, state := range []string{"live", "deleting", "deleted", "absent", "unread"} {
		t.Run(state, func(t *testing.T) {
			h, _, _, _, now := neverCreatedVolume(t, false)
			ctx := context.Background()
			if err := h.VolumeDeleteAuthority("v", "retire").Reserve(ctx); err != nil {
				t.Fatal(err)
			}
			now.Add(int64(2 * time.Minute))
			h.specDesired = map[string]bool{}
			h.cfg.LayoutReadHead = func(context.Context, lifecycle.VolumeSpec) (layout.Head, error) {
				switch state {
				case "absent":
					return layout.Head{}, layout.ErrHeadAbsent
				case "unread":
					return layout.Head{}, errors.New("remote unavailable")
				case "live":
					return layout.Head{}, nil
				}
				return layout.Head{State: state}, nil
			}
			if err := h.ReconcileDeletedSpecVolumes(ctx); err != nil {
				t.Fatal(err)
			}
			_, kept := h.Lifecycle().Volumes.GetVolume("v")
			wantKept := state != "deleted" && state != "absent"
			if kept != wantKept {
				t.Fatalf("state=%s record kept=%t want=%t", state, kept, wantKept)
			}
			if state == "deleting" {
				v := h.observationVolume("v", lifecycle.VolumeRecord{}, lifecycle.PlacementIntent{})
				if v.Status != ops.ObservationStatusDeleting || clusterStatus([]ops.VolumeEvidence{v}, nil) != ops.ObservationStatusOK {
					t.Fatalf("deleting degrades cluster: %+v", v)
				}
				if slices.Contains(h.volumesServedBy("node-a"), "v") {
					t.Fatal("deleting with expired lease still holds work")
				}
			}
			if !h.Lifecycle().Deletions.CommittedSnapshot("v") {
				t.Fatal("retirement discarded tombstone")
			}
		})
	}
}

func TestSpecRetirementDoesNotUseAbsentHeadWithoutReservation(t *testing.T) {
	h, _, _, _, now := neverCreatedVolume(t, false)
	now.Add(int64(2 * time.Minute))
	h.specDesired = map[string]bool{}
	reads := 0
	h.cfg.LayoutReadHead = func(context.Context, lifecycle.VolumeSpec) (layout.Head, error) {
		reads++
		return layout.Head{}, layout.ErrHeadAbsent
	}
	if err := h.ReconcileDeletedSpecVolumes(context.Background()); err != nil {
		t.Fatal(err)
	}
	if reads != 0 {
		t.Fatalf("unreserved volume read for retirement: %d", reads)
	}
	if _, ok := h.Lifecycle().Volumes.GetVolume("v"); !ok {
		t.Fatal("unreserved absent HEAD caused retirement")
	}
}
