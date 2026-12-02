package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"path"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc"
)

type sweepEvidenceClient struct {
	control.ClusterEvidenceServiceClient
	level uint32
	names []string
}

func (s sweepEvidenceClient) GetClusterStatus(ctx context.Context, _ *control.GetClusterStatusRequest, _ ...grpc.CallOption) (*control.ClusterStatusResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := &control.ClusterStatusResponse{FormatLevel: s.level}
	for _, name := range s.names {
		out.Volumes = append(out.Volumes, &control.VolumeEvidence{VolumeId: name})
	}
	return out, nil
}

type sweepLifecycleClient struct {
	control.LifecycleServiceClient
	reservations, leaseChecks int
}

func (s *sweepLifecycleClient) ReserveVolumeDeletion(context.Context, *control.MarkVolumeDeletingRequest, ...grpc.CallOption) (*control.MarkVolumeDeletingResponse, error) {
	s.reservations++
	return &control.MarkVolumeDeletingResponse{}, nil
}

func (s *sweepLifecycleClient) CheckVolumeNoLiveLease(context.Context, *control.MarkVolumeDeletingRequest, ...grpc.CallOption) (*control.MarkVolumeDeletingResponse, error) {
	s.leaseChecks++
	return &control.MarkVolumeDeletingResponse{}, nil
}

func TestVolumeDeleteNoWaitAndSweepAllResumeTheDurableCursor(t *testing.T) {
	for _, tc := range []struct {
		name   string
		args   []string
		window time.Duration
	}{
		{name: "default", window: 20 * time.Minute},
		{name: "longer cut", args: []string{"--holder-cut-timeout", "7m"}, window: 28 * time.Minute},
		{name: "longer metadata", args: []string{"--holder-metadata-timeout", "16m"}, window: 32 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) { testVolumeDeleteNoWaitAndSweepAllResumeTheDurableCursor(t, tc.args, tc.window) })
	}
}

func testVolumeDeleteNoWaitAndSweepAllResumeTheDurableCursor(t *testing.T, extraArgs []string, window time.Duration) {
	store := newMemChunkStore()
	useMemChunkStore(t, store)
	v := cliVolume(t, store, "sweep-test", "daily")
	testIDs.Store(v.Name, v.ID)
	live := cliVolume(t, store, "sweep-untouched", "daily")
	testIDs.Store(live.Name, live.ID)
	if err := store.CreateEntry(context.Background(), path.Join(defaultChunkPathCLI, v.Dir(), layout.PoolDir), &filerpb.Entry{Name: "0", IsDirectory: true}, false); err != nil {
		t.Fatal(err)
	}
	client := &sweepLifecycleClient{}
	previous := volumeCatalogDial
	volumeCatalogDial = func(string) (control.LifecycleServiceClient, control.ClusterEvidenceServiceClient, func() error, error) {
		return client, sweepEvidenceClient{level: 1, names: []string{v.Name, live.Name}}, func() error { return nil }, nil
	}
	t.Cleanup(func() { volumeCatalogDial = previous })
	args := []string{v.Name, "--master", "m:1", "--chunk-filer", "f:1", "--json", "--no-wait-sweep"}
	args = append(args, extraArgs...)
	var out, diagnostic bytes.Buffer
	if exit := runVolume(append([]string{"delete"}, args...), &out, &diagnostic); exit != 0 {
		t.Fatalf("delete exit=%d stdout=%s stderr=%s", exit, &out, &diagnostic)
	}
	var answers []volumeSweepAnswer
	if err := json.Unmarshal(out.Bytes(), &answers); err != nil || len(answers) != 1 || !answers[0].SweepPending || answers[0].State != "sweep_pending" {
		t.Fatalf("not one pending JSON answer: %s %v", &out, err)
	}
	cat, err := chunkstore.NewBCatalog(store, store, defaultChunkPathCLI)
	if err != nil {
		t.Fatal(err)
	}
	h, found, err := cat.ReadHead(context.Background(), v)
	if err != nil || !found || h.State != layout.StateDeleted || h.VolumeDelete == nil || h.VolumeDelete.ResweepUntilNs-h.VolumeDelete.ResweepStartNs != int64(window) {
		t.Fatalf("pending window not durable: %+v %v", h, err)
	}
	before := *h.VolumeDelete
	if client.reservations != 1 || client.leaseChecks != 1 {
		t.Fatalf("admission repeated per page: %+v", client)
	}
	out.Reset()
	diagnostic.Reset()
	if exit := volumeCatalogDelete(context.Background(), []string{"--all", "--master", "m:1", "--chunk-filer", "f:1", "--no-wait-sweep", "--json"}, true, &out, &diagnostic); exit != 0 {
		t.Fatalf("resume all exit=%d stdout=%s stderr=%s", exit, &out, &diagnostic)
	}
	h, _, err = cat.ReadHead(context.Background(), v)
	if err != nil || *h.VolumeDelete != before || client.reservations != 1 || client.leaseChecks != 1 {
		t.Fatalf("resume reset the policy or required the old receipt: %+v %v", h.VolumeDelete, err)
	}
	untouched, _, err := cat.ReadHead(context.Background(), live)
	if err != nil || untouched.State != layout.StateLive || untouched.VolumeDelete != nil {
		t.Fatalf("sweep --all admitted deletion of a live volume: %+v %v", untouched, err)
	}
	// The existing status surface exposes pending sweeps additively.
	exit, status, _ := runChunk(cliArgs("show", volArgs("volume", v))...)
	if exit != 0 || !bytes.Contains([]byte(status), []byte(`"sweep_pending":true`)) {
		t.Fatalf("pending sweep absent from status: exit=%d %s", exit, status)
	}
}

func TestVolumeDeleteOldMasterRefusesUpgradeBeforeReservation(t *testing.T) {
	store := newMemChunkStore()
	useMemChunkStore(t, store)
	v := cliVolume(t, store, "old-master", "daily")
	testIDs.Store(v.Name, v.ID)
	client := &sweepLifecycleClient{}
	previous := volumeCatalogDial
	volumeCatalogDial = func(string) (control.LifecycleServiceClient, control.ClusterEvidenceServiceClient, func() error, error) {
		return client, sweepEvidenceClient{}, func() error { return nil }, nil
	}
	t.Cleanup(func() { volumeCatalogDial = previous })
	var out, diagnostic bytes.Buffer
	exit := volumeCatalogDelete(context.Background(), []string{v.Name, "--master", "m:1", "--chunk-filer", "f:1", "--json", "--no-wait-sweep"}, false, &out, &diagnostic)
	if exit != 1 || client.reservations != 0 || client.leaseChecks != 0 {
		t.Fatalf("old master admitted format upgrade: exit=%d client=%+v stdout=%s", exit, client, &out)
	}
}

func TestVolumeSweepAbsentHEADDoesNotReserve(t *testing.T) {
	store := newMemChunkStore()
	useMemChunkStore(t, store)
	id, err := layout.NewVolumeID()
	if err != nil {
		t.Fatal(err)
	}
	testIDs.Store("absent-sweep", id)
	client := &sweepLifecycleClient{}
	previous := volumeCatalogDial
	volumeCatalogDial = func(string) (control.LifecycleServiceClient, control.ClusterEvidenceServiceClient, func() error, error) {
		return client, sweepEvidenceClient{level: 1}, func() error { return nil }, nil
	}
	t.Cleanup(func() { volumeCatalogDial = previous })
	var out, diagnostic bytes.Buffer
	exit := volumeCatalogDelete(context.Background(), []string{"absent-sweep", "--master", "m:1", "--chunk-filer", "f:1", "--json", "--no-wait-sweep"}, true, &out, &diagnostic)
	if exit != 1 || client.reservations != 0 || !bytes.Contains(out.Bytes(), []byte(`"code":"volume_not_found"`)) {
		t.Fatalf("absent HEAD admitted deletion: exit=%d reservations=%d stdout=%s", exit, client.reservations, &out)
	}
}

func TestVolumeSweepForegroundWaitAndInterruption(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	now := time.Unix(0, 100)
	waited, calls := 0, 0
	h, err := driveVolumeSweep(ctx, func(context.Context) (layout.Head, error) {
		calls++
		p := &layout.VolumeDeletePosition{Phase: layout.SweepPhaseWaiting, NextResweepNs: 105}
		if calls == 2 {
			p.Phase = layout.SweepPhaseSwept
		}
		return layout.Head{State: layout.StateDeleted, VolumeDelete: p}, nil
	}, false, func() time.Time { return now }, func(_ context.Context, d time.Duration) error {
		waited++
		if d != 5 {
			t.Fatalf("wrong wake-up: %s", d)
		}
		now = now.Add(d)
		return nil
	}, func(layout.Head) {})
	if err != nil || waited != 1 || calls != 2 || h.VolumeDelete.Phase != layout.SweepPhaseSwept {
		t.Fatalf("foreground exited before swept: %+v %v calls=%d waits=%d", h, err, calls, waited)
	}
	_, err = driveVolumeSweep(ctx, func(context.Context) (layout.Head, error) {
		return layout.Head{State: layout.StateDeleted, VolumeDelete: &layout.VolumeDeletePosition{Phase: layout.SweepPhaseWaiting, NextResweepNs: 110}}, nil
	}, false, func() time.Time { return now }, func(ctx context.Context, _ time.Duration) error { cancel(); return ctx.Err() }, func(layout.Head) {})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("interrupted wait did not return resumable cancellation: %v", err)
	}
	var out, diagnostic bytes.Buffer
	if exit := volumeCatalogDelete(ctx, []string{"bad", "--master", "m:1", "--chunk-filer", "f:1"}, false, &out, &diagnostic); exit != 75 {
		t.Fatalf("interrupted command exit=%d, want 75", exit)
	}
}
