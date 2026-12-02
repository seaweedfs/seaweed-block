package chunkstore

import (
	"context"
	"errors"
	"path"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

type volumePageProbe struct {
	Filer
	calls int
}

func TestCatalogVolumeDeletePagesReleaseSourcesBeforeRootEffects(t *testing.T) {
	ctx := layout.WithFormatLevel(context.Background(), 1)
	c, filer, _, source, target := rerunFixture(t)
	now := time.Unix(0, 100)
	policy := layout.DeleteSweepPolicy{RequestBound: time.Minute, Interval: time.Second, Now: func() time.Time { return now }}
	checked := false
	filer.failDelete = func(full string) error {
		if path.Dir(full) != path.Join(c.base, target.Dir(), layout.RootDir) {
			return nil
		}
		// The fake invokes this hook under its own lock; inspect the copied
		// source entry directly rather than recursively calling the filer.
		e := filer.entries[path.Join(c.base, source.Dir(), layout.HeadName)]
		h, err := DecodeLayoutHeadEntry(e, source.ID)
		if err != nil || len(h.Snapshots["daily"].Dependents) != 0 {
			return errors.New("target root removed before durable source release")
		}
		checked = true
		return nil
	}
	defer func() { filer.failDelete = nil }()
	for range 20 {
		h, err := c.SweepVolumePage(ctx, target, okDeleteAuthority{}, policy)
		if err != nil {
			t.Fatal(err)
		}
		if h.VolumeDelete.Phase == layout.SweepPhaseWaiting {
			if !checked {
				t.Fatal("control did not reach a target root deletion")
			}
			return
		}
	}
	t.Fatal("initial pass did not finish")
}

func (f *volumePageProbe) ListEntries(ctx context.Context, dir, prefix, after string, limit uint32) ([]*filerpb.Entry, error) {
	f.calls++
	if limit == 0 || limit > layout.DeletePageLimit {
		return nil, errors.New("unbounded delete listing")
	}
	return f.Filer.ListEntries(ctx, dir, prefix, after, limit)
}

func TestCatalogVolumeDeletePageRestartsAndSweepsLateObjects(t *testing.T) {
	for _, afterWrite := range []bool{false, true} {
		t.Run(map[bool]string{false: "before cursor", true: "lost cursor reply"}[afterWrite], func(t *testing.T) {
			ctx := layout.WithFormatLevel(context.Background(), 1)
			c, v, s, _ := cleanFixture(t)
			now := int64(100)
			policy := layout.DeleteSweepPolicy{RequestBound: 10, Interval: 5, Now: func() time.Time { return time.Unix(0, now) }}
			if _, err := layout.RunMarkDeleting(ctx, s, okDeleteAuthority{}, policy); err != nil {
				t.Fatal(err)
			}
			fault := &intentCursorFault{Filer: c.f, armed: true, afterWrite: afterWrite, deletes: map[string]int{}}
			probe := &volumePageProbe{Filer: fault}
			c.f = probe
			_, err := c.SweepVolumePage(ctx, v, okDeleteAuthority{}, policy)
			if afterWrite && err != nil || !afterWrite && !errors.Is(err, errIntentCursorInterrupted) {
				t.Fatalf("injected cursor outcome: %v", err)
			}
			finish := func(phase string) {
				t.Helper()
				for range 30 {
					// Reconstruct from the filer/blobs for every bounded step.
					c, err = NewBCatalog(probe, c.b, c.base)
					if err != nil {
						t.Fatal(err)
					}
					probe.calls = 0
					h, err := c.SweepVolumePage(ctx, v, okDeleteAuthority{}, policy)
					if err != nil || probe.calls > 3 {
						t.Fatalf("bounded page: calls=%d err=%v", probe.calls, err)
					}
					if h.VolumeDelete.Phase == phase {
						return
					}
				}
				t.Fatal("delete did not finish its bounded phase sequence")
			}
			finish(layout.SweepPhaseWaiting)
			// The read-only final census is outside the bounded executor probe.
			verify, err := NewBCatalog(fault, c.b, c.base)
			if err != nil {
				t.Fatal(err)
			}
			if objects, err := verify.listObjects(ctx, v); err != nil || len(objects) != 0 {
				t.Fatalf("initial pass leaked objects: %v %v", objects, err)
			}
			late := layout.NameChunk(0, []byte("late request"))
			if err := layout.EnsureObject(ctx, s, late.Path(), []byte("late request"), "dead-holder"); err != nil {
				t.Fatal(err)
			}
			now = 120
			finish(layout.SweepPhaseSwept)
			if present(t, s, late) {
				t.Fatal("post-window pass lost the late object behind the old cursor")
			}
		})
	}
}
