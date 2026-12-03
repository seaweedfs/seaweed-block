package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

type timedBatchFiler struct {
	Filer
	mu              sync.Mutex
	id              layout.VolumeID
	start           time.Time
	maxHold         time.Duration
	deletes         int
	tagDelay        time.Duration
	preparationHeld bool
	tagSeen         map[string]bool
}

func (f *timedBatchFiler) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	if f.tagDelay > 0 && strings.Contains(dir, "/pool/") {
		f.mu.Lock()
		if f.tagSeen == nil {
			f.tagSeen = map[string]bool{}
		}
		key := dir + "/" + name
		delay := !f.tagSeen[key]
		f.tagSeen[key] = true
		if delay {
			f.preparationHeld = f.preparationHeld || !f.start.IsZero()
		}
		f.mu.Unlock()
		if delay {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(f.tagDelay):
			}
		}
	}
	return f.Filer.LookupEntry(ctx, dir, name)
}

func TestMaintenanceSlowPreparationDoesNotHoldSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		cat, ref, _, _ := cleanFixture(t)
		observed := &timedBatchFiler{Filer: cat.f, id: ref.ID, tagDelay: 6 * time.Second}
		cat.f = observed
		started := time.Now()
		if _, _, err := cleanVia(ctx, cat, ref, cleanHolder); err != nil {
			t.Fatal(err)
		}
		if observed.preparationHeld || time.Since(started) < 12*time.Second || observed.maxHold > 5*time.Second || observed.deletes != 2 {
			t.Fatalf("elapsed=%v held during preparation=%v max hold=%v removed=%d", time.Since(started), observed.preparationHeld, observed.maxHold, observed.deletes)
		}
	})
}

type missingBatchPreparationFiler struct {
	Filer
	id     layout.VolumeID
	closed bool
}

func (f *missingBatchPreparationFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	if err := f.Filer.UpdateEntry(ctx, dir, e, expected); err != nil {
		return err
	}
	if e.Name == layout.HeadName {
		h, err := DecodeLayoutHeadEntry(e, f.id)
		if err != nil {
			return err
		}
		if h.Activity.Kind == layout.ActIdle {
			f.closed = true
		}
	}
	return nil
}

func (f *missingBatchPreparationFiler) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	if name == layout.HeadName && f.closed {
		return nil, ErrNotFound
	}
	return f.Filer.LookupEntry(ctx, dir, name)
}

func TestMaintenanceBatchPreparationAbsentHeadRefuses(t *testing.T) {
	ctx := context.Background()
	cat, ref, st, orphans := cleanFixture(t)
	cat.f = &missingBatchPreparationFiler{Filer: cat.f, id: ref.ID}
	if _, _, err := cleanVia(ctx, cat, ref, cleanHolder); !errors.Is(err, layout.ErrHeadAbsent) {
		t.Fatalf("missing HEAD accepted for preparation: %v", err)
	}
	for _, n := range orphans {
		if !present(t, st, n) {
			t.Fatal("absent HEAD permitted candidate removal")
		}
	}
}

type preparationRaceFiler struct {
	Filer
	id                layout.VolumeID
	cleanSeen, closed bool
	reads             int
	armed             atomic.Bool
	beforeBegin       func()
}

func (f *preparationRaceFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	if err := f.Filer.UpdateEntry(ctx, dir, e, expected); err != nil {
		return err
	}
	if e.Name == layout.HeadName {
		h, err := DecodeLayoutHeadEntry(e, f.id)
		if err != nil {
			return err
		}
		if h.Activity.Kind == layout.ActClean {
			f.cleanSeen = true
		}
		if h.Activity.Kind == layout.ActIdle && f.cleanSeen {
			f.closed = true
		}
	}
	return nil
}

func (f *preparationRaceFiler) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	if strings.Contains(dir, "/pool/") && strings.HasPrefix(name, "4-") {
		f.armed.Store(true)
	}
	if name == layout.HeadName && f.closed && f.armed.Load() {
		f.reads++
		// Candidate4 arms this at its tag read. Publish after preparation's
		// authoritative read, just before Begin observes the new generation.
		if f.reads == 2 && f.beforeBegin != nil {
			publish := f.beforeBegin
			f.beforeBegin = nil
			publish()
		}
	}
	return f.Filer.LookupEntry(ctx, dir, name)
}

func TestMaintenanceBatchRefusesPublicationAfterPreparation(t *testing.T) {
	ctx := context.Background()
	cat, ref, st, orphans := cleanFixture(t)
	data := bytes.Repeat([]byte{4}, 4096)
	needed := layout.NameChunk(4, data)
	if err := layout.EnsureObject(ctx, st, needed.Path(), data, "ended"); err != nil {
		t.Fatal(err)
	}
	published := false
	f := &preparationRaceFiler{Filer: cat.f, id: ref.ID}
	f.beforeBegin = func() {
		live := layout.NameChunk(1, bytes.Repeat([]byte{7}, 4096))
		prev := map[uint64]layout.Ref{1: {Owner: ref.Name, OwnerID: ref.ID, Chunk: live}}
		next := map[uint64]layout.Ref{1: prev[1], 4: {Owner: ref.Name, OwnerID: ref.ID, Chunk: needed}}
		commitImage(t, st, ref.Name, "after-preparation", prev, next, map[uint64][]byte{4: data}, 2, "later")
		published = true
	}
	cat.f = f
	if _, _, err := cleanVia(ctx, cat, ref, cleanHolder); !errors.Is(err, layout.ErrPrecondition) {
		t.Fatalf("stale preparation was not refused: %v", err)
	}
	if !published || !present(t, st, needed) {
		t.Fatal("missed publication or removed its candidate")
	}
	for _, n := range orphans {
		if !present(t, st, n) {
			t.Fatalf("stale prepared batch applied effects before refusing: %s", n)
		}
	}
	h, _, err := st.ReadHead(ctx)
	if err != nil || h.Activity.Kind != layout.ActIdle {
		t.Fatalf("refusal left activity: %+v %v", h.Activity, err)
	}
	if _, _, err := cleanVia(ctx, cat, ref, cleanHolder); err != nil {
		t.Fatalf("fresh pass: %v", err)
	}
	if !present(t, st, needed) {
		t.Fatal("fresh pass removed the re-referenced candidate")
	}
}

func (f *timedBatchFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.Filer.UpdateEntry(ctx, dir, e, expected); err != nil {
		return err
	}
	if e.Name == layout.HeadName {
		h, err := DecodeLayoutHeadEntry(e, f.id)
		if err != nil {
			return err
		}
		if h.Activity.Kind == layout.ActClean && f.start.IsZero() {
			f.start = time.Now()
		}
		if h.Activity.Kind != layout.ActClean && !f.start.IsZero() {
			f.maxHold = max(f.maxHold, time.Since(f.start))
			f.start = time.Time{}
		}
	}
	return nil
}

func (f *timedBatchFiler) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	if strings.Contains(dir, "/pool/") {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	if err := f.Filer.DeleteEntry(ctx, dir, name, expected); err != nil {
		return err
	}
	if strings.Contains(dir, "/pool/") {
		f.mu.Lock()
		f.deletes++
		f.mu.Unlock()
	}
	return nil
}

func TestMaintenanceFiveSecondBatchLetsSnapshotDeleteFinish(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		cat, ref, st, _ := cleanFixture(t)
		// Existing orphan 2 plus 998 new candidates in shard0, and the existing
		// shard1 orphan: exactly 1000 slow removals; the live chunk stays intact.
		for i := uint64(4); i < 1002; i++ {
			data := bytes.Repeat([]byte{byte(i)}, 4096)
			n := layout.NameChunk(i, data)
			if err := layout.EnsureObject(ctx, st, n.Path(), data, "ended"); err != nil {
				t.Fatal(err)
			}
		}
		h, _, _ := st.ReadHead(ctx)
		h.Version = layout.HeadVersion1
		snap := h.Snapshots["s"]
		snap.Gen = h.Gen + 1
		h.Snapshots["s"] = snap
		if err := st.UpdateHead(ctx, h.Gen, h, layout.CauseCommit); err != nil {
			t.Fatal(err)
		}
		op, err := st.AdmitSnapshotDeleteOperation(ctx, "concurrent-delete", "s", SnapshotDeleteTarget(st, "s", 0))
		if err != nil {
			t.Fatal(err)
		}
		observed := &timedBatchFiler{Filer: cat.f, id: ref.ID}
		cat.f = observed
		deleteDone := make(chan error, 1)
		deleteCtx, deleteCancel := context.WithTimeout(ctx, 30*time.Second)
		defer deleteCancel()
		started := time.Now()
		var deletedAt time.Time
		go func() {
			// Ensure the first request meets the open slow batch.
			time.Sleep(time.Second)
			for {
				answer, err := cat.RunSnapshotDeleteOperation(deleteCtx, ref, op, nil)
				if err == nil && answer.State == "succeeded" {
					deletedAt = time.Now()
					deleteDone <- nil
					return
				}
				if err != nil && !errors.Is(err, layout.ErrBusy) && !errors.Is(err, layout.ErrPrecondition) {
					deleteDone <- err
					return
				}
				select {
				case <-deleteCtx.Done():
					deleteDone <- deleteCtx.Err()
					return
				case <-time.After(100 * time.Millisecond):
				}
				op, err = st.ReadSnapshotOperationHandle(deleteCtx, op.ID, op.Verb, op.Instance, op.Sequence)
				if err != nil {
					deleteDone <- err
					return
				}
			}
		}()
		res, _, err := cleanVia(ctx, cat, ref, cleanHolder)
		if err != nil {
			t.Fatal(err)
		}
		if err := <-deleteDone; err != nil {
			t.Fatalf("concurrent snapshot delete: %v; max session hold=%v", err, observed.maxHold)
		}
		t.Logf("max session hold=%v; concurrent delete completed at=%v; slow removals=%d", observed.maxHold, deletedAt.Sub(started), observed.deletes)
		if observed.maxHold > 5050*time.Millisecond || deletedAt.Sub(started) >= 30*time.Second || observed.deletes != 1000 || res.Removed != 1000 {
			// CleanResult has aggregate removals; all seeded slow deletions must
			// finish even when a timer cuts a short final page into more batches.
			t.Fatalf("hold=%v delete at=%v slow removals=%d result=%+v", observed.maxHold, deletedAt.Sub(started), observed.deletes, res)
		}
		live := layout.NameChunk(1, bytes.Repeat([]byte{7}, 4096))
		if !present(t, st, live) {
			t.Fatal("live chunk removed")
		}
	})
}
