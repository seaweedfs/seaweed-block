package durable_test

import (
	"bytes"
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable/testutil"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

type holdSnapshotHeadFiler struct {
	chunkstore.Filer
	entered      chan struct{}
	release      chan struct{}
	once         atomic.Bool
	armed        atomic.Bool
	landOnCancel bool
}

func (f *holdSnapshotHeadFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	if f.armed.Load() && e.Name == layout.HeadName && bytes.Contains(e.Content, []byte(`"interrupted"`)) && f.once.CompareAndSwap(false, true) {
		close(f.entered)
		select {
		case <-ctx.Done():
			if f.landOnCancel {
				if err := f.Filer.UpdateEntry(context.WithoutCancel(ctx), dir, e, expected); err != nil {
					return err
				}
			}
			return ctx.Err()
		case <-f.release:
		}
	}
	return f.Filer.UpdateEntry(ctx, dir, e, expected)
}

func TestDetachCancelsScheduledSnapshotHeadAndStillSeals(t *testing.T) {
	for _, plain := range []bool{false, true} {
		for _, landed := range []bool{false, true} {
			t.Run(fmt.Sprintf("plain=%t/landed=%t", plain, landed), func(t *testing.T) { testDetachCanceledSnapshot(t, plain, landed) })
		}
	}
}
func testDetachCanceledSnapshot(t *testing.T, plain, landed bool) {
	fixture := testutil.NewLayoutFixture(t, "v1", pcBlocks, pcChunkBlocks)
	f := &holdSnapshotHeadFiler{Filer: fixture.Filer, landOnCancel: landed, entered: make(chan struct{}), release: make(chan struct{})}
	cat, err := chunkstore.NewBCatalog(f, fixture.Blobs, "/provider-test")
	if err != nil {
		t.Fatal(err)
	}
	fixture.Catalog = cat
	var p *durable.DurableProvider
	cfg := durable.ProviderConfig{Impl: durable.ImplWALStoreChunk, StorageRoot: t.TempDir(), BlockSize: 4096, NumBlocks: pcBlocks, ChunkBlocks: pcChunkBlocks, ChunkSnapshotPeriod: time.Hour}
	cfg.ChunkScheduledSnapshot = func(ctx context.Context, volume string, _ time.Time, _ func(context.Context) (storage.ChunkHead, error)) error {
		if !f.armed.Load() {
			return &durable.SnapshotSkip{Reason: "fixture not armed"}
		}
		_, err := p.SnapshotVolume(ctx, volume, "interrupted", layout.SnapshotMeta{Class: layout.ClassScheduled})
		return err
	}
	fixture.Configure(&cfg)
	p, err = durable.NewDurableProvider(cfg, v1View())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { close(f.release); _ = p.Close() })
	openRecovered(t, p)
	b, err := p.Open(context.Background(), "v1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = b.Write(context.Background(), 4096, block(1)); err != nil {
		t.Fatal(err)
	}
	if _, err = p.CutVolume(context.Background(), "v1", 0); err != nil {
		t.Fatal(err)
	}
	f.armed.Store(true)
	if !p.ScheduleSnapshotNow("v1") {
		t.Fatal("snapshot not scheduled")
	}
	select {
	case <-f.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("snapshot never reached its HEAD update")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var r storage.ChunkCutResult
	if plain {
		r, _, err = p.DetachVolumePlain(ctx, "v1")
	} else {
		r, _, err = p.DetachVolume(ctx, "v1")
	}
	if err != nil || r.Head.State != storage.ChunkHeadDetached {
		t.Fatalf("detach after canceled snapshot HEAD: state=%q err=%v", r.Head.State, err)
	}
	h, found, err := cat.ReadHead(ctx, fixture.Ref)
	if err != nil || !found || h.State != layout.StateDetached {
		t.Fatalf("remote seal: %+v found=%v err=%v", h, found, err)
	}
	if _, named := h.Snapshots["interrupted"]; named != landed {
		t.Fatalf("snapshot presence=%v, actual applied write=%v", named, landed)
	}
}
