package main

import (
	"bytes"
	"context"
	"path"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable/testutil"
)

type progressingDeleteFiler struct{ chunkstore.Filer }

func (f progressingDeleteFiler) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	if strings.Contains(dir, "/pool/") {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(15 * time.Second):
		}
	}
	return f.Filer.DeleteEntry(ctx, dir, name, expected)
}

// A real callback, catalog sweep and provider status cross the old total bound.
func TestRealMaintenanceProgressingPastOneMinuteCompletes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		fixture := testutil.NewLayoutFixture(t, "v1", 256, 16)
		cfg := durable.ProviderConfig{Impl: durable.ImplWALStoreChunk, StorageRoot: t.TempDir(), BlockSize: 4096, NumBlocks: 256, ChunkBlocks: 16, ChunkMaintenanceInterval: time.Hour, ChunkMaintenanceTimeout: time.Minute, ChunkStagger: true}
		fixture.Configure(&cfg)
		cat, err := chunkstore.NewBCatalog(progressingDeleteFiler{fixture.Filer}, fixture.Blobs, "/provider-test")
		if err != nil {
			t.Fatal(err)
		}
		var p *durable.DurableProvider
		cfg.ChunkMaintenance = newChunkMaintenance(cat, fixture.Ref, func(ctx context.Context) (layoutCleaner, error) {
			r, e := p.LayoutRemote(ctx, "v1")
			if e != nil {
				return nil, e
			}
			return r.(layoutCleaner), nil
		}, true, time.Now)
		p, err = durable.NewDurableProvider(cfg, cleaningView{})
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		if _, err = p.EnsureStorage("v1"); err != nil {
			t.Fatal(err)
		}
		if _, err = p.RecoverVolume(ctx, "v1"); err != nil {
			t.Fatal(err)
		}
		st, err := cat.Store(fixture.Ref)
		if err != nil {
			t.Fatal(err)
		}
		if err = fixture.Filer.CreateEntry(ctx, path.Join("/provider-test", fixture.Ref.Dir(), layout.PoolDir), &filerpb.Entry{Name: "0", IsDirectory: true}, false); err != nil {
			t.Fatal(err)
		}
		for i := uint64(0); i < 6; i++ {
			data := bytes.Repeat([]byte{byte(i + 1)}, 4096)
			n := layout.NameChunk(i, data)
			if err = layout.EnsureObject(ctx, st, n.Path(), data, "ended"); err != nil {
				t.Fatal(err)
			}
		}
		if !p.KickMaintenance("v1") {
			t.Fatal("kick refused")
		}
		time.Sleep(95 * time.Second)
		synctest.Wait()
		m := maintenanceJSON(t, p)
		if m["passesOk"] != float64(1) {
			t.Fatalf("real 90s sweep failed to complete: %v", m)
		}
		last := m["lastPass"].(map[string]any)
		if last["removedChunks"] != float64(6) || last["processed"] != float64(6) || last["error"] != "" {
			t.Fatalf("real sweep counts: %v", last)
		}
	})
}
