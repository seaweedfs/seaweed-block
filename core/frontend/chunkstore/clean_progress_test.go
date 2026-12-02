package chunkstore

import (
	"bytes"
	"context"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"sync"
	"testing"
)

func TestCleaningReportsProcessedObjects(t *testing.T) {
	c, v, st, orphans := cleanFixture(t)
	seen := map[string]int{}
	var mu sync.Mutex
	ctx := layout.WithMaintenanceProgress(context.Background(), func(id string) { mu.Lock(); defer mu.Unlock(); seen[id]++ })
	if _, _, err := cleanVia(ctx, c, v, cleanHolder); err != nil {
		t.Fatal(err)
	}
	for _, n := range orphans {
		id := v.ID.String() + "/" + n.Path()
		if seen[id] < 2 {
			t.Fatalf("completed orphan not reported: %s; got %v", id, seen)
		}
	}
	h, _, err := st.ReadHead(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	r, err := layout.NewReader(c.base, v.Dir(), st.Fetch)
	if err != nil {
		t.Fatal(err)
	}
	img, err := r.Open(ctx, *h.Current)
	if err != nil {
		t.Fatal(err)
	}
	if seen[v.ID.String()+"/"+h.Current.Path()] == 0 {
		t.Fatal("root preparation not reported")
	}
	for sh, n := range img.Root().Segments {
		if _, _, err := img.Segment(ctx, sh); err != nil {
			t.Fatal(err)
		}
		if seen[v.ID.String()+"/"+n.Path()] == 0 {
			t.Fatal("segment preparation not reported")
		}
	}
	live := layout.NameChunk(1, bytes.Repeat([]byte{7}, 4096))
	if seen[v.ID.String()+"/"+live.Path()] < 2 {
		t.Fatal("live object decision did not count as work")
	}
	if seen[v.ID.String()+"/"+layout.HeadName] != 0 {
		t.Fatal("HEAD poll counted as processed object")
	}
}
