package chunkstore

import (
	"bytes"
	"context"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"path"
	"testing"
)

func TestCleaningReportsProcessedObjects(t *testing.T) {
	c, v, _, orphans := cleanFixture(t)
	seen := map[string]bool{}
	ctx := layout.WithMaintenanceProgress(context.Background(), func(id string) { seen[id] = true })
	if _, _, err := cleanVia(ctx, c, v, cleanHolder); err != nil {
		t.Fatal(err)
	}
	for _, n := range orphans {
		id := path.Join(c.base, v.Dir(), n.Path())
		if !seen[id] {
			t.Fatalf("completed orphan not reported: %s; got %v", id, seen)
		}
	}
	live := layout.NameChunk(1, bytes.Repeat([]byte{7}, 4096))
	if !seen[path.Join(c.base, v.Dir(), live.Path())] {
		t.Fatal("live object decision did not count as work")
	}
	if seen[path.Join(c.base, v.Dir(), layout.HeadName)] {
		t.Fatal("HEAD poll counted as processed object")
	}
}
