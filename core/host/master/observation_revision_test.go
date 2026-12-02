package master

import (
	"context"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/internal/buildinfo"
	"strings"
	"testing"
)

// The existing --version contract supplies the process's build revision.
// It must be present even before any lifecycle volume has been registered.
func TestGetClusterStatusReportsBuildRevision(t *testing.T) {
	resp, err := newServices(&Host{}).GetClusterStatus(context.Background(), &control.GetClusterStatusRequest{})
	if err != nil {
		t.Fatal(err)
	}
	want := strings.TrimPrefix(buildinfo.Version("blockmaster"), "blockmaster revision=")
	if resp.GetProductRevision() == "" || resp.GetProductRevision() != want {
		t.Fatalf("master product_revision=%q; --version revision=%q", resp.GetProductRevision(), want)
	}
}

func TestGetClusterStatusReportsFinalizedFormatLevel(t *testing.T) {
	h := &Host{}
	for _, level := range []uint32{0, 1} {
		h.format.v.Store(level)
		resp, err := newServices(h).GetClusterStatus(context.Background(), &control.GetClusterStatusRequest{})
		if err != nil || resp.GetFormatLevel() != level {
			t.Fatalf("level=%d response=%v err=%v", level, resp, err)
		}
	}
}
