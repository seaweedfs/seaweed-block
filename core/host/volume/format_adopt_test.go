package volume

import (
	"context"
	"testing"
	"time"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc"
)

// A holder attached at level 0 adopts the finalized level at its next lease
// renewal, with no restart: the renewal answer carries the cluster's level,
// and the host's level (the one /status FormatLevel and its snapshot and cut
// writes use) rises to it. A later answer at a lower level (an older master)
// never lowers it, and a level this binary does not read is never adopted.
// (Before, the level came only with an assignment fact, which a finalize does
// not send: the holder stayed at 0 until a restart.)
func TestARunningHolderAdoptsTheFinalizedLevelAtItsNextRenewal(t *testing.T) {
	h, _, _ := newStubbedHost(t, "vol1", "rB", &orderingRecorder{})
	view := &AdapterProjectionView{probe: h} // /status reads the level through this bridge
	h.applyFact(selfFact(2))                 // attached while the cluster is at level 0
	if got := view.formatLevel(); got != 0 {
		t.Fatalf("at attach: format level %d, want 0", got)
	}
	masterLevel := uint32(0)
	renew := func(_ context.Context, id *control.WorkspaceIdentity, _ ...grpc.CallOption) (*control.WorkspaceLeaseFact, error) {
		return &control.WorkspaceLeaseFact{VolumeId: id.VolumeId, ReplicaId: id.ReplicaId, Epoch: id.Epoch, ValidForNs: int64(20 * time.Second), FormatLevel: masterLevel}, nil
	}
	g, err := NewWorkspaceLeaseGuard(workspaceTestView{}, funcLeaseClient(renew), &control.WorkspaceIdentity{VolumeId: "v", ReplicaId: "r", Epoch: 1}, func(context.Context) (uint64, error) { return 7, nil }, nil)
	if err != nil {
		t.Fatal(err)
	}
	g.adoptLevel = h.adoptFormatLevel // as the workspace runtime wires it
	refresh := func(step string) {
		t.Helper()
		if err := g.Refresh(context.Background()); err != nil {
			t.Fatalf("%s: renewal: %v", step, err)
		}
	}
	refresh("before the finalize")
	if got := view.formatLevel(); got != 0 {
		t.Fatalf("a renewal at level 0: format level %d, want 0", got)
	}
	masterLevel = 1 // sw-block cluster finalize-format
	refresh("after the finalize")
	if got := view.formatLevel(); got != 1 || h.FormatLevel() != 1 {
		t.Fatalf("the first renewal after the finalize: format level %d (host %d), want 1 with no restart", got, h.FormatLevel())
	}
	masterLevel = 0 // an answer without the level (an older master)
	refresh("an answer at level 0")
	if got := h.FormatLevel(); got != 1 {
		t.Fatalf("a renewal answering level 0 lowered the adopted level to %d", got)
	}
	masterLevel = ReadsFormatLevel + 1 // a level this binary does not read
	refresh("an answer above this binary's level")
	if got := h.FormatLevel(); got != 1 {
		t.Fatalf("adopted level %d, which this binary does not read", got)
	}
}
