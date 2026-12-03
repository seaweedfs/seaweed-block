package master

import (
	"bytes"
	"testing"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
)

// GetReplicaStore answers a holder from the master's own records: an unknown
// volume is not listed; a listed volume whose creation has not ended is
// creating (no store); once its creation ended, the replica's recorded store.
func TestGetReplicaStoreAnswersFromTheMastersRecords(t *testing.T) {
	h, c, ctx := reviewBindingHost(t)
	reviewLegacyBind(t, h, c, ctx, "vol")
	cli := control.NewLifecycleServiceClient(c)
	ask := func(volume string) *control.GetReplicaStoreResponse {
		t.Helper()
		r, err := cli.GetReplicaStore(ctx, &control.GetReplicaStoreRequest{ServerId: "node-a", VolumeId: volume, ReplicaId: "r1"})
		if err != nil {
			t.Fatalf("GetReplicaStore %s: %v", volume, err)
		}
		return r
	}
	if r := ask("nope"); r.GetListed() || r.GetCreationEnded() {
		t.Fatalf("an unknown volume: %+v", r)
	}
	h.attest.mu.Lock()
	h.attest.vols["vol"] = attestedStores{Stores: map[string]string{"r1": "00112233445566778899aabbccddeeff"}, AwaitingFirstReady: true}
	h.attest.mu.Unlock()
	if r := ask("vol"); !r.GetListed() || r.GetCreationEnded() || len(r.GetStoreId()) != 0 {
		t.Fatalf("a creating volume: %+v", r)
	}
	h.attest.mu.Lock()
	h.attest.vols["vol"] = attestedStores{Stores: map[string]string{"r1": "00112233445566778899aabbccddeeff"}}
	h.attest.mu.Unlock()
	r := ask("vol")
	want := []byte{0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff}
	if !r.GetListed() || !r.GetCreationEnded() || !bytes.Equal(r.GetStoreId(), want) {
		t.Fatalf("an ended volume: %+v", r)
	}
	if _, err := cli.GetReplicaStore(ctx, &control.GetReplicaStoreRequest{ServerId: "node-a", VolumeId: "vol"}); err == nil {
		t.Fatal("a request without a replica id was answered")
	}
}
