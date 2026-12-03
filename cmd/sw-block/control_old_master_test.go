package main

import (
	"bytes"
	"context"
	"testing"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
)

// Control: a v1.1.0 master's QueryWorkspace answer after a clean revoke+ACK.
// The ACK identity carries no server id (the old master never set it) and
// there is no current_holder. Same binding, lease and ACK epoch as a release.
func oldMasterReleased() *control.WorkspaceStatus {
	return &control.WorkspaceStatus{
		Lease:         &control.WorkspaceLeaseFact{ReplicaId: "r1", Epoch: 3, Revoking: true, ValidForNs: 0},
		RevocationAck: &control.WorkspaceRevocationAck{Identity: &control.WorkspaceIdentity{VolumeId: "v1", ReplicaId: "r1", Epoch: 3}, HeadGen: 9},
		Bindings:      []*control.WorkspaceBinding{{VolumeId: "v1", ServerId: "s1", DataAddr: "127.0.0.1:9201", CtrlAddr: "127.0.0.1:9202"}},
	}
}

func TestControl997OldMasterStopUsesLegacyWithoutRevoke(t *testing.T) {
	h := newFakeHost(t)
	env := h.env(t)
	old := releaseQuery
	releaseQuery = func(context.Context, string, string) (*control.WorkspaceStatus, error) {
		return oldMasterReleased(), nil
	}
	t.Cleanup(func() { releaseQuery = old })
	var out bytes.Buffer
	result := releaseLease(context.Background(), env, map[string]string{"SWB_MASTER_ADDR": "master", "SWB_VOLUME_ID": "v1", "SWB_REPLICA_ID": "r1", "SWB_SERVER_ID": "s1"}, true, &out)
	if !result.Legacy || result.Released || len(h.lease.revoked()) != 0 {
		t.Fatalf("old-master stop=%+v", result)
	}
	// A server-less old ACK still cannot assert the newer exact-identity fact.
	if r, _ := leaseVerdict(oldMasterReleased(), "v1", "r1", "s1", 3); r.Released {
		t.Fatal("weakened ACK identity check")
	}
}

func TestControl997OldMasterStartRefusesTheReleasedVolume(t *testing.T) {
	old := releaseQuery
	releaseQuery = func(context.Context, string, string) (*control.WorkspaceStatus, error) {
		return oldMasterReleased(), nil
	}
	t.Cleanup(func() { releaseQuery = old })
	var out, errs bytes.Buffer
	v := volumeSpec{VolumeID: "v1", ReplicaID: "r1", ServerID: "s1", Master: "127.0.0.1:1", DataAddr: "127.0.0.1:9201", CtrlAddr: "127.0.0.1:9202"}
	code := prepareVolumeStart(context.Background(), v, &out, &errs)
	t.Logf("start against an old master: code=%d %s", code, errs.String())
	if code != 0 {
		t.Errorf("volume start of a cleanly stopped volume refuses against a v1.1.0 master")
	}
}
