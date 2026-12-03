package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/wsclient"
)

// A recorded release is final at its old epoch. Only the existing clean
// move path can issue a new epoch; start never renews the released epoch.
func prepareVolumeStart(ctx context.Context, v volumeSpec, stdout, stderr io.Writer) int {
	setup, cancel := context.WithTimeout(ctx, volumeReleaseSetup)
	defer cancel()
	ws, err := releaseQuery(setup, v.Master, v.VolumeID)
	if err != nil {
		fmt.Fprintf(stderr, "sw-block volume start: volume_start_lease_unknown: %v; the unit was not started\n", err)
		return 1
	}
	released, _ := leaseVerdict(ws, v.VolumeID, v.ReplicaID, v.ServerID, 0)
	epoch := ws.GetLease().GetEpoch()
	owner := startLineOwner(ws, v)
	if owner != "" && owner != v.ServerID {
		fmt.Fprintf(stderr, "sw-block volume start: volume_start_served_elsewhere: served by %s; the unit was not started\n", owner)
		return wsExitRefusedLocally
	}
	if !released.Released {
		if ws.GetLease().GetRevoking() {
			if owner == "" {
				fmt.Fprintln(stderr, "sw-block volume start: volume_start_owner_unknown: cannot prove this host owns the revoked line; the unit was not started")
				return wsExitRefusedLocally
			}
			fmt.Fprintf(stderr, "sw-block volume start: volume_start_revoked_without_release: %s@%d has no recorded clean release for %s; the unit was not started\n", v.ReplicaID, epoch, v.ServerID)
			fmt.Fprintln(stderr, "An explicit forced move may lose writes after the last published HEAD. It moves authority only; then rerun volume start:")
			fmt.Fprintln(stderr, shellCommand("sw-block", "ops", "workspace", "force-move", "--master", v.Master, "--volume", v.VolumeID,
				"--target-host", v.ServerID, "--target-data", v.DataAddr, "--target-ctrl", v.CtrlAddr,
				"--request-id", fmt.Sprintf("volume-start-force:%s@%d", v.VolumeID, epoch), "--confirm-forced", fmt.Sprintf("%s@%d", v.VolumeID, epoch)))
			return wsExitRefusedLocally
		}
		// QueryWorkspace already proves the current issued move. Starting does
		// not resend it (which would read HEAD again) or mint another epoch.
		return 0
	}
	prepared := false
	for _, b := range ws.GetBindings() {
		if b.GetVolumeId() == v.VolumeID && b.GetServerId() == v.ServerID && !b.GetRetired() && b.GetDataAddr() == v.DataAddr && b.GetCtrlAddr() == v.CtrlAddr {
			prepared = true
			break
		}
	}
	if !prepared {
		payload, _ := json.Marshal(map[string]string{"volume_id": v.VolumeID, "server_id": v.ServerID, "data_addr": v.DataAddr, "ctrl_addr": v.CtrlAddr})
		fmt.Fprintln(stderr, "sw-block volume start: volume_start_binding_requires_admin: matching live binding is not prepared; the unit was not started. An administrator must run from the source checkout with admin TLS credentials, then start again:")
		fmt.Fprintln(stderr, `grpcurl -cacert "$SW_BLOCK_TLS_CA" -cert "$SW_BLOCK_TLS_CERT" -key "$SW_BLOCK_TLS_KEY" -import-path core/rpc/proto -proto workspace.proto `+shellCommand("-d", string(payload), v.Master, "seaweedfs.block.control.WorkspaceService/RegisterWorkspaceBinding"))
		return wsExitRefusedLocally
	}
	q := &control.WorkspaceMove{RequestId: volumeStartMoveID(v.VolumeID, epoch),
		VolumeId: v.VolumeID, ExpectedReplicaId: v.ReplicaID, ExpectedEpoch: epoch,
		TargetReplicaId: v.ReplicaID, TargetServerId: v.ServerID, TargetDataAddr: v.DataAddr, TargetCtrlAddr: v.CtrlAddr, Kind: "clean"}
	fmt.Fprintf(stdout, "+ clean same-host move %s/%s@%d (request %s)\n", v.ServerID, v.ReplicaID, epoch, q.RequestId)
	client, err := workspaceDial(v.Master)
	if err != nil {
		fmt.Fprintf(stderr, "sw-block volume start: volume_start_move_not_sent: %v\n", err)
		return 1
	}
	defer client.Close()
	grant, err := client.CleanMove(setup, q)
	if err != nil {
		fmt.Fprintf(stderr, "sw-block volume start: volume_start_move: %v; rerun the same volume start (request %s)\n", err, q.RequestId)
		return workspaceExit(wsclient.OutcomeOf(err))
	}
	if grant.GetNewEpoch() != epoch+1 || grant.GetOldHost() != v.ServerID {
		fmt.Fprintln(stderr, "sw-block volume start: volume_start_move_outcome_unknown: grant is not epoch+1; the unit was not started")
		return wsExitUnknown
	}
	fmt.Fprintf(stdout, "clean move granted: %s/%s@%d; start the unit\n", v.ServerID, v.ReplicaID, grant.GetNewEpoch())
	return 0
}

func volumeStartMoveID(volume string, epoch uint64) string {
	return fmt.Sprintf("volume-start:%s@%d", volume, epoch)
}

// Issued moves identify the current line owner even when a v1 move keeps
// the replica id. With no move for this epoch, a unique registered binding
// identifies the host; ambiguous membership never authorizes force advice.
func startLineOwner(ws *control.WorkspaceStatus, v volumeSpec) string {
	for _, g := range ws.GetMoves() {
		if g.GetIssued() && g.GetVolumeId() == v.VolumeID && g.GetNewEpoch() == ws.GetLease().GetEpoch() && g.GetNewReplicaId() == ws.GetLease().GetReplicaId() {
			return g.GetNewHost()
		}
	}
	owner := ""
	for _, b := range ws.GetBindings() {
		if b.GetVolumeId() != v.VolumeID || b.GetServerId() == "" {
			continue
		}
		if owner != "" && owner != b.GetServerId() {
			return ""
		}
		owner = b.GetServerId()
	}
	return owner
}
