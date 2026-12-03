package main

import (
	"context"
	"fmt"
	"io"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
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
	if !released.Released {
		if ws.GetLease().GetRevoking() {
			fmt.Fprintf(stderr, "sw-block volume start: volume_start_revoked_without_release: %s@%d has no recorded clean release for %s; the unit was not started\n", v.ReplicaID, epoch, v.ServerID)
			fmt.Fprintln(stderr, "An explicit forced move may lose writes after the last published HEAD. It moves authority only; then rerun volume start:")
			fmt.Fprintln(stderr, shellCommand("sw-block", "ops", "workspace", "force-move", "--master", v.Master, "--volume", v.VolumeID,
				"--target-host", v.ServerID, "--target-data", v.DataAddr, "--target-ctrl", v.CtrlAddr,
				"--request-id", fmt.Sprintf("volume-start-force:%s@%d", v.VolumeID, epoch), "--confirm-forced", fmt.Sprintf("%s@%d", v.VolumeID, epoch)))
			return wsExitRefusedLocally
		}
		epoch = 0
		for _, g := range ws.GetMoves() {
			if g.GetIssued() && g.GetKind() == "clean" && g.GetVolumeId() == v.VolumeID &&
				g.GetOldHost() == v.ServerID && g.GetNewHost() == v.ServerID &&
				g.GetOldReplicaId() == v.ReplicaID && g.GetNewReplicaId() == v.ReplicaID &&
				g.GetNewEpoch() == ws.GetLease().GetEpoch() && g.GetNewEpoch() == g.GetOldEpoch()+1 &&
				g.GetRequestId() == volumeStartMoveID(v.VolumeID, g.GetOldEpoch()) {
				epoch = g.GetOldEpoch()
				break
			}
		}
		if epoch == 0 {
			return 0
		}
	}
	if released.Released {
		if err := reprepareStartBinding(setup, v); err != nil {
			fmt.Fprintf(stderr, "sw-block volume start: volume_start_binding_not_confirmed: %v; the unit was not started; rerun the same volume start\n", err)
			return 1
		}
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

// ACK retirement is per epoch. Re-prepare the same host's endpoints before
// its clean move; a replay of an already-issued move does not re-prepare.
func reprepareStartBinding(ctx context.Context, v volumeSpec) error {
	conn, err := link.DialMasterFromEnv(v.Master)
	if err != nil {
		return err
	}
	defer conn.Close()
	b, err := control.NewWorkspaceServiceClient(conn).RegisterWorkspaceBinding(ctx, &control.WorkspaceBinding{
		VolumeId: v.VolumeID, ServerId: v.ServerID, DataAddr: v.DataAddr, CtrlAddr: v.CtrlAddr})
	if err != nil {
		return err
	}
	if b.GetVolumeId() != v.VolumeID || b.GetServerId() != v.ServerID || b.GetDataAddr() != v.DataAddr || b.GetCtrlAddr() != v.CtrlAddr || b.GetRetired() {
		return fmt.Errorf("binding answer does not match the requested live target")
	}
	return nil
}
