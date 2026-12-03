package main

import (
	"context"
	"fmt"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"strings"
	"sync"
	"testing"
	"time"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
)

// The unit models the shipped FINAL-lease refusal: enabling it at the ACKed
// epoch exits 79. Only a clean move clearing that ACK lets the start serve.
func TestVolumeStopThenStartMovesBeforeEnablingTheUnit(t *testing.T) {
	h := newFakeHost(t)
	env := h.env(t)
	stubResolve(t, "00112233445566778899aabbccddeeff", nil)
	f := &fakeWorkspace{move: func(q *control.WorkspaceMove) (*control.WorkspaceGrant, error) {
		if q.GetKind() != "clean" || q.GetForce() || q.GetExpectedEpoch() != 3 || q.GetExpectedReplicaId() != "r3" || q.GetTargetServerId() != "s7" {
			t.Errorf("unexpected start move: %v", q)
		}
		g := cleanGrant(q)
		g.OldHost = "s7"
		h.lease.set(func(m *fakeLeaseMaster) { m.epoch, m.acked, m.revoking = g.GetNewEpoch(), false, false })
		return g, nil
	}}
	addr, _ := startFakeWorkspace(t, f)
	v := h.spec(true)
	v.Master = addr
	exited79 := false
	env.Systemctl = func(ctx context.Context, args ...string) (string, error) {
		if args[0] == "enable" {
			h.lease.mu.Lock()
			final := h.lease.acked
			h.lease.mu.Unlock()
			if final {
				exited79 = true
				return "workspace lease FINAL", fmt.Errorf("exit status 79")
			}
		}
		return h.systemctl(ctx, args...)
	}
	if code, _, errs := runStart(env, v, startOpts{Wait: time.Second}); code != 0 {
		t.Fatal(errs)
	}
	if code, out, errs := runStop(env, stopOpts{Volume: v.VolumeID, Timeout: time.Second}); code != 0 {
		t.Fatalf("stop=%d %s %s", code, out, errs)
	}
	if code, out, errs := runStart(env, v, startOpts{Wait: time.Second}); code != 0 || exited79 {
		t.Fatalf("restart=%d exited79=%v %s %s", code, exited79, out, errs)
	}
	if f.n("MoveWorkspace") != 1 {
		t.Fatalf("moves=%d, want one clean move", f.n("MoveWorkspace"))
	}
	h.lease.mu.Lock()
	epoch := h.lease.epoch
	h.lease.mu.Unlock()
	if epoch != 4 {
		t.Fatalf("epoch=%d, want 4", epoch)
	}
	if got := f.moves[0]; got.GetRequestId() == "" || !strings.Contains(got.GetRequestId(), v.VolumeID) || got.GetTargetDataAddr() != v.DataAddr || got.GetTargetCtrlAddr() != v.CtrlAddr {
		t.Fatalf("request identity/endpoints: %v", got)
	}
}

// The master issued the move but its answer was lost. The next query has
// no ACK: its stored move, not a new request id, recovers the same grant.
func TestVolumeStartLostMoveAnswerReplaysTheSameMove(t *testing.T) {
	h := newFakeHost(t)
	env := h.env(t)
	stubResolve(t, "00112233445566778899aabbccddeeff", nil)
	h.lease.set(func(m *fakeLeaseMaster) { m.acked, m.revoking = true, true })
	var mu sync.Mutex
	var saved *control.WorkspaceGrant
	f := &fakeWorkspace{move: func(q *control.WorkspaceMove) (*control.WorkspaceGrant, error) {
		mu.Lock()
		defer mu.Unlock()
		if saved != nil {
			if q.GetRequestId() != saved.GetRequestId() || q.GetExpectedEpoch() != 3 {
				t.Errorf("replay changed request: %v", q)
			}
			return saved, nil
		}
		saved = cleanGrant(q)
		saved.OldHost = "s7"
		h.lease.set(func(m *fakeLeaseMaster) { m.epoch, m.acked, m.revoking = 4, false, false })
		return nil, status.Error(codes.Unavailable, "lost issued answer")
	}}
	addr, _ := startFakeWorkspace(t, f)
	oldQuery := releaseQuery
	releaseQuery = func(ctx context.Context, master, volume string) (*control.WorkspaceStatus, error) {
		ws, err := oldQuery(ctx, master, volume)
		mu.Lock()
		defer mu.Unlock()
		if saved != nil {
			ws.Moves = []*control.WorkspaceGrant{saved}
		}
		return ws, err
	}
	t.Cleanup(func() { releaseQuery = oldQuery })
	v := h.spec(true)
	v.Master = addr
	if code, _, errs := runStart(env, v, startOpts{Wait: time.Second}); code != wsExitUnknown || h.called("enable") != 0 {
		t.Fatalf("lost answer start=%d enabled=%d %s", code, h.called("enable"), errs)
	}
	if code, out, errs := runStart(env, v, startOpts{Wait: time.Second}); code != 0 {
		t.Fatalf("rerun=%d %s %s", code, out, errs)
	}
	if f.n("MoveWorkspace") != 2 || len(f.moves) != 2 || f.moves[0].GetRequestId() != f.moves[1].GetRequestId() {
		t.Fatalf("lost answer was not replayed: %v", f.moves)
	}
	h.lease.mu.Lock()
	epoch := h.lease.epoch
	h.lease.mu.Unlock()
	if epoch != 4 {
		t.Fatalf("rerun minted epoch %d, want 4", epoch)
	}
}

func TestVolumeStartRevokedWithoutReleaseRefusesBeforeTheUnit(t *testing.T) {
	for _, valid := range []int64{int64(time.Second), 0} {
		t.Run(fmt.Sprintf("valid-%d", valid), func(t *testing.T) {
			h := newFakeHost(t)
			env := h.env(t)
			stubResolve(t, "00112233445566778899aabbccddeeff", nil)
			h.lease.set(func(m *fakeLeaseMaster) { m.revoking, m.acked, m.validNs = true, false, valid })
			enables := 0
			env.Systemctl = func(ctx context.Context, args ...string) (string, error) {
				if args[0] == "enable" {
					enables++
					return "revoked", fmt.Errorf("exit status 79")
				}
				return h.systemctl(ctx, args...)
			}
			v := h.spec(true)
			code, _, errs := runStart(env, v, startOpts{Wait: time.Second})
			want := "sw-block ops workspace force-move --master 10.0.0.1:9180 --volume vol-a --target-host s7 --target-data 10.0.0.7:9201 --target-ctrl 10.0.0.7:9202 --request-id volume-start-force:vol-a@3 --confirm-forced vol-a@3"
			if code != 2 || enables != 0 || !strings.Contains(errs, "volume_start_revoked_without_release") || !strings.Contains(errs, want) || !strings.Contains(errs, "may lose writes after the last published HEAD") {
				t.Fatalf("start=%d enables=%d %s", code, enables, errs)
			}
		})
	}
}
