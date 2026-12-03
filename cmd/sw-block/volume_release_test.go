package main

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
)

// fakeLeaseMaster is the master's lease record for vol-a (replica r3 of
// server s7 at epoch 3) and a holder behind it. ack: "renewal" records the
// holder's clean release when the revoke lands (its next renewal); "never"
// leaves the revocation unanswered.
type fakeLeaseMaster struct {
	mu        sync.Mutex
	epoch     uint64
	replica   string
	revoking  bool
	acked     bool
	validNs   int64
	ack       string
	revokeErr error
	queryErr  error
	revokes   []string
	noLease   bool
}

func newFakeLeaseMaster(t *testing.T) *fakeLeaseMaster {
	m := &fakeLeaseMaster{epoch: 3, replica: "r3", validNs: int64(time.Second), ack: "renewal"}
	oldQ, oldR, oldS := releaseQuery, workspaceRevoke, volumeReleaseSlack
	releaseQuery = func(_ context.Context, _ string, volume string) (*control.WorkspaceStatus, error) {
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.queryErr != nil {
			return nil, m.queryErr
		}
		if m.noLease {
			return &control.WorkspaceStatus{}, nil
		}
		ws := &control.WorkspaceStatus{Lease: &control.WorkspaceLeaseFact{VolumeId: volume, ReplicaId: m.replica, Epoch: m.epoch, ValidForNs: m.validNs, Revoking: m.revoking}}
		if m.acked {
			ws.RevocationAck = &control.WorkspaceRevocationAck{Identity: &control.WorkspaceIdentity{VolumeId: volume, ReplicaId: m.replica, Epoch: m.epoch, ServerId: "s7"}}
		}
		return ws, nil
	}
	workspaceRevoke = func(_ context.Context, _ string, id *control.WorkspaceIdentity) (*control.WorkspaceLeaseFact, error) {
		m.mu.Lock()
		defer m.mu.Unlock()
		m.revokes = append(m.revokes, id.GetServerId()+"/"+id.GetReplicaId()+"@"+itoa(id.GetEpoch()))
		if m.revokeErr != nil {
			return nil, m.revokeErr
		}
		m.revoking = true
		if m.ack == "renewal" {
			m.acked = true
		}
		return &control.WorkspaceLeaseFact{VolumeId: id.GetVolumeId(), ReplicaId: m.replica, Epoch: m.epoch, ValidForNs: m.validNs, Revoking: true}, nil
	}
	volumeReleaseSlack = 50 * time.Millisecond
	t.Cleanup(func() { releaseQuery, workspaceRevoke, volumeReleaseSlack = oldQ, oldR, oldS })
	return m
}

func itoa(n uint64) string { return strconv.FormatUint(n, 10) }

// saysReleased reports whether the stop printed the released line.
func saysReleased(out string) bool {
	for _, l := range strings.Split(out, "\n") {
		if strings.HasPrefix(l, "released:") {
			return true
		}
	}
	return false
}

func (m *fakeLeaseMaster) set(f func(m *fakeLeaseMaster)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	f(m)
}

func (m *fakeLeaseMaster) revoked() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.revokes...)
}

// A stop of a walstore-chunk volume revokes the running holder's own epoch
// after its cut and waits for the master's recorded release before the
// unit stops; only then it says released (what cluster status reads as
// stopped). A rerun reads the record and answers released again.
func TestVolumeStopReleasesTheLeaseBeforeTheUnitStops(t *testing.T) {
	h, env := startedHost(t, true)
	code, out, errs := runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second})
	if code != 0 {
		t.Fatalf("stop: %d %s %s", code, out, errs)
	}
	if got := h.lease.revoked(); len(got) != 1 || got[0] != "s7/r3@3" {
		t.Fatalf("revokes %v, want the holder's own s7/r3@3", got)
	}
	for _, want := range []string{"+ cut", "+ release s7/r3@3", "released: the master recorded s7/r3@3's clean release", "+ systemctl stop"} {
		if !strings.Contains(out, want) {
			t.Fatalf("stop output lacks %q:\n%s", want, out)
		}
	}
	if !(strings.Index(out, "+ cut") < strings.Index(out, "+ release") && strings.Index(out, "released:") < strings.Index(out, "+ systemctl stop")) {
		t.Fatalf("not cut, release, then unit stop:\n%s", out)
	}
	code, out, _ = runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second})
	if code != 0 || !strings.Contains(out, "not running") || !saysReleased(out) || len(h.lease.revoked()) != 1 {
		t.Fatalf("rerun after the release: %d %s (revokes %v)", code, out, h.lease.revoked())
	}
}

// Released is only the master's recorded ACK. A revocation the holder never
// acknowledges (whatever the unit's exit status: 0, or 75 then 79 at its
// restart) is "not released", the unit still stops, and the exit is not 0.
// A rerun with the holder gone reads the record and gives a final answer,
// never "run again".
func TestVolumeStopNeverSaysReleasedWithoutTheRecordedAck(t *testing.T) {
	h, env := startedHost(t, true)
	h.lease.set(func(m *fakeLeaseMaster) { m.ack, m.validNs = "never", int64(50*time.Millisecond) })
	code, out, _ := runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second})
	if code == 0 || saysReleased(out) || !strings.Contains(out, "not released: the master recorded no release of r3@3 within one lease") {
		t.Fatalf("an unacknowledged revocation: %d\n%s", code, out)
	}
	if h.called("stop sw-blockvolume@vol-a.service") != 1 {
		t.Fatalf("the unit was not stopped: %v", h.calls)
	}
	// The holder is gone; the lease is still valid: it ends at its barrier.
	code, out, _ = runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second})
	if code == 0 || !strings.Contains(out, "the holder is not running and did not release vol-a's lease") || strings.Contains(out, "run again") {
		t.Fatalf("rerun, lease valid: %d\n%s", code, out)
	}
	// The lease ran out while revoking: no release can be recorded at this epoch.
	h.lease.set(func(m *fakeLeaseMaster) { m.validNs = 0 })
	code, out, _ = runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second})
	if code == 0 || !strings.Contains(out, "lease ended without a clean release; volume start takes over after the lease barrier") || strings.Contains(out, "run again") {
		t.Fatalf("rerun, lease ended: %d\n%s", code, out)
	}
	if got := h.lease.revoked(); len(got) != 1 {
		t.Fatalf("a rerun with the holder gone revoked again: %v", got)
	}
}

// A volume whose line moved (another epoch than the running holder's) is
// not revoked; a refused revoke or an unreadable record is "not released";
// a walstore volume (no lease) is stopped as before, without the master.
func TestVolumeStopReleaseRefusalsAndWalstore(t *testing.T) {
	t.Run("moved", func(t *testing.T) {
		h, env := startedHost(t, true)
		h.lease.set(func(m *fakeLeaseMaster) { m.epoch = 4 })
		code, out, _ := runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second})
		if code == 0 || !strings.Contains(out, "not released: vol-a moved (the master's line is r3@4)") || len(h.lease.revoked()) != 0 {
			t.Fatalf("moved: %d %s (revokes %v)", code, out, h.lease.revoked())
		}
	})
	t.Run("revoke refused", func(t *testing.T) {
		h, env := startedHost(t, true)
		h.lease.set(func(m *fakeLeaseMaster) { m.revokeErr = errors.New("workspace revoke: no matching lease") })
		code, out, _ := runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second})
		if code == 0 || !strings.Contains(out, "not released: the master refused or did not answer the revoke") || saysReleased(out) {
			t.Fatalf("refused: %d %s", code, out)
		}
	})
	t.Run("record unreadable", func(t *testing.T) {
		h, env := startedHost(t, true)
		h.lease.set(func(m *fakeLeaseMaster) { m.queryErr = errors.New("connection refused") })
		code, out, _ := runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second})
		if code == 0 || !strings.Contains(out, "not released: the master's lease record cannot be read") || len(h.lease.revoked()) != 0 {
			t.Fatalf("unreadable: %d %s", code, out)
		}
	})
	t.Run("walstore", func(t *testing.T) {
		h, env := startedHost(t, false)
		h.lease.set(func(m *fakeLeaseMaster) { m.queryErr = errors.New("must not be asked") })
		code, out, _ := runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second})
		if code != 0 || strings.Contains(out, "release") || len(h.lease.revoked()) != 0 {
			t.Fatalf("walstore: %d %s", code, out)
		}
	})
}
