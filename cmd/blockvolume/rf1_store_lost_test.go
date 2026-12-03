//go:build subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// TestRF1HolderOnAWipedStateDirectoryRefusesStoreLost: the real RF1 path,
// composed on the production binaries with no state seeded.
//
//  1. blockmaster binds v1 to its one replica; the holder creates its store,
//     the master records it, and the holder serves.
//  2. Block A is written and flushed (acknowledged) and reads back.
//  3. The holder is killed, its state directory wiped, and it is restarted.
//  4. It exits 78 store_lost and writes nothing into its state directory: it
//     never comes up on a fresh empty store, which would read A as zeros.
//
// Every child is started by the harness, which kills and joins it on every
// exit path (a join that does not finish stops the test binary before the
// fixtures are removed).
func TestRF1HolderOnAWipedStateDirectoryRefusesStoreLost(t *testing.T) {
	bins := buildG54Binaries(t)
	h := &plannedHandoffHarness{dir: t.TempDir(), t: t}
	h.masterAddr = handoffAddress(t)
	data, ctrl, status, nvme := handoffAddress(t), handoffAddress(t), handoffAddress(t), handoffAddress(t)
	root := filepath.Join(h.dir, "vol-s1")
	spec := filepath.Join(h.dir, "cluster-spec.yaml")
	if err := os.WriteFile(spec, []byte("nodes:\n  - server_id: s1\n    data_addr: "+data+"\n    ctrl_addr: "+ctrl+
		"\nvolumes:\n  - id: v1\n    size_bytes: 268435456\n    replication_factor: 1\n    placements:\n      - server_id: s1\n        replica_id: r1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	master := h.start(t, "blockmaster", bins.master,
		"--authority-store", filepath.Join(h.dir, "master", "authority"), "--lifecycle-store", filepath.Join(h.dir, "master", "lifecycle"),
		"--cluster-spec", spec, "--expected-slots-per-volume", "1", "--lifecycle-product-loop-interval", "200ms", "--listen", h.masterAddr)
	master.waitLog(t, 30*time.Second, "blockmaster: lock acquired")
	lockDir := root + ".locks"
	if err := os.MkdirAll(lockDir, 0o700); err != nil {
		t.Fatal(err)
	}
	args := []string{"--volume-lock-dir-test-only", lockDir, "--master", h.masterAddr, "--server-id", "s1", "--volume-id", "v1",
		"--replica-id", "r1", "--data-addr", data, "--ctrl-addr", ctrl, "--status-addr", status,
		"--durable-root", root, "--durable-impl", "walstore", "--durable-blocks", "65536", "--durable-blocksize", "4096",
		"--heartbeat-interval", "200ms", "--t1-readiness", "--nvme-listen", nvme, "--nvme-subsysnqn", plannedHandoffNQN}
	first := h.start(t, "blockvolume-s1", bins.volume, args...)

	// 1-2. It serves (only once the master recorded its store) and A is
	// acknowledged.
	h.waitPrimaryAt(t, status, 1)
	acked := bytes.Repeat([]byte{0xa1}, 4096)
	c := dialNVMe(t, nvme, plannedHandoffNQN)
	c.write(t, 0, acked)
	c.flush(t) // the acknowledgement
	if got := c.read(t, 0, len(acked)); !bytes.Equal(got, acked) {
		t.Fatal("block A did not read back before the wipe")
	}
	c.close()

	// 3. Killed, wiped, restarted.
	first.kill(t)
	if err := os.RemoveAll(root); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	wiped := h.start(t, "blockvolume-s1-wiped", bins.volume, args...)

	// 4. It refuses and writes nothing.
	err := wiped.wait(60 * time.Second)
	var ee *exec.ExitError
	if !errors.As(err, &ee) || ee.ExitCode() != 78 || !wiped.has("store_lost") {
		t.Fatalf("the restart on a wiped state directory: %v, want exit 78 store_lost\n%s", err, wiped.tail(40))
	}
	if entries, err := os.ReadDir(root); err != nil || len(entries) != 0 {
		t.Fatalf("the refused holder wrote into its state directory: %v %v", entries, err)
	}
}
