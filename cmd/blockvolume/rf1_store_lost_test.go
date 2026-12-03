//go:build subprocess

package main_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// The real RF1 path, composed on the real binaries with no state seeded: the
// master binds v1 to its one replica, the holder opens a fresh store and
// attests it through its heartbeat, and the master's own record then answers
// that the replica's store has ended creation. Killed and restarted on a
// wiped state directory, the holder exits 78 store_lost and writes nothing
// there; it never comes up on a fresh empty store.
func TestRF1HolderOnAWipedStateDirectoryRefusesStoreLost(t *testing.T) {
	if isWindows() {
		t.Skip("blockmaster's directory fsync does not run on Windows")
	}
	if testing.Short() {
		t.Skip("builds and runs the blockmaster and blockvolume binaries")
	}
	bins := buildG54Binaries(t)
	art := t.TempDir()
	topo := filepath.Join(art, "topology.yaml")
	if err := os.WriteFile(topo, []byte("volumes:\n  - volume_id: v1\n    slots:\n      - replica_id: r1\n        server_id: s1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	mcmd := exec.Command(bins.master, "--authority-store", filepath.Join(art, "master-store"), "--listen", "127.0.0.1:0",
		"--topology", topo, "--expected-slots-per-volume", "1", "--t0-print-ready")
	mout, err := mcmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	mlog, _ := os.Create(filepath.Join(art, "master.log"))
	mcmd.Stderr = mlog
	if err := mcmd.Start(); err != nil {
		t.Fatal(err)
	}
	mp := &proc{cmd: mcmd, logPath: filepath.Join(art, "master.log")}
	t.Cleanup(func() { mp.stop(t); mlog.Close() })
	buf := make([]byte, 512)
	n, _ := mout.Read(buf)
	go func() {
		b := make([]byte, 1024)
		for {
			if _, err := mout.Read(b); err != nil {
				return
			}
		}
	}()
	var ready struct{ Addr string }
	if err := json.Unmarshal(buf[:n], &ready); err != nil || ready.Addr == "" {
		t.Fatalf("master ready line %q: %v", buf[:n], err)
	}

	root := filepath.Join(art, "s1-root")
	opts := volOpts{masterAddr: ready.Addr, serverID: "s1", replicaID: "r1", dataAddr: pickAddr(t), ctrlAddr: pickAddr(t),
		statusAddr: pickAddr(t), durableRoot: root, logTag: "s1-first"}
	first := startG54Volume(t, bins, art, opts)

	conn, err := grpc.NewClient(ready.Addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	cli := control.NewLifecycleServiceClient(conn)
	var rec *control.GetReplicaStoreResponse
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		rec, err = cli.GetReplicaStore(ctx, &control.GetReplicaStoreRequest{ServerId: "s1", VolumeId: "v1", ReplicaId: "r1"})
		cancel()
		if err == nil && rec.GetCreationEnded() && len(rec.GetStoreId()) == 16 {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if err != nil || !rec.GetCreationEnded() || len(rec.GetStoreId()) != 16 {
		t.Fatalf("the RF1 holder's store never ended creation in the master's record: %+v %v", rec, err)
	}

	first.stop(t)
	if err := os.RemoveAll(root); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	opts.logTag = "s1-wiped"
	restarted := exec.Command(bins.volume, "--volume-lock-dir-test-only", root+".locks", "--master", ready.Addr, "--server-id", "s1",
		"--volume-id", "v1", "--replica-id", "r1", "--data-addr", opts.dataAddr, "--ctrl-addr", opts.ctrlAddr, "--status-addr", opts.statusAddr,
		"--durable-root", root, "--durable-impl", "walstore", "--durable-blocks", "256", "--durable-blocksize", "4096")
	stripSystemdForTestLockDir(restarted)
	var out strings.Builder
	restarted.Stdout, restarted.Stderr = &out, &out
	if err := restarted.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- restarted.Wait() }()
	select {
	case err := <-done:
		var ee *exec.ExitError
		if !errors.As(err, &ee) || ee.ExitCode() != 78 || !strings.Contains(out.String(), "store_lost") {
			t.Fatalf("the restart on a wiped state directory: %v, want exit 78 store_lost\n%s", err, out.String())
		}
	case <-time.After(60 * time.Second):
		_ = restarted.Process.Kill()
		select {
		case <-done:
		case <-time.After(30 * time.Second):
		}
		t.Fatalf("the restart on a wiped state directory kept running (a fresh empty store):\n%s", out.String())
	}
	if entries, err := os.ReadDir(root); err != nil || len(entries) != 0 {
		t.Fatalf("the refused holder wrote into its state directory: %v %v", entries, err)
	}
}
