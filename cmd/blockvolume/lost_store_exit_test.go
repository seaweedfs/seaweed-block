package main

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

// A holder told that its volume's creation ended with a recorded store
// (--expect-store-id) and finding no store in its state directory (wiped,
// or a fresh hostPath directory) exits 78 store_lost and writes nothing
// there: no store, no replica floor, so nothing is ever served.
func TestBlockvolumeWithoutItsRecordedStoreExitsStoreLostAndWritesNothing(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and runs the blockvolume binary")
	}
	dir := t.TempDir()
	bin := filepath.Join(dir, "blockvolume")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	if out, err := exec.Command("go", "build", "-o", bin, "github.com/seaweedfs/seaweed-block/cmd/blockvolume").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	root, locks := t.TempDir(), t.TempDir()
	cmd := exec.Command(bin, "--master", "127.0.0.1:1", "--server-id", "s1", "--volume-id", "v1", "--replica-id", "r1",
		"--data-addr", "127.0.0.1:0", "--ctrl-addr", "127.0.0.1:0", "--durable-root", root, "--durable-impl", "walstore",
		"--durable-blocks", "64", "--expect-store-id", "00112233445566778899aabbccddeeff", "--"+volumeLockDirTestOnlyFlag, locks)
	done := make(chan error, 1)
	var out []byte
	go func() {
		var err error
		out, err = cmd.CombinedOutput()
		done <- err
	}()
	select {
	case err := <-done:
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != exitWorkspaceSuperseded || !strings.Contains(string(out), "reason=store_lost") {
			t.Fatalf("exit %v, want 78 store_lost:\n%s", err, out)
		}
	case <-time.After(60 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatalf("the holder did not refuse within 60 s (it may be serving a fresh store):\n%s", out)
	}
	if entries, err := os.ReadDir(root); err != nil || len(entries) != 0 {
		t.Fatalf("the refused holder wrote into its state directory: %v %v", entries, err)
	}
}
