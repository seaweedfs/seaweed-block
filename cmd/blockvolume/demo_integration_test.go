//go:build subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// sw-block demo, with the real binaries and SeaweedFS, as a user runs it:
// six OK lines and exit 0. The red: a demofault build of sw-block (never
// released) overwrites one block of v2 before the check, and the demo must
// print FAIL for the check and exit 1.
func TestSwBlockDemoRestoresTheCheckpointByteForByte(t *testing.T) {
	weed := os.Getenv("CHUNKSTORE_WEED")
	if weed == "" {
		t.Fatal("CHUNKSTORE_WEED must name the pinned real SeaweedFS binary")
	}
	bins := os.Getenv("SWBLOCK_TEST_BINS")
	if bins == "" {
		bins = t.TempDir()
		for _, b := range []string{"blockmaster", "blockvolume", "sw-block"} {
			demoGoBuild(t, filepath.Join(bins, b), "github.com/seaweedfs/seaweed-block/cmd/"+b)
		}
	}
	// The red's sw-block: prebuilt beside the others, else built here.
	faulty := filepath.Join(bins, "sw-block-demofault")
	if _, err := os.Stat(faulty); err != nil {
		faulty = filepath.Join(t.TempDir(), "sw-block-demofault")
		demoGoBuild(t, faulty, "github.com/seaweedfs/seaweed-block/cmd/sw-block", "-tags", "demofault")
	}

	out, code := runSwBlockDemo(t, filepath.Join(bins, "sw-block"), bins, weed)
	t.Logf("sw-block demo: exit %d%s%s", code, string(rune(10)), out)
	if code != 0 {
		t.Fatalf("sw-block demo: exit %d\n%s", code, out)
	}
	var oks []string
	for _, l := range strings.Split(out, "\n") {
		if strings.HasPrefix(l, "OK ") {
			oks = append(oks, l)
		}
	}
	for i, want := range []string{"OK services:", "OK disk: v1", "OK write: wrote 4 sample regions", "OK checkpoint: snapshot demo-checkpoint of v1 is confirmed",
		"OK restore: snapshot demo-checkpoint restored into the new volume v2", "OK verify: restored data matches the snapshot byte for byte"} {
		if i >= len(oks) || !strings.HasPrefix(oks[i], want) {
			t.Fatalf("OK line %d: want %q\n%s", i+1, want, out)
		}
	}
	if len(oks) != 6 || strings.Contains(out, "FAIL") {
		t.Fatalf("want exactly six OK lines and no FAIL:\n%s", out)
	}

	out, code = runSwBlockDemo(t, faulty, bins, weed)
	t.Logf("demofault sw-block demo: exit %d%s%s", code, string(rune(10)), out)
	if code != 1 || !strings.Contains(out, "FAIL verify: restored data differs from the snapshot: region-b differs at block 3") || strings.Contains(out, "OK verify") {
		t.Fatalf("a restore that differs: exit %d\n%s", code, out)
	}
}

func demoGoBuild(t *testing.T, out, pkg string, extra ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", append(append([]string{"build"}, extra...), "-o", out, pkg)...)
	cmd.WaitDelay = 5 * time.Second
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build %s: %v\n%s", pkg, err, b)
	}
}

// runSwBlockDemo runs the demo on a new dir; a port taken on this host moves
// every port (--port-shift) and runs again, at most five times.
func runSwBlockDemo(t *testing.T, cli, bins, weed string) (string, int) {
	t.Helper()
	for try := 0; try < 5; try++ {
		shift := 3000 + (os.Getpid()*7+try*911)%6000
		dir := filepath.Join(t.TempDir(), "run")
		ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
		cmd := exec.CommandContext(ctx, cli, "demo", "--dir", dir, "--bin", bins, "--weed", weed, "--port-shift", fmt.Sprint(shift))
		cmd.WaitDelay = 10 * time.Second
		var buf bytes.Buffer
		cmd.Stdout, cmd.Stderr = &buf, &buf
		err := cmd.Run()
		cancel()
		code := 0
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			code = ee.ExitCode()
		} else if err != nil {
			t.Fatalf("run %s demo: %v\n%s", cli, err, buf.String())
		}
		if code != 0 && strings.Contains(buf.String(), "is in use") {
			continue
		}
		return buf.String(), code
	}
	t.Fatal("no free port set for the demo after five shifts")
	return "", 0
}
