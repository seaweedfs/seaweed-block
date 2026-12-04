package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/seaweedfs/seaweed-block/core/ops"
	"github.com/seaweedfs/seaweed-block/internal/nvmeclient"
)

// sw-block demo runs the Quick Start's main path once, on one disposable
// host, with no root: it starts weed mini, blockmaster and a holder for v1
// (sw-block mini's setup), writes sample regions to v1 over NVMe/TCP from
// this process, takes a snapshot (an incremental checkpoint confirmed in
// SeaweedFS), overwrites v1, restores the snapshot into a new volume v2,
// starts v2's holder and checks v2 byte for byte against what the snapshot
// holds. It prints one OK line per step and exits 1 at the first step that
// fails. Every path, the volume locks included, is under its own directory.

const demoUsage = `usage: sw-block demo [--dir DIR] [--weed PATH] [--bin DIR] [--port-shift N] [--keep]

Runs the Quick Start's main path once on this host, as a trial: starts weed
mini, blockmaster and volume v1 on loopback, writes 4 sample regions to v1,
takes a snapshot, overwrites v1, restores the snapshot into a new volume v2
and checks that v2 holds exactly the snapshot's data. It prints one OK line
per step and exits 1 if a step fails or the restored data differs. It needs
a SeaweedFS weed binary (--weed, else PATH) and no root: every file, the
volume locks included, is under --dir (default: a new temporary directory,
removed after a successful run unless --keep).`

const (
	demoSnapshot  = "demo-checkpoint"
	demoTarget    = "v2"
	demoServer2   = "s2"
	demoSizeBytes = 64 << 20
	demoHostNQN   = "nqn.2026-12.io.seaweedfs:sw-block-demo"
	demoNQNPrefix = "nqn.2026-05.io.seaweedfs:"
)

// demoRegion is one named sample region of the volume, in 4 KiB blocks.
// region-c crosses a 4 MiB chunk boundary (block 2048).
type demoRegion struct {
	Name   string
	LBA    uint64
	Blocks int
}

var demoRegions = []demoRegion{
	{"region-a", 0, 256},
	{"region-b", 1000, 256},
	{"region-c", 1920, 256},
	{"region-d", demoSizeBytes/nvmeclient.BlockSize - 256, 256},
}

// demoV2Ports are v2's holder ports: v1's, moved by 10 (NVMe by 1).
func demoV2Ports(p miniPorts) miniPorts {
	return miniPorts{Data: p.Data + 10, Ctrl: p.Ctrl + 10, Status: p.Status + 10, NVMe: p.NVMe + 1}
}

// demoBeforeVerify runs on v2 before the check; nil in every release build.
// A test build (demofault) sets it to make v2 differ, so the check must fail.
var demoBeforeVerify func(c *nvmeclient.Client) error

// demoData is the deterministic content of a region in one pass: a sha256
// counter stream of the pass and the region's name.
func demoData(pass string, r demoRegion) []byte {
	out := make([]byte, 0, r.Blocks*nvmeclient.BlockSize)
	var ctr [8]byte
	for i := uint64(0); len(out) < cap(out); i++ {
		binary.BigEndian.PutUint64(ctr[:], i)
		h := sha256.New()
		h.Write([]byte(pass))
		h.Write([]byte{0})
		h.Write([]byte(r.Name))
		h.Write(ctr[:])
		out = h.Sum(out)
	}
	return out[:r.Blocks*nvmeclient.BlockSize]
}

// demoCompare names the first region whose bytes differ from want, with the
// first differing block; "" when every region is equal.
func demoCompare(want map[string][]byte, got map[string][]byte) string {
	for _, r := range demoRegions {
		w, g := want[r.Name], got[r.Name]
		if bytes.Equal(w, g) {
			continue
		}
		for b := 0; b < r.Blocks; b++ {
			lo, hi := b*nvmeclient.BlockSize, (b+1)*nvmeclient.BlockSize
			if hi > len(g) || !bytes.Equal(w[lo:hi], g[lo:hi]) {
				return fmt.Sprintf("%s differs at block %d (LBA %d)", r.Name, b, r.LBA+uint64(b))
			}
		}
		return fmt.Sprintf("%s differs in length: %d bytes, want %d", r.Name, len(g), len(w))
	}
	return ""
}

// demoClusterSpec places v1 on s1 and the restore target v2 on s2, both on
// this host: v2 has no size_bytes, so it is admitted for a restore and
// created only by it.
func demoClusterSpec(c miniConfig) string {
	p2 := demoV2Ports(c.Ports)
	return fmt.Sprintf(`nodes:
  - server_id: %s
    data_addr: %s
    ctrl_addr: %s
  - server_id: %s
    data_addr: %s
    ctrl_addr: %s
volumes:
  - id: %s
    size_bytes: %d
    replication_factor: 1
    placements:
      - server_id: %s
        replica_id: %s
  - id: %s
    replication_factor: 1
    placements:
      - server_id: %s
        replica_id: %s
`, miniServer, loopback(c.Ports.Data), loopback(c.Ports.Ctrl), demoServer2, loopback(p2.Data), loopback(p2.Ctrl),
		miniVolume, c.SizeBytes, miniServer, miniReplica, demoTarget, demoServer2, miniReplica)
}

// demoVolumeArgs is a holder's flags: mini's spec, with its locks under the
// run's dir and no scheduled snapshot (the demo takes its own).
func demoVolumeArgs(c miniConfig, v volumeSpec) []string {
	return append(v.args(), "--volume-lock-dir", filepath.Join(c.Dir, "locks"), "--chunk-snapshot-schedule", "off")
}

// demoV2Spec is v2's holder: s2/r1 on its own ports, root and NQN, with v1's
// geometry and chunk store.
func demoV2Spec(c miniConfig, layoutID string) volumeSpec {
	v := miniVolumeSpec(c, true, layoutID)
	p2 := demoV2Ports(c.Ports)
	v.ServerID, v.VolumeID = demoServer2, demoTarget
	v.DataAddr, v.CtrlAddr, v.StatusAddr, v.NVMeListen = loopback(p2.Data), loopback(p2.Ctrl), loopback(p2.Status), loopback(p2.NVMe)
	v.DurableRoot, v.NQN = filepath.Join(c.Dir, "vol2"), demoNQNPrefix+demoTarget
	return v
}

func runDemo(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("sw-block demo", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() { fmt.Fprintln(stderr, demoUsage) }
	cfg := miniConfig{Ports: defaultMiniPorts, SizeBytes: demoSizeBytes, NQN: demoNQNPrefix + miniVolume}
	var shift int
	var keep bool
	fs.StringVar(&cfg.Dir, "dir", "", "run directory (must not exist; default: a new temporary directory)")
	fs.StringVar(&cfg.Weed, "weed", "", "SeaweedFS weed binary (default: weed on PATH)")
	fs.StringVar(&cfg.Bin, "bin", "", "directory holding blockmaster and blockvolume (default: sw-block's own)")
	fs.IntVar(&shift, "port-shift", 0, "move every port by this many (for a host where a default port is taken)")
	fs.BoolVar(&keep, "keep", false, "keep the run directory after a successful run")
	if err := fs.Parse(args); err != nil || fs.NArg() != 0 {
		if err == nil {
			fs.Usage()
		}
		return ops.VolumeStatusExitInvalid
	}
	if shift < 0 || shift > 10000 {
		fmt.Fprintln(stderr, fmt.Sprintf("sw-block demo: --port-shift %d out of range 0..10000", shift))
		return ops.VolumeStatusExitInvalid
	}
	cfg.Ports, cfg.PortShift = cfg.Ports.shifted(shift), shift
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	code, err := demo(ctx, cfg, keep, stdout, stderr)
	if err != nil {
		fmt.Fprintln(stdout, "FAIL "+err.Error())
	}
	return code
}

// demoStepError is a failed step: its message names the step.
type demoStepError struct{ step, msg string }

func (e *demoStepError) Error() string { return e.step + ": " + e.msg }

func demo(ctx context.Context, cfg miniConfig, keep bool, stdout, stderr io.Writer) (int, error) {
	invalid := func(err error) (int, error) { return ops.VolumeStatusExitInvalid, &demoStepError{"setup", err.Error()} }
	weed := cfg.Weed
	if weed == "" {
		weed, _ = exec.LookPath("weed")
		if weed == "" {
			return invalid(errors.New("no SeaweedFS weed binary found: pass --weed PATH (https://github.com/seaweedfs/seaweedfs/releases)"))
		}
	} else if st, err := os.Stat(weed); err != nil || st.IsDir() {
		return invalid(fmt.Errorf("--weed %s not found", weed))
	}
	if cfg.Bin == "" {
		exe, err := os.Executable()
		if err != nil {
			return invalid(fmt.Errorf("locate sw-block: %w (pass --bin)", err))
		}
		cfg.Bin = filepath.Dir(exe)
	}
	if abs, err := filepath.Abs(cfg.Bin); err == nil {
		cfg.Bin = abs
	}
	master, volume := filepath.Join(cfg.Bin, "blockmaster"), filepath.Join(cfg.Bin, "blockvolume")
	for _, b := range []string{master, volume} {
		if st, err := os.Stat(b); err != nil || st.IsDir() {
			return invalid(fmt.Errorf("%s not found (pass --bin DIR)", b))
		}
	}
	p2 := demoV2Ports(cfg.Ports)
	for _, p := range append([]int{cfg.Ports.Master, cfg.Ports.Data, cfg.Ports.Ctrl, cfg.Ports.Status, cfg.Ports.NVMe, p2.Data, p2.Ctrl, p2.Status, p2.NVMe}, cfg.Ports.weed()...) {
		l, err := net.Listen("tcp", loopback(p))
		if err != nil {
			return invalid(fmt.Errorf("port %d is in use: %v (move every port with --port-shift N)", p, err))
		}
		l.Close()
	}
	if cfg.Dir == "" {
		d, err := os.MkdirTemp("", "swb-demo-")
		if err != nil {
			return invalid(err)
		}
		cfg.Dir = d
	} else if err := os.Mkdir(cfg.Dir, 0o755); err != nil {
		return invalid(fmt.Errorf("--dir %s: %w (the demo starts on a new directory)", cfg.Dir, err))
	}
	if abs, err := filepath.Abs(cfg.Dir); err == nil {
		cfg.Dir = abs
	}
	for _, d := range []string{"weed", "master", "vol", "vol2", "locks"} {
		if err := os.MkdirAll(filepath.Join(cfg.Dir, d), 0o755); err != nil {
			return invalid(err)
		}
	}
	cmdLog, err := os.Create(filepath.Join(cfg.Dir, "commands.log"))
	if err != nil {
		return invalid(err)
	}
	defer cmdLog.Close()
	fmt.Fprintln(stdout, "sw-block demo: run directory "+shQuote(cfg.Dir)+" (commands in commands.log, each service's output in <name>.log)")
	r := &miniRun{cfg: cfg, out: cmdLog, log: stderr}
	ok := false
	defer func() {
		r.stop()
		if ok && !keep {
			_ = os.RemoveAll(cfg.Dir)
		} else {
			fmt.Fprintln(stdout, "sw-block demo: kept "+shQuote(cfg.Dir))
		}
	}()
	fail := func(step string, err error) (int, error) {
		if _, isStep := err.(*demoStepError); !isStep {
			r.tail(20)
		}
		return 1, &demoStepError{step, err.Error()}
	}
	say := func(format string, a ...any) { fmt.Fprintln(stdout, "OK "+fmt.Sprintf(format, a...)) }
	ml := loopback(cfg.Ports.Master)

	// 1. Services.
	wc, err := r.start("weed", weed, miniWeedArgs(cfg))
	if err == nil {
		err = r.ready(ctx, wc, cfg.Ports.weed()...)
	}
	if err == nil {
		err = os.WriteFile(filepath.Join(cfg.Dir, "cluster-spec.yaml"), []byte(demoClusterSpec(cfg)), 0o644)
	}
	var mc *miniChild
	if err == nil {
		mc, err = r.start("blockmaster", master, miniMasterArgs(cfg, true))
	}
	if err == nil {
		err = r.ready(ctx, mc, cfg.Ports.Master)
	}
	var layout1 string
	if err == nil {
		layout1, err = r.resolveLayoutID(ctx, ml, miniVolume)
	}
	var v1c *miniChild
	if err == nil {
		v1c, err = r.start("blockvolume-v1", volume, demoVolumeArgs(cfg, miniVolumeSpec(cfg, true, layout1)))
	}
	if err == nil {
		err = r.ready(ctx, v1c, cfg.Ports.Status, cfg.Ports.NVMe)
	}
	if err != nil {
		return fail("services", err)
	}
	say("services: weed mini, blockmaster and the holder of v1 run on loopback")

	// 2. The workspace disk.
	v1, err := nvmeclient.Dial(loopback(cfg.Ports.NVMe), cfg.NQN, demoHostNQN)
	if err != nil {
		return fail("disk", err)
	}
	defer v1.Close()
	say("disk: v1 (%d MiB) answers NVMe/TCP at %s", cfg.SizeBytes>>20, loopback(cfg.Ports.NVMe))

	// 3. Sample regions.
	want := map[string][]byte{}
	for _, rg := range demoRegions {
		want[rg.Name] = demoData("checkpoint", rg)
		if err := v1.Write(rg.LBA, want[rg.Name]); err != nil {
			return fail("write", fmt.Errorf("%s: %w", rg.Name, err))
		}
	}
	if err := v1.Flush(); err != nil {
		return fail("write", err)
	}
	say("write: wrote %d sample regions (%d KiB) to v1 and flushed them", len(demoRegions), len(demoRegions)*demoRegions[0].Blocks*nvmeclient.BlockSize>>10)

	// 4. The checkpoint, then new writes to v1 that the restore must not show.
	var snapOut, snapErr bytes.Buffer
	if code := chunkSnapshot([]string{"--volume", miniVolume, "--name", demoSnapshot, "--status-addr", loopback(cfg.Ports.Status)}, &snapOut, &snapErr); code != 0 {
		return fail("checkpoint", fmt.Errorf("ops chunk snapshot exit %d: %s%s", code, snapOut.String(), snapErr.String()))
	}
	var snap struct {
		Name    string `json:"name"`
		HeadGen uint64 `json:"headGen"`
	}
	if err := json.Unmarshal(snapOut.Bytes(), &snap); err != nil || snap.Name != demoSnapshot {
		return fail("checkpoint", fmt.Errorf("unexpected snapshot result %q (%v)", snapOut.String(), err))
	}
	for _, rg := range demoRegions {
		if err := v1.Write(rg.LBA, demoData("after", rg)); err != nil {
			return fail("checkpoint", fmt.Errorf("overwrite %s: %w", rg.Name, err))
		}
	}
	if err := v1.Flush(); err != nil {
		return fail("checkpoint", err)
	}
	say("checkpoint: snapshot %s of v1 is confirmed in SeaweedFS (HEAD generation %d); v1 was overwritten after it", demoSnapshot, snap.HeadGen)

	// 5. Restore into a new volume and start its holder.
	var resOut, resErr bytes.Buffer
	if code := chunkRestore([]string{"--master", ml, "--source", miniVolume, "--snapshot", demoSnapshot, "--target", demoTarget,
		"--chunk-filer", loopback(cfg.Ports.WeedFG), "--chunk-path", miniChunkPath}, &resOut, &resErr); code != 0 {
		return fail("restore", fmt.Errorf("ops chunk restore exit %d: %s%s", code, resOut.String(), resErr.String()))
	}
	layout2, err := r.resolveLayoutID(ctx, ml, demoTarget)
	var v2c *miniChild
	if err == nil {
		v2c, err = r.start("blockvolume-v2", volume, demoVolumeArgs(cfg, demoV2Spec(cfg, layout2)))
	}
	if err == nil {
		err = r.ready(ctx, v2c, p2.Status, p2.NVMe)
	}
	if err != nil {
		return fail("restore", err)
	}
	v2, err := nvmeclient.Dial(loopback(p2.NVMe), demoV2Spec(cfg, layout2).NQN, demoHostNQN)
	if err != nil {
		return fail("restore", err)
	}
	defer v2.Close()
	say("restore: snapshot %s restored into the new volume %s, which serves at %s", demoSnapshot, demoTarget, loopback(p2.NVMe))

	// 6. v2 holds the snapshot's bytes, and v1 does not any more.
	if demoBeforeVerify != nil {
		if err := demoBeforeVerify(v2); err != nil {
			return fail("verify", err)
		}
	}
	got, now := map[string][]byte{}, map[string][]byte{}
	for _, rg := range demoRegions {
		if got[rg.Name], err = v2.Read(rg.LBA, rg.Blocks*nvmeclient.BlockSize); err != nil {
			return fail("verify", fmt.Errorf("read %s from %s: %w", rg.Name, demoTarget, err))
		}
		if now[rg.Name], err = v1.Read(rg.LBA, rg.Blocks*nvmeclient.BlockSize); err != nil {
			return fail("verify", fmt.Errorf("read %s from %s: %w", rg.Name, miniVolume, err))
		}
	}
	if d := demoCompare(want, got); d != "" {
		return fail("verify", fmt.Errorf("restored data differs from the snapshot: %s of %s", d, demoTarget))
	}
	for _, rg := range demoRegions {
		if bytes.Equal(now[rg.Name], want[rg.Name]) {
			return fail("verify", fmt.Errorf("%s of %s still holds the snapshot's data: the overwrite did not land, so the check proves nothing", rg.Name, miniVolume))
		}
	}
	say("verify: restored data matches the snapshot byte for byte (%d regions); v1 holds its newer data", len(demoRegions))
	ok = true
	return 0, nil
}
