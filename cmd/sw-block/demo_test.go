package main

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/internal/nvmeclient"
)

// The check names the first differing block of the first differing region,
// and passes only when every region is equal.
func TestDemoCompareNamesTheFirstDifferingBlock(t *testing.T) {
	want := map[string][]byte{}
	for _, r := range demoRegions {
		want[r.Name] = demoData("checkpoint", r)
	}
	same := map[string][]byte{}
	for k, v := range want {
		same[k] = append([]byte(nil), v...)
	}
	if d := demoCompare(want, same); d != "" {
		t.Fatalf("equal regions reported as different: %s", d)
	}
	same["region-c"][5*nvmeclient.BlockSize+7] ^= 1
	if d := demoCompare(want, same); !strings.Contains(d, "region-c differs at block 5 (LBA 1925)") {
		t.Fatalf("one flipped byte: %q", d)
	}
	same["region-c"] = same["region-c"][:nvmeclient.BlockSize]
	if d := demoCompare(want, same); !strings.Contains(d, "region-c differs") {
		t.Fatalf("a short read: %q", d)
	}
	if string(demoData("checkpoint", demoRegions[0])) == string(demoData("after", demoRegions[0])) {
		t.Fatal("the overwrite pass writes the same data as the checkpoint pass")
	}
}

// The regions fit the demo volume, do not overlap, and one crosses a 4 MiB
// chunk boundary.
func TestDemoRegionsFitAndOneCrossesAChunk(t *testing.T) {
	const chunkBlocks = 4 << 20 / nvmeclient.BlockSize
	end, crosses := uint64(0), false
	for _, r := range demoRegions {
		if r.LBA < end {
			t.Fatalf("%s overlaps the previous region", r.Name)
		}
		end = r.LBA + uint64(r.Blocks)
		if end > demoSizeBytes/nvmeclient.BlockSize {
			t.Fatalf("%s ends past the volume", r.Name)
		}
		if r.LBA/chunkBlocks != (end-1)/chunkBlocks {
			crosses = true
		}
	}
	if !crosses || len(demoRegions) != 4 {
		t.Fatalf("want 4 regions, one across a chunk boundary: %+v", demoRegions)
	}
}

// v2 is admitted for a restore only (no size_bytes) on its own server, and
// its holder has its own ports, root and NQN; both holders keep their locks
// under the run's dir and take no scheduled snapshot.
func TestDemoV2IsARestoreTargetOnItsOwnEndpoints(t *testing.T) {
	c := miniConfig{Dir: "/run-dir", Ports: defaultMiniPorts.shifted(7), SizeBytes: demoSizeBytes, NQN: demoNQNPrefix + miniVolume}
	spec := demoClusterSpec(c)
	v2 := spec[strings.Index(spec, "  - id: v2"):]
	if strings.Contains(v2, "size_bytes") || !strings.Contains(v2, "server_id: s2") || !strings.Contains(spec, "size_bytes: 67108864") {
		t.Fatalf("cluster spec:\n%s", spec)
	}
	v1s, v2s := miniVolumeSpec(c, true, "a"), demoV2Spec(c, "b")
	if v1s.NVMeListen == v2s.NVMeListen || v1s.StatusAddr == v2s.StatusAddr || v1s.DataAddr == v2s.DataAddr ||
		v1s.CtrlAddr == v2s.CtrlAddr || v1s.DurableRoot == v2s.DurableRoot || v2s.NQN != demoNQNPrefix+"v2" || v2s.Blocks != v1s.Blocks {
		t.Fatalf("v1 %+v\nv2 %+v", v1s, v2s)
	}
	for _, args := range [][]string{demoVolumeArgs(c, v1s), demoVolumeArgs(c, v2s)} {
		a := strings.Join(args, " ")
		if !strings.Contains(a, "--volume-lock-dir "+filepath.Join("/run-dir", "locks")) {
			t.Fatalf("locks outside the run dir: %s", a)
		}
		if !strings.Contains(a, "--chunk-snapshot-schedule off") {
			t.Fatalf("a scheduled snapshot can fire: %s", a)
		}
	}
}
