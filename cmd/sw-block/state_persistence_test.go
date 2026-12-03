package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/host/master"
	"github.com/seaweedfs/seaweed-block/core/ops"
)

// Generated blockvolume state persists on the node by default; ephemeral is
// an explicit opt-in, and every surface of it (the chart's values comment,
// its install notes, generate-helm-values' output and cluster status) says
// the same one sentence.
func TestEphemeralStateIsAnOptInThatSaysItLosesData(t *testing.T) {
	sentence := master.EphemeralStateMessage
	values, err := os.ReadFile(filepath.Join("..", "..", "charts", "seaweed-block", "values.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"stateHostPath: /var/lib/sw-block/k8s", "mode: hostpath", sentence} {
		if !strings.Contains(string(values), want) {
			t.Fatalf("chart values lack %q", want)
		}
	}
	notes, err := os.ReadFile(filepath.Join("..", "..", "charts", "seaweed-block", "templates", "NOTES.txt"))
	if err != nil || !strings.Contains(string(notes), sentence) {
		t.Fatalf("install notes lack the ephemeral sentence: %v", err)
	}

	oldRunCommand := opsGenerateHelmValuesRunCommand
	opsGenerateHelmValuesRunCommand = fixtureCmdKubectl(map[string]string{"kubectl get nodes -o wide --no-headers": cmdHelmNodeWide})
	defer func() { opsGenerateHelmValuesRunCommand = oldRunCommand }()
	gen := func(extra ...string) string {
		t.Helper()
		var stdout, stderr bytes.Buffer
		args := append([]string{"ops", "generate-helm-values", "--out", filepath.Join(t.TempDir(), "values.yaml"), "--target-node", "m02", "--node-limit", "1",
			"--image", "ghcr.io/seaweedfs/seaweed-block:sha-test", "--csi-image", "ghcr.io/seaweedfs/seaweed-block-csi:sha-test"}, extra...)
		if code := run(args, &stdout, &stderr); code != ops.VolumeStatusExitOK {
			t.Fatalf("generate %v: %d %s", extra, code, stderr.String())
		}
		return stdout.String()
	}
	if out := gen(); !strings.Contains(out, "restart_persistence_mode=hostpath") || !strings.Contains(out, "state_hostpath=/var/lib/sw-block/k8s") || strings.Contains(out, sentence) {
		t.Fatalf("default generate output:\n%s", out)
	}
	if out := gen("--restart-persistence", "ephemeral"); !strings.Contains(out, "restart_persistence_mode=ephemeral") || !strings.Contains(out, "warning="+sentence) {
		t.Fatalf("ephemeral generate output lacks the sentence:\n%s", out)
	}
}
