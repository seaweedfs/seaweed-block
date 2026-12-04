package scripts_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// In Helm mode the first-volume helper reads the generated blockvolume
// Deployments from the release namespace (SW_BLOCK_HELM_NAMESPACE): it passes
// --workload-namespace to `sw-block ops inventory`. In any other mode, or with
// no release namespace, it passes nothing and the inventory reads the app's
// namespace as before. The helper's own lines run in bash.
func TestBasicAppHelperInventoryReadsTheReleaseNamespace(t *testing.T) {
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("bash not available")
	}
	script := filepath.ToSlash(filepath.Join(repoRoot(t), "scripts", "run-basic-app-example.sh"))
	const probe = `eval "$(sed -n '/^INSTALL_MODE=/p;/^HELM_NAMESPACE=/p;/^basic_app_inventory_workload_args()/,/^}/p' "$1")"; basic_app_inventory_workload_args`
	run := func(env ...string) []string {
		t.Helper()
		cmd := exec.Command(bash, "-c", probe, "probe", script)
		cmd.Env = append([]string{"PATH=" + os.Getenv("PATH")}, env...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("probe: %v\n%s", err, out)
		}
		return strings.Fields(string(out))
	}
	if got := run("SW_BLOCK_INSTALL_MODE=helm", "SW_BLOCK_HELM_NAMESPACE=kube-system"); strings.Join(got, " ") != "--workload-namespace kube-system" {
		t.Errorf("Helm mode: %q, want --workload-namespace kube-system", got)
	}
	for _, env := range [][]string{{"SW_BLOCK_INSTALL_MODE=script", "SW_BLOCK_HELM_NAMESPACE=kube-system"}, {"SW_BLOCK_INSTALL_MODE=helm"}, nil} {
		if got := run(env...); len(got) != 0 {
			t.Errorf("%v: %q, want no workload namespace", env, got)
		}
	}
}
