package scripts_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// stub writes an executable bash script named name into dir.
func stub(t *testing.T, dir, name, body string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte("#!/usr/bin/env bash\n"+body), 0o755); err != nil {
		t.Fatal(err)
	}
	return filepath.ToSlash(p)
}

func runScript(t *testing.T, script string, env []string, args ...string) (string, int) {
	t.Helper()
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("bash not available")
	}
	cmd := exec.Command(bash, append([]string{filepath.ToSlash(filepath.Join(repoRoot(t), "scripts", script))}, args...)...)
	cmd.Env = append([]string{"PATH=" + os.Getenv("PATH")}, env...)
	out, err := cmd.CombinedOutput()
	code := 0
	if ee, ok := err.(*exec.ExitError); ok {
		code = ee.ExitCode()
	} else if err != nil {
		t.Fatal(err)
	}
	return string(out), code
}

func readFile(t *testing.T, p string) string {
	t.Helper()
	b, _ := os.ReadFile(p)
	return string(b)
}

// kubectlStub answers from files in dir and logs each call to calls.log:
// blockmaster (present: blockmaster runs), pv (driver phase uid, or absent:
// NotFound), deploys (name=pvc-uid list), placement.
const kubectlStub = `d=$(dirname "$0"); echo "$*" >> "$d/calls.log"
case "$*" in
  *"get deploy sw-blockmaster"*) if [ -e "$d/blockmaster" ]; then echo deployment.apps/sw-blockmaster; exit 0; fi
    echo 'Error from server (NotFound): deployments.apps "sw-blockmaster" not found' >&2; exit 1 ;;
  *"get pv "*) [ -e "$d/pv" ] || { echo 'Error from server (NotFound)' >&2; exit 1; }; cat "$d/pv" ;;
  *"get deploy -l"*"pvc-uid"*) cat "$d/deploys" ;;
  *"get deploy -l"*"kubernetes.io/hostname"*) cat "$d/placement" ;;
  *) exit 0 ;;
esac
`

// k8s-remove-released-volume.sh removes one Released volume of this driver
// only after every check passes, and changes nothing otherwise: blockmaster
// still running, a Bound PV, another driver's PV, an unreadable PV, or a
// generated Deployment made for another PVC (pvc-uid). On success it deletes
// the Deployment, waits for its pods, deletes the PV and drops its finalizers
// last.
func TestRemoveReleasedVolumeRefusesUnlessEveryCheckHolds(t *testing.T) {
	setup := func(blockmaster bool, pv, deploys string) (string, []string) {
		d := t.TempDir()
		k := stub(t, d, "kubectl", kubectlStub)
		if blockmaster {
			os.WriteFile(filepath.Join(d, "blockmaster"), nil, 0o644)
		}
		if pv != "" {
			os.WriteFile(filepath.Join(d, "pv"), []byte(pv), 0o644)
		}
		os.WriteFile(filepath.Join(d, "deploys"), []byte(deploys), 0o644)
		os.WriteFile(filepath.Join(d, "placement"), []byte("n1:/var/lib/sw-block/k8s/volumes "), 0o644)
		return d, []string{"KUBECTL=" + k}
	}
	ok := "block.csi.seaweedfs.com Released uid-1"
	for _, c := range []struct {
		name, pv, deploys, want string
		blockmaster             bool
	}{
		{"blockmaster still runs", ok, "d1=uid-1 ", "blockmaster still runs", true},
		{"PV Bound", "block.csi.seaweedfs.com Bound uid-1", "d1=uid-1 ", "not Released", false},
		{"another driver", "other.csi Released uid-1", "d1=uid-1 ", "is not a block.csi.seaweedfs.com volume", false},
		{"PV unreadable", "", "d1=uid-1 ", "cannot read PV", false},
		{"Deployment for another PVC", ok, "d1=uid-2 ", "generated for PVC uid uid-2", false},
		{"Deployment without pvc-uid", ok, "d1=none ", "generated for PVC uid none", false},
	} {
		d, env := setup(c.blockmaster, c.pv, c.deploys)
		out, code := runScript(t, "k8s-remove-released-volume.sh", env, "kube-system", "pv1")
		if code != 1 || !strings.Contains(out, "refused") || !strings.Contains(out, c.want) {
			t.Errorf("%s: exit %d\n%s\nwant a refusal naming %q", c.name, code, out, c.want)
		}
		if calls := readFile(t, filepath.Join(d, "calls.log")); strings.Contains(calls, "delete") || strings.Contains(calls, "patch") {
			t.Errorf("%s: a refused run changed something:\n%s", c.name, calls)
		}
	}
	d, env := setup(false, ok, "d1=uid-1 ")
	out, code := runScript(t, "k8s-remove-released-volume.sh", env, "kube-system", "pv1")
	if code != 0 || !strings.Contains(out, "n1:/var/lib/sw-block/k8s/volumes") {
		t.Fatalf("a Released volume of this install: exit %d\n%s", code, out)
	}
	calls := readFile(t, filepath.Join(d, "calls.log"))
	order := []string{"-n kube-system delete deploy d1", "wait --for=delete pod -l sw-block.seaweedfs.com/volume=pv1", "delete pv pv1", "patch pv pv1 --type merge"}
	at := 0
	for _, step := range order {
		i := strings.Index(calls[at:], step)
		if i < 0 {
			t.Fatalf("missing or out of order %q in:\n%s", step, calls)
		}
		at += i + len(step)
	}
}

// iscsiadmStub keeps sessions and records in files of its directory, logs
// each call, and fails a logout when logout-fails exists, keeps records on
// delete when delete-noop exists, and fails a read when unreadable exists.
const iscsiadmStub = `d=$(dirname "$0"); echo "$*" >> "$d/calls.log"
[ -e "$d/unreadable" ] && { echo broken >&2; exit 5; }
case "$*" in
  "-m session") [ -s "$d/sessions" ] || { echo "iscsiadm: No active sessions." >&2; exit 21; }; cat "$d/sessions" ;;
  "-m node") [ -s "$d/records" ] || { echo "iscsiadm: No records found" >&2; exit 21; }; cat "$d/records" ;;
  *--logout*) [ -e "$d/logout-fails" ] && exit 8; t=$4; grep -v -- "$t" "$d/sessions" > "$d/s.tmp"; mv "$d/s.tmp" "$d/sessions" ;;
  *"-o delete"*) [ -e "$d/delete-noop" ] && exit 0; t=$4; grep -v -- "$t" "$d/records" > "$d/r.tmp"; mv "$d/r.tmp" "$d/records" ;;
esac
`

// k8s-node-cleanup.sh refuses before removing anything while a holder or
// blockmaster process runs, a volume's lock is held, its device is mounted or
// its session has no device, or iSCSI cannot be read; it refuses before
// removing state when a logout fails or a record remains after delete. On
// success it logs out and deletes only its volumes' targets, removes only
// their own state directories (in both layouts, not a name that only starts
// with the PV's) and locks, then blockmaster's stores, and blockmaster's
// directory only when nothing else is left in it.
func TestNodeCleanupFailsClosedAndTouchesOnlyItsVolumes(t *testing.T) {
	const pv, other = "pvc-own", "pvc-other"
	type node struct{ tools, state, master, locks, bypath string }
	setup := func(sessions bool, mount string, pgrepRunning string, flockHeld bool) (node, []string) {
		n := node{tools: t.TempDir(), state: filepath.ToSlash(t.TempDir()), master: filepath.ToSlash(filepath.Join(t.TempDir(), "master")), locks: filepath.ToSlash(t.TempDir()), bypath: filepath.ToSlash(t.TempDir())}
		iscsi := stub(t, n.tools, "iscsiadm", iscsiadmStub)
		pg := stub(t, n.tools, "pgrep", `[ "$2" = "`+pgrepRunning+`" ] && { echo 123; exit 0; }; exit 1`+"\n")
		fm := stub(t, n.tools, "findmnt", `[ -s "$(dirname "$0")/mounts" ] || exit 1; cat "$(dirname "$0")/mounts"`+"\n")
		held := "0"
		if flockHeld {
			held = "1"
		}
		fl := stub(t, n.tools, "flock", "exit "+held+"\n")
		os.WriteFile(filepath.Join(n.tools, "records"), []byte("10.0.0.1:3260,1 iqn.2026-05.io.seaweedfs:"+pv+"\n10.0.0.1:3261,1 iqn.2026-05.io.seaweedfs:"+other+"\n"), 0o644)
		if sessions {
			os.WriteFile(filepath.Join(n.tools, "sessions"), []byte("tcp: [1] 10.0.0.1:3260,1 iqn.2026-05.io.seaweedfs:"+pv+" (non-flash)\n"), 0o644)
		}
		if mount != "" {
			os.WriteFile(filepath.Join(n.tools, "mounts"), []byte(mount+"\n"), 0o644)
		}
		os.WriteFile(filepath.Join(n.bypath, "ip-10.0.0.1_3260-iscsi-iqn.2026-05.io.seaweedfs_"+pv+"-lun-0"), nil, 0o644)
		for _, v := range []string{pv, other} {
			os.MkdirAll(filepath.Join(n.state, "r1", v+"-0123abcd"), 0o755)
			os.WriteFile(filepath.Join(n.locks, v+".lock"), nil, 0o644)
		}
		// Without a layout id a volume's state is <state>/<PV>/<replica>; a
		// static PV whose name only starts with this one's is another volume.
		os.MkdirAll(filepath.Join(n.state, pv, "r1"), 0o755)
		os.MkdirAll(filepath.Join(n.state, other, "r1"), 0o755)
		os.MkdirAll(filepath.Join(n.state, "r1", pv+"-extra-0123abcd"), 0o755)
		os.MkdirAll(filepath.Join(n.master, "authority"), 0o755)
		os.MkdirAll(filepath.Join(n.master, "lifecycle"), 0o755)
		return n, []string{"ISCSIADM=" + iscsi, "PGREP=" + pg, "FINDMNT=" + fm, "FLOCK=" + fl, "SW_BLOCK_BYPATH_DIR=" + n.bypath, "SW_BLOCK_LOCK_DIR=" + n.locks}
	}
	args := func(n node) []string {
		return []string{"--volume", pv, "--volume-state", n.state, "--master-state", n.master}
	}
	intact := func(name string, n node) {
		t.Helper()
		for _, p := range []string{filepath.Join(n.state, "r1", pv+"-0123abcd"), filepath.Join(n.state, pv, "r1"), filepath.Join(n.locks, pv+".lock"), filepath.Join(n.master, "authority")} {
			if _, err := os.Stat(p); err != nil {
				t.Errorf("%s: a refused run removed %s", name, p)
			}
		}
	}
	for _, c := range []struct {
		name, mount, running, file, want string
		sessions, held                   bool
	}{
		{name: "holder process runs", running: "blockvolume", want: "a blockvolume process runs"},
		{name: "blockmaster runs", running: "blockmaster", want: "a blockmaster process runs"},
		{name: "lock held", held: true, want: "the lock of " + pv + " is held"},
		{name: "device mounted", sessions: true, mount: "/var/lib/kubelet/plugins/kubernetes.io/csi/x/globalmount", want: "is still mounted at"},
		{name: "iSCSI unreadable", sessions: true, file: "unreadable", want: "cannot read iSCSI"},
		{name: "logout fails", sessions: true, file: "logout-fails", want: "logout of iqn.2026-05.io.seaweedfs:" + pv},
		{name: "record remains", file: "delete-noop", want: "remain"},
	} {
		n, env := setup(c.sessions, c.mount, c.running, c.held)
		if c.file != "" {
			os.WriteFile(filepath.Join(n.tools, c.file), nil, 0o644)
		}
		out, code := runScript(t, "k8s-node-cleanup.sh", env, args(n)...)
		if code != 1 || !strings.Contains(out, "refused") || !strings.Contains(out, c.want) {
			t.Errorf("%s: exit %d\n%s\nwant a refusal naming %q", c.name, code, out, c.want)
		}
		intact(c.name, n)
	}
	// A session whose device cannot be found is refused too.
	n, env := setup(true, "", "", false)
	os.Remove(filepath.Join(n.bypath, "ip-10.0.0.1_3260-iscsi-iqn.2026-05.io.seaweedfs_"+pv+"-lun-0"))
	if out, code := runScript(t, "k8s-node-cleanup.sh", env, args(n)...); code != 1 || !strings.Contains(out, "no device under") {
		t.Errorf("a session without a device: exit %d\n%s", code, out)
	}
	intact("a session without a device", n)
	// A <state>/<PV> that holds layout volume directories is a replica's
	// directory (a PV named like a replica): refused.
	n, env = setup(false, "", "", false)
	os.MkdirAll(filepath.Join(n.state, pv, "kept-0123abcd"), 0o755)
	if out, code := runScript(t, "k8s-node-cleanup.sh", env, args(n)...); code != 1 || !strings.Contains(out, "replica's directory") {
		t.Errorf("a replica directory named like the PV: exit %d\n%s", code, out)
	}
	intact("a replica directory named like the PV", n)
	if _, err := os.Stat(filepath.Join(n.state, pv, "kept-0123abcd")); err != nil {
		t.Error("a refused run removed a layout volume directory")
	}
	// Volume state kept in blockmaster's directory (the shared layout) stays:
	// only blockmaster's stores are removed, and the run says what is left.
	n, env = setup(false, "", "", false)
	kept := filepath.Join(n.master, "r1", "kept-0123abcd")
	os.MkdirAll(kept, 0o755)
	if out, code := runScript(t, "k8s-node-cleanup.sh", env, args(n)...); code != 1 || !strings.Contains(out, "left in place: r1") {
		t.Errorf("blockmaster's directory with volume state: exit %d\n%s", code, out)
	}
	if _, err := os.Stat(kept); err != nil {
		t.Error("a kept volume's state in blockmaster's directory was removed")
	}
	for _, p := range []string{filepath.Join(n.master, "authority"), filepath.Join(n.master, "lifecycle")} {
		if _, err := os.Stat(p); err == nil {
			t.Errorf("%s was not removed", p)
		}
	}

	n, env = setup(true, "", "", false)
	out, code := runScript(t, "k8s-node-cleanup.sh", env, args(n)...)
	if code != 0 {
		t.Fatalf("a quiet node: exit %d\n%s", code, out)
	}
	calls := readFile(t, filepath.Join(n.tools, "calls.log"))
	if !strings.Contains(calls, "-m node -T iqn.2026-05.io.seaweedfs:"+pv+" -p 10.0.0.1:3260 --logout") || !strings.Contains(calls, "-m node -T iqn.2026-05.io.seaweedfs:"+pv+" -p 10.0.0.1:3260 -o delete") {
		t.Fatalf("the volume's target was not logged out and deleted:\n%s", calls)
	}
	if strings.Contains(calls, other+" -p") {
		t.Fatalf("another volume's target was touched:\n%s", calls)
	}
	if !strings.Contains(readFile(t, filepath.Join(n.tools, "records")), other) {
		t.Fatal("another volume's record was removed")
	}
	for _, p := range []string{filepath.Join(n.state, "r1", pv+"-0123abcd"), filepath.Join(n.state, pv), filepath.Join(n.locks, pv+".lock"), n.master} {
		if _, err := os.Stat(p); err == nil {
			t.Errorf("%s was not removed", p)
		}
	}
	for _, p := range []string{filepath.Join(n.state, "r1", other+"-0123abcd"), filepath.Join(n.state, other, "r1"), filepath.Join(n.state, "r1", pv+"-extra-0123abcd"), filepath.Join(n.locks, other+".lock")} {
		if _, err := os.Stat(p); err != nil {
			t.Errorf("another volume's %s was removed", p)
		}
	}
}
