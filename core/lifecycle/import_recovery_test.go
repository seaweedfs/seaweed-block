//go:build linux

package lifecycle

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"reflect"
	"testing"
	"time"
)

func TestRecordEqualityRequiresRecoveredDirectoryAndConsistentDisk(t *testing.T) {
	for _, kind := range []string{"nodes", "placements"} {
		for _, mode := range []string{"reopen-barrier", "single-directory", "batch-directory", "batch-second-file"} {
			t.Run(kind+"/"+mode, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestRecordEqualityRecoveryChild$", "-test.timeout=8s")
				cmd.Env = append(os.Environ(), "RECORD_RECOVERY_KIND="+kind, "RECORD_RECOVERY_MODE="+mode)
				if out, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("recovery control: %v context=%v\n%s", err, ctx.Err(), out)
				}
			})
		}
	}
}

func TestRecordEqualityRecoveryChild(t *testing.T) {
	kind := os.Getenv("RECORD_RECOVERY_KIND")
	if kind == "" {
		t.Skip("isolated recovery hooks")
	}
	mode := os.Getenv("RECORD_RECOVERY_MODE")
	dir := t.TempDir()
	fault := errors.New("injected recovery barrier failure")
	var apply func(bool) error
	var view func() any
	var reopen func() error
	var otherMutations func() []error
	var setPolicy func(PersistenceFailureHandler)
	var latched func() bool
	if kind == "nodes" {
		var store *NodeInventoryStore
		reopen = func() error { var err error; store, err = OpenNodeInventoryStore(dir); return err }
		apply = func(changed bool) error {
			nodes := []NodeRegistration{{ServerID: "a", Addr: "127.0.0.1:19001", SeenAt: time.Unix(1, 0).UTC()}, {ServerID: "b", Addr: "127.0.0.1:19001", SeenAt: time.Unix(1, 0).UTC()}}
			if changed {
				for i := range nodes {
					nodes[i].Addr = "127.0.0.1:19002"
				}
			}
			if mode == "single-directory" {
				_, err := store.RegisterNode(nodes[0])
				return err
			}
			return store.ImportNodes(nodes)
		}
		view = func() any { return store.ListNodes() }
		setPolicy = func(handler PersistenceFailureHandler) { store.SetPersistenceFailureHandler(handler) }
		latched = func() bool { return store.writeErr != nil }
		otherMutations = func() []error {
			_, e := store.RegisterNode(NodeRegistration{ServerID: "c", Addr: "127.0.0.1:19001"})
			return []error{e, store.ImportNodes(nil), store.RemoveNode("a")}
		}
	} else {
		var store *PlacementIntentStore
		reopen = func() error { var err error; store, err = OpenPlacementIntentStore(dir); return err }
		apply = func(changed bool) error {
			plans := make([]PlacementPlan, 2)
			for i, id := range []string{"a", "b"} {
				plans[i] = PlacementPlan{VolumeID: id, DesiredRF: 1, Candidates: []PlacementCandidate{{ServerID: "node", ReplicaID: "r1", Source: PlacementSourceExistingReplica}}}
				if changed {
					plans[i].Candidates[0].ReplicaID = "r2"
				}
			}
			if mode == "single-directory" {
				_, err := store.ApplyPlan(plans[0])
				return err
			}
			return store.ImportPlans(plans)
		}
		view = func() any { return store.ListPlacements() }
		setPolicy = func(handler PersistenceFailureHandler) { store.SetPersistenceFailureHandler(handler) }
		latched = func() bool { return store.writeErr != nil }
		otherMutations = func() []error {
			_, e := store.ApplyPlan(PlacementPlan{VolumeID: "c", DesiredRF: 1, Candidates: []PlacementCandidate{{ServerID: "node", ReplicaID: "r1", Source: PlacementSourceExistingReplica}}})
			return []error{e, store.ImportPlans(nil), store.DeletePlacement("a")}
		}
	}
	if err := reopen(); err != nil {
		t.Fatal(err)
	}
	if err := apply(false); err != nil {
		t.Fatal(err)
	}
	old := view()
	callbacks := 0
	setPolicy(func(failure *RecordPersistenceError) {
		callbacks++
		record := "<import-step>"
		if mode == "single-directory" {
			record = "a.json"
		}
		if mode == "batch-second-file" {
			record = "b.json"
		}
		if !latched() || failure.Store != dir || failure.Record != record || !errors.Is(failure, fault) {
			t.Fatalf("incorrect failure-policy context: %+v", failure)
		}
	})
	if mode == "reopen-barrier" {
		called := 0
		durableRecordHooksForTest.Store(&durableRecordHooks{dirSync: func(path string) error {
			called++
			if path != dir {
				t.Fatal("recovery synced wrong directory")
			}
			return fault
		}})
		defer durableRecordHooksForTest.Store(nil)
		if err := reopen(); !errors.Is(err, fault) {
			t.Fatalf("loaded records published without a successful recovery barrier: %v calls=%d", err, called)
		}
		if called != 1 {
			t.Fatalf("recovery directory barriers=%d want1", called)
		}
		durableRecordHooksForTest.Store(nil)
		if err := reopen(); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(view(), old) {
			t.Fatal("recovery barrier changed record contents")
		}
		return
	}
	files := 0
	useSyncfs := false // exercise the per-file fallback's partial-rename failures
	durableRecordHooksForTest.Store(&durableRecordHooks{batchSyncfs: &useSyncfs, fileSync: func(f *os.File) error {
		files++
		if mode == "batch-second-file" && files == 2 {
			return fault
		}
		return f.Sync()
	}, dirSync: func(string) error { return fault }})
	defer durableRecordHooksForTest.Store(nil)
	if err := apply(true); !errors.Is(err, fault) {
		t.Fatalf("fixture did not expose the failed persistence: %v", err)
	}
	if callbacks != 1 {
		t.Fatalf("failure callbacks=%d want1", callbacks)
	}
	if !reflect.DeepEqual(view(), old) {
		t.Fatal("failed write published its records")
	}
	durableRecordHooksForTest.Store(nil)
	for _, err := range otherMutations() {
		if !errors.Is(err, ErrLifecycleRecoveryRequired) {
			t.Fatalf("mutation after uncertainty: %v", err)
		}
	}
	if callbacks != 1 {
		t.Fatalf("refused mutation called policy again: %d", callbacks)
	}
	retryErr := apply(false)
	if !errors.Is(retryErr, ErrLifecycleRecoveryRequired) {
		t.Fatalf("old-value retry must require recovery: %v", retryErr)
	}
	if err := reopen(); err != nil {
		t.Fatal(err)
	}
	if err := apply(false); err != nil {
		t.Fatalf("recovered store cannot restore the old value: %v", err)
	}
	if err := reopen(); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(view(), old) {
		t.Fatal("successful post-recovery write did not match disk")
	}
}
