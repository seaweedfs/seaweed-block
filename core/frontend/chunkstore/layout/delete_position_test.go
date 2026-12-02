package layout

import (
	"bytes"
	"errors"
	"strings"
	"testing"
)

const deletePositionGolden = `{"version":1,"volume_id":"00112233445566778899aabbccddeeff","epoch":0,"holder":"","activity":{"kind":"idle"},"position":0,"state":"deleted","volume_delete":{"generation":7,"phase":"waiting","pass":1,"request_bound_ns":10,"interval_ns":5,"pass_start_ns":100,"resweep_start_ns":100,"resweep_until_ns":120,"next_resweep_ns":105}}`

func TestVolumeDeletePositionGolden(t *testing.T) {
	id, _ := ParseVolumeID("00112233445566778899aabbccddeeff")
	h, err := DecodeHead([]byte(deletePositionGolden), 9, id)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := h.Encode()
	if err != nil || !bytes.Equal(raw, []byte(deletePositionGolden)) {
		t.Fatalf("golden changed: %s %v", raw, err)
	}
}

// The lease-end observation precedes the initial sweep. A slow initial pass
// must not move the window origin to the later durable "deleted" answer.
func TestVolumeDeletePositionCarriesLeaseEndBeforeTheInitialSweep(t *testing.T) {
	id, _ := ParseVolumeID("00112233445566778899aabbccddeeff")
	raw := strings.Replace(deletePositionGolden, `"state":"deleted"`, `"state":"deleting"`, 1)
	raw = strings.Replace(raw, `"phase":"waiting","pass":1`, `"phase":"root","pass":0`, 1)
	raw = strings.Replace(raw, `,"next_resweep_ns":105`, "", 1)
	h, err := DecodeHead([]byte(raw), 9, id)
	if err != nil {
		t.Fatal(err)
	}
	if h.VolumeDelete.ResweepStartNs != 100 || h.VolumeDelete.ResweepUntilNs != 120 {
		t.Fatal("initial pass did not retain the lease-end observation")
	}
	for _, bad := range []string{
		strings.Replace(raw, `"resweep_start_ns":100`, `"resweep_start_ns":0`, 1),
		strings.Replace(raw, `"resweep_until_ns":120`, `"resweep_until_ns":119`, 1),
		strings.Replace(raw, `"pass":0`, `"pass":1`, 1),
	} {
		if _, err := DecodeHead([]byte(bad), 9, id); !errors.Is(err, ErrMalformed) {
			t.Fatalf("invalid initial-pass lease window accepted: %s: %v", bad, err)
		}
	}
}

func TestVolumeDeletePositionRejectsUntrustedProgress(t *testing.T) {
	id, _ := ParseVolumeID("00112233445566778899aabbccddeeff")
	for name, raw := range map[string]string{
		"legacy":              strings.Replace(deletePositionGolden, `"version":1,`, "", 1),
		"live":                strings.Replace(deletePositionGolden, `"state":"deleted"`, `"state":""`, 1),
		"zero identity":       strings.Replace(deletePositionGolden, `"generation":7`, `"generation":0`, 1),
		"future identity":     strings.Replace(deletePositionGolden, `"generation":7`, `"generation":10`, 1),
		"terminal claim":      strings.Replace(deletePositionGolden, `"phase":"waiting"`, `"phase":"terminal"`, 1),
		"short window":        strings.Replace(deletePositionGolden, `"resweep_until_ns":120`, `"resweep_until_ns":119`, 1),
		"next outside window": strings.Replace(deletePositionGolden, `"next_resweep_ns":105`, `"next_resweep_ns":121`, 1),
		"overflow window":     strings.Replace(deletePositionGolden, `"request_bound_ns":10`, `"request_bound_ns":9223372036854775807`, 1),
		"bad position":        strings.Replace(deletePositionGolden, `"phase":"waiting"`, `"phase":"pool","after":"pool/../HEAD"`, 1),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := DecodeHead([]byte(raw), 9, id); !errors.Is(err, ErrMalformed) {
				t.Fatalf("untrusted cursor accepted: %v", err)
			}
		})
	}
}

func TestVolumeDeletePositionSurvivesAnUnrelatedHeadTransition(t *testing.T) {
	id, _ := ParseVolumeID("00112233445566778899aabbccddeeff")
	h, err := DecodeHead([]byte(deletePositionGolden), 9, id)
	if err != nil {
		t.Fatal(err)
	}
	rn := RootName{Hash: Sum([]byte("source root"))}
	h.Snapshots = map[string]Snapshot{"source": {Root: rn, Gen: 7, Dependents: deps(rn, "target")}}
	next, changed, err := h.ReleaseDependent(idFor("target"))
	if err != nil || !changed || next.VolumeDelete == nil || *next.VolumeDelete != *h.VolumeDelete {
		t.Fatalf("unrelated transition lost progress: %+v %v", next.VolumeDelete, err)
	}
	next.VolumeDelete.After = "not shared with receiver"
	if h.VolumeDelete.After != "" {
		t.Fatal("transition aliased the original delete position")
	}
}

func TestVolumeDeletePositionSweptRequiresAPostWindowPass(t *testing.T) {
	id, _ := ParseVolumeID("00112233445566778899aabbccddeeff")
	raw := strings.Replace(deletePositionGolden, `"phase":"waiting"`, `"phase":"swept"`, 1)
	raw = strings.Replace(raw, `,"next_resweep_ns":105`, "", 1)
	if _, err := DecodeHead([]byte(raw), 9, id); !errors.Is(err, ErrMalformed) {
		t.Fatalf("pre-window pass decoded as swept: %v", err)
	}
	raw = strings.Replace(raw, `"pass_start_ns":100`, `"pass_start_ns":120`, 1)
	if _, err := DecodeHead([]byte(raw), 9, id); err != nil {
		t.Fatal(err)
	}
	raw = strings.Replace(raw, `"pass_start_ns":120`, `"pass_start_ns":99`, 1)
	if _, err := DecodeHead([]byte(raw), 9, id); !errors.Is(err, ErrMalformed) {
		t.Fatalf("pass started before lease end accepted: %v", err)
	}
}

func TestVolumeDeletePositionRestartsAndFinishesOnlyAPostWindowPass(t *testing.T) {
	id, _ := ParseVolumeID("00112233445566778899aabbccddeeff")
	h, err := DecodeHead([]byte(deletePositionGolden), 9, id)
	if err != nil {
		t.Fatal(err)
	}
	p := *h.VolumeDelete
	p.Phase, p.Pass, p.NextResweepNs = RootDir, 0, 0
	state := StateDeleting
	// The initial pass began at lease end 100, then finishes after the window
	// closes at 120. Elapsed time alone cannot make that old pass swept.
	finish := func(now int64) {
		t.Helper()
		for _, phase := range []string{RootDir, SegDir, PoolDir, ListDir} {
			if p.Phase != phase {
				t.Fatalf("phase order changed: %s, want %s", p.Phase, phase)
			}
			p, state, err = p.AdvancePage(state, p.After, true, now)
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	finish(130)
	if state != StateDeleted || p.Phase != SweepPhaseWaiting || p.Pass != 1 || p.NextResweepNs != 120 || p.ResweepStartNs != 100 {
		t.Fatalf("old initial pass counted as swept or reset the window: %+v state=%s", p, state)
	}
	// Reconstruct from bytes, with no old executor state or live timer.
	h.State, h.VolumeDelete = state, &p
	raw, err := h.Encode()
	if err != nil {
		t.Fatal(err)
	}
	h, err = DecodeHead(raw, h.Gen, id)
	if err != nil {
		t.Fatal(err)
	}
	p, err = h.VolumeDelete.BeginResweep(130)
	if err != nil || p.PassStartNs != 130 || p.ResweepStartNs != 100 || p.ResweepUntilNs != 120 {
		t.Fatalf("resume lost its original window: %+v %v", p, err)
	}
	finish(131)
	if p.Phase != SweepPhaseSwept || p.Pass != 2 {
		t.Fatalf("post-window pass did not finish swept: %+v", p)
	}
	if _, err := p.BeginResweep(132); !errors.Is(err, ErrPrecondition) {
		t.Fatalf("swept cursor restarted automatically: %v", err)
	}
}

func TestVolumeDeletePositionRefusesEarlyAndRegressingProgress(t *testing.T) {
	id, _ := ParseVolumeID("00112233445566778899aabbccddeeff")
	h, err := DecodeHead([]byte(deletePositionGolden), 9, id)
	if err != nil {
		t.Fatal(err)
	}
	p := *h.VolumeDelete
	if _, err := p.BeginResweep(104); !errors.Is(err, ErrPrecondition) {
		t.Fatalf("scheduled pass started early: %v", err)
	}
	p, err = p.BeginResweep(105)
	if err != nil {
		t.Fatal(err)
	}
	// A scheduled resweep can also straddle the window. Its end timestamp
	// does not qualify it: a subsequent, newly started full pass is required.
	old := p
	for range 4 {
		old, _, err = old.AdvancePage(StateDeleted, old.After, true, 125)
		if err != nil {
			t.Fatal(err)
		}
	}
	if old.Phase != SweepPhaseWaiting || old.PassStartNs != 105 {
		t.Fatalf("a pre-window resweep counted as swept: %+v", old)
	}
	n := RootName{Hash: Sum([]byte("page cursor"))}.Path()
	p, _, err = p.AdvancePage(StateDeleted, n, false, 106)
	if err != nil || p.After != n {
		t.Fatalf("page cursor not advanced: %+v %v", p, err)
	}
	for _, after := range []string{"", n} {
		if _, _, err := p.AdvancePage(StateDeleted, after, false, 107); !errors.Is(err, ErrPrecondition) {
			t.Fatalf("non-progressing cursor accepted: after=%q err=%v", after, err)
		}
	}
	if _, _, err := p.AdvancePage(StateDeleted, n, true, 104); !errors.Is(err, ErrPrecondition) {
		t.Fatalf("pass clock regressed: %v", err)
	}
}
