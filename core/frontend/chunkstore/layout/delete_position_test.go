package layout

import (
	"bytes"
	"errors"
	"strings"
	"testing"
)

const deletePositionGolden = `{"version":1,"volume_id":"00112233445566778899aabbccddeeff","epoch":0,"holder":"","activity":{"kind":"idle"},"position":0,"state":"deleted","volume_delete":{"generation":7,"phase":"waiting","pass":1,"request_bound_ns":10,"interval_ns":5,"resweep_start_ns":100,"resweep_until_ns":120,"next_resweep_ns":105}}`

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
