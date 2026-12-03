package master

import "testing"

// A replica's recorded store becomes the holder's expected store only once
// the volume's creation has ended: while initial replicas still wait, or
// before the first ready answer, the volume may still create its stores.
func TestEndedStoreOnlyAfterCreationEnded(t *testing.T) {
	const id = "00112233445566778899aabbccddeeff"
	for _, tc := range []struct {
		name  string
		rec   attestedStores
		ended bool
	}{
		{"initial replicas waiting", attestedStores{Stores: map[string]string{"r1": id}, Initial: []string{"r1", "r2"}}, false},
		{"awaiting first ready", attestedStores{Stores: map[string]string{"r1": id}, AwaitingFirstReady: true}, false},
		{"creation ended", attestedStores{Stores: map[string]string{"r1": id}}, true},
		{"ended, replica without a store", attestedStores{Stores: map[string]string{"r2": id}}, false},
	} {
		s := &storeAttestations{vols: map[string]attestedStores{"v1": tc.rec}}
		got, ok := s.endedStore("v1", "r1")
		if ok != tc.ended || (ok && got.IsZero()) {
			t.Fatalf("%s: %x %v, want ended=%v", tc.name, got, ok, tc.ended)
		}
	}
	if _, ok := (&storeAttestations{vols: map[string]attestedStores{}}).endedStore("v1", "r1"); ok {
		t.Fatal("a volume with no record has an ended store")
	}
}
