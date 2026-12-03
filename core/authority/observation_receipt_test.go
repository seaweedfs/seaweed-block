package authority

import (
	"testing"
	"time"
)

// A slot's silence is measured on the store's own receipt clock: a holder
// whose clock runs 30 s behind the master's (its SentAt is 30 s old on
// arrival) is silent from the receipt, not from its SentAt. A slot the store
// never heard from is silent only from the store's start (a master that just
// started has heard nothing yet). The receipt of the newest accepted report
// moves; another slot's report does not move it.
func TestASlotIsSilentFromItsReceiptOnTheStoresClock(t *testing.T) {
	start := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	now := start
	s := NewObservationStore(FreshnessConfig{FreshnessWindow: 2 * time.Second}, func() time.Time { return now })
	if got := s.Snapshot().SlotSilentSince("s1", "v1", "r1"); !got.Equal(start) {
		t.Fatalf("never heard: silent since %v, want the store's start %v", got, start)
	}
	now = start.Add(10 * time.Second)
	behind := now.Add(-30 * time.Second) // the holder's clock
	if err := s.Ingest(Observation{ServerID: "s1", ObservedAt: behind, Slots: []SlotFact{{VolumeID: "v1", ReplicaID: "r1"}}}); err != nil {
		t.Fatal(err)
	}
	snap := s.Snapshot()
	if got := snap.SlotSilentSince("s1", "v1", "r1"); !got.Equal(now) {
		t.Fatalf("silent since %v, want the receipt %v (not the holder's SentAt %v)", got, now, behind)
	}
	if !snap.EvaluatedAt().Equal(now) {
		t.Fatalf("evaluated at %v, want %v", snap.EvaluatedAt(), now)
	}
	now = start.Add(20 * time.Second)
	if err := s.Ingest(Observation{ServerID: "s2", ObservedAt: now, Slots: []SlotFact{{VolumeID: "v1", ReplicaID: "r2"}}}); err != nil {
		t.Fatal(err)
	}
	if got := s.Snapshot().SlotSilentSince("s1", "v1", "r1"); !got.Equal(start.Add(10 * time.Second)) {
		t.Fatalf("another slot's report moved r1's receipt to %v", got)
	}
	if n := s.GC(time.Second); n == 0 {
		t.Fatal("GC removed nothing")
	}
	if got := s.Snapshot().SlotSilentSince("s1", "v1", "r1"); !got.Equal(start) {
		t.Fatalf("after GC removed s1: silent since %v, want the store's start", got)
	}
}

// GC ages receipts on the store's clock, not on the holder's ObservedAt: a
// holder whose clock runs an hour behind reports now, GC removes its
// observation (its ObservedAt is an hour old), and the slot is still silent
// only from that recent receipt, so a loss is never measured from before it.
func TestGCKeepsARecentReceiptOfASkewedHolder(t *testing.T) {
	start := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	now := start.Add(10 * time.Minute)
	s := NewObservationStore(FreshnessConfig{FreshnessWindow: 2 * time.Second}, func() time.Time { return now })
	now = now.Add(5 * time.Minute) // the receipt comes well after the store's start
	if err := s.Ingest(Observation{ServerID: "s1", ObservedAt: now.Add(-time.Hour), Slots: []SlotFact{{VolumeID: "v1", ReplicaID: "r1"}}}); err != nil {
		t.Fatal(err)
	}
	received := now
	now = now.Add(time.Second)
	if n := s.GC(time.Minute); n != 1 {
		t.Fatalf("GC removed %d observations; want the skewed holder's", n)
	}
	if got := s.Snapshot().SlotSilentSince("s1", "v1", "r1"); !got.Equal(received) {
		t.Fatalf("after GC: silent since %v, want the recent receipt %v", got, received)
	}
}

// LastReceipt is the newest receipt from any server on the store's clock,
// never earlier than the store's start: a store that has heard nothing
// answers its start, and any accepted report moves it.
func TestLastReceiptIsTheNewestReportFromAnyServer(t *testing.T) {
	start := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	now := start
	s := NewObservationStore(FreshnessConfig{FreshnessWindow: 2 * time.Second}, func() time.Time { return now })
	if got := s.Snapshot().LastReceipt(); !got.Equal(start) {
		t.Fatalf("nothing heard: %v, want the store's start %v", got, start)
	}
	now = start.Add(3 * time.Second)
	if err := s.Ingest(Observation{ServerID: "s1", ObservedAt: now.Add(-time.Hour), Slots: []SlotFact{{VolumeID: "v1", ReplicaID: "r1"}}}); err != nil {
		t.Fatal(err)
	}
	now = start.Add(5 * time.Second)
	if err := s.Ingest(Observation{ServerID: "s2", ObservedAt: now, Slots: []SlotFact{{VolumeID: "v1", ReplicaID: "r2"}}}); err != nil {
		t.Fatal(err)
	}
	now = start.Add(9 * time.Second)
	if got := s.Snapshot().LastReceipt(); !got.Equal(start.Add(5 * time.Second)) {
		t.Fatalf("last receipt %v, want the newest one, %v", got, start.Add(5*time.Second))
	}
}
