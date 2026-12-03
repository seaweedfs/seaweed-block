package master

import (
	"log"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
)

// fakeReceipts is the observation store's receipt clock: when each replica's
// slot was last received, the replicas reporting at now (live), and now.
type fakeReceipts struct {
	last map[string]time.Time
	live []string
	now  time.Time
}

func (f fakeReceipts) heard(replicaID string) bool {
	for _, r := range f.live {
		if r == replicaID {
			return true
		}
	}
	return false
}

func (f fakeReceipts) SlotSilentSince(_, _, replicaID string) time.Time {
	if f.heard(replicaID) {
		return f.now
	}
	return f.last[replicaID]
}

// LastReceipt is the newest receipt of any slot, as the store's.
func (f fakeReceipts) LastReceipt() time.Time {
	var last time.Time
	for _, t := range f.last {
		if t.After(last) {
			last = t
		}
	}
	if len(f.live) > 0 {
		last = f.now
	}
	return last
}

func (f fakeReceipts) EvaluatedAt() time.Time { return f.now }

// rx is the receipt clock at now with the survivors r2 and r3 reporting.
func rx(last map[string]time.Time, now time.Time) fakeReceipts {
	return fakeReceipts{last: last, live: []string{"r2", "r3"}, now: now}
}

// lossMaster is a bare master whose gate and loss bookkeeping log to buf.
func lossMaster(t *testing.T, p *fenceProbe) (*Host, *lockedBuffer) {
	t.Helper()
	buf := &lockedBuffer{}
	h := &Host{log: log.New(buf, "", 0)}
	h.cfg.Freshness.FreshnessWindow = 2 * time.Second
	h.SetPromotionEvidenceProvider(p)
	return h, buf
}

// silentPrimary is rf3DeadPrimary whose primary r1 the master's flags still
// read as acceptable (reachable, ready, eligible): the CI shape, where the
// primary died between reports.
func silentPrimary() authority.ClusterSnapshot {
	snap := rf3DeadPrimary()
	r1 := &snap.Volumes[0].Slots[0]
	r1.Reachable, r1.ReadyForPrimary = true, true
	return snap
}

var lossPlain = PromotionProbeResult{AckProfile: "sync_quorum", SyncAckKnown: true, Candidates: []PromotionCandidateEvidence{
	{ReplicaID: "r2", Ready: true, DurableLSN: 10},
	{ReplicaID: "r3", Ready: true, DurableLSN: 10},
}}

var lossFenced = fencedAs(
	PromotionCandidateEvidence{ReplicaID: "r2", Ready: true, DurableLSN: 10, Floor: 2, TableValid: true},
	PromotionCandidateEvidence{ReplicaID: "r3", Ready: true, DurableLSN: 10, Floor: 2, TableValid: true})

// tick runs one product-loop tick's loss bookkeeping and gate over snap at now.
func tick(h *Host, snap authority.ClusterSnapshot, last map[string]time.Time, now time.Time) {
	h.notePrimaryLosses(rx(last, now), &snap)
	h.applyPromotionEvidenceGate(&snap)
}

// A primary whose own reports stopped is replaced once the freshness window
// passes on the master's receipt clock, although its slot's flags still read
// acceptable and no report changed: the tick runs a fencing round. One
// window less one millisecond is not enough.
func TestARecordedPrimaryLossReplacesWhileItsFlagsStillReadAcceptable(t *testing.T) {
	t0 := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	p := &fenceProbe{plain: lossPlain, fenced: lossFenced}
	h, buf := lossMaster(t, p)
	last := map[string]time.Time{"r1": t0, "r2": t0, "r3": t0}
	tick(h, silentPrimary(), last, t0) // the master sees the line; r1's last report arrives
	last["r2"], last["r3"] = t0.Add(2*time.Second), t0.Add(2*time.Second)
	tick(h, silentPrimary(), last, t0.Add(2*time.Second-time.Millisecond))
	if l := gateLine(t, buf.String(), "vol-rf3"); !strings.Contains(l, " primary_lost=false decision=keep_current(") || len(p.survivors) != 0 {
		t.Fatalf("inside the window: %q, fenced %v; want keep_current and no round", l, p.survivors)
	}
	tick(h, silentPrimary(), last, t0.Add(2*time.Second))
	if l := gateLine(t, buf.String(), "vol-rf3"); !strings.HasSuffix(l, " primary_lost=true decision=replace(fenced_at=2)") || len(p.survivors) != 2 {
		t.Fatalf("after the window: %q, fenced %v; want a fencing round over r2 and r3", l, p.survivors)
	}
	if !strings.Contains(buf.String(), "volume=vol-rf3 current=r1 epoch=1: primary lost: no report of its slot received for 2s") {
		t.Fatalf("no loss line:\n%s", buf.String())
	}
}

// The probe failing alone (current_known=false) is not loss: with the
// primary's reports still arriving, nothing is fenced (never act on unknown
// while the primary is heard from).
func TestAnUnknownPrimaryThatStillReportsIsKept(t *testing.T) {
	t0 := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	p := &fenceProbe{plain: lossPlain, fenced: lossFenced}
	h, buf := lossMaster(t, p)
	for i := 0; i <= 10; i++ { // 5 s of ticks, r1 reporting every 500 ms
		now := t0.Add(time.Duration(i) * 500 * time.Millisecond)
		tick(h, silentPrimary(), map[string]time.Time{"r1": now, "r2": now, "r3": now}, now)
	}
	if l := gateLine(t, buf.String(), "vol-rf3"); !strings.Contains(l, "current_known=false") || !strings.Contains(l, " primary_lost=false decision=keep_current(") || len(p.survivors) != 0 {
		t.Fatalf("%q, fenced %v; want keep_current and no round", l, p.survivors)
	}
}

// A loss recorded at epoch 1 never acts on the line published at epoch 2:
// the new primary, which reports, is kept. A report that returns after the
// loss was recorded does not clear it within its epoch.
func TestARecordedLossActsOnlyOnItsOwnEpoch(t *testing.T) {
	t0 := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	p := &fenceProbe{plain: lossPlain, fenced: lossFenced}
	h, _ := lossMaster(t, p)
	last := map[string]time.Time{"r1": t0, "r2": t0, "r3": t0}
	h.notePrimaryLosses(rx(last, t0), ptr(silentPrimary()))
	h.notePrimaryLosses(rx(last, t0.Add(2*time.Second)), ptr(silentPrimary()))
	if !h.primaryLostAt("vol-rf3", "r1", 1) {
		t.Fatal("no loss recorded for r1 at epoch 1")
	}
	last["r1"] = t0.Add(2500 * time.Millisecond) // r1 comes back
	h.notePrimaryLosses(rx(last, t0.Add(2500*time.Millisecond)), ptr(silentPrimary()))
	if !h.primaryLostAt("vol-rf3", "r1", 1) {
		t.Fatal("a returning report cleared the loss within its epoch")
	}
	next := silentPrimary()
	next.Volumes[0].Authority = authority.AuthorityBasis{Assigned: true, ReplicaID: "r2", Epoch: 2, EndpointVersion: 1, DataAddr: "d-r2", CtrlAddr: "c-r2"}
	h.notePrimaryLosses(rx(last, t0.Add(3*time.Second)), &next)
	if h.primaryLostAt("vol-rf3", "r2", 2) || h.primaryLostAt("vol-rf3", "r1", 1) {
		t.Fatal("the epoch-1 loss survived the epoch-2 publication")
	}
}

// A line the master has just seen (a new volume, or a master that just
// started) is not silent from before it saw it: no loss until a window after
// the first sighting, then the loss.
func TestALineIsNotSilentBeforeTheMasterSawIt(t *testing.T) {
	t0 := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	h, _ := lossMaster(t, &fenceProbe{plain: lossPlain, fenced: lossFenced})
	never := map[string]time.Time{"r1": t0.Add(-time.Hour)} // last heard an hour ago (or the store's start)
	h.notePrimaryLosses(rx(never, t0), ptr(silentPrimary()))
	if h.primaryLostAt("vol-rf3", "r1", 1) {
		t.Fatal("a line was lost at its first sighting")
	}
	h.notePrimaryLosses(rx(never, t0.Add(2*time.Second-time.Millisecond)), ptr(silentPrimary()))
	if h.primaryLostAt("vol-rf3", "r1", 1) {
		t.Fatal("lost inside a window of the first sighting")
	}
	h.notePrimaryLosses(rx(never, t0.Add(2*time.Second)), ptr(silentPrimary()))
	if !h.primaryLostAt("vol-rf3", "r1", 1) {
		t.Fatal("not lost a window after the first sighting")
	}
}

// Under a profile where the primary acknowledges alone (best_effort), a lost
// primary is held, typed, and not fenced.
func TestALostPrimaryUnderBestEffortIsHeld(t *testing.T) {
	t0 := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	plain := lossPlain
	plain.AckProfile = "best_effort"
	p := &fenceProbe{plain: plain, fenced: lossFenced}
	h, buf := lossMaster(t, p)
	last := map[string]time.Time{"r1": t0, "r2": t0, "r3": t0}
	tick(h, silentPrimary(), last, t0)
	tick(h, silentPrimary(), last, t0.Add(2*time.Second))
	if !strings.Contains(buf.String(), "ack_profile=best_effort: no automatic failover") || len(p.survivors) != 0 {
		t.Fatalf("best_effort loss: fenced %v, log:\n%s", p.survivors, buf.String())
	}
}

func ptr(s authority.ClusterSnapshot) *authority.ClusterSnapshot { return &s }

// A lost primary with no ready survivor still reaches the gate, which
// records the too-few verdict (no candidate to fence), instead of the tick
// skipping a volume whose primary the flags read as acceptable.
func TestALostPrimaryWithNoReadySurvivorEndsTooFew(t *testing.T) {
	t0 := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	plain := PromotionProbeResult{AckProfile: "sync_quorum", SyncAckKnown: true, Candidates: []PromotionCandidateEvidence{
		{ReplicaID: "r2", DurableLSN: 10},
		{ReplicaID: "r3", DurableLSN: 10},
	}}
	p := &fenceProbe{plain: plain, fenced: lossFenced}
	h, buf := lossMaster(t, p)
	notReady := func() authority.ClusterSnapshot {
		snap := silentPrimary()
		for i := 1; i < 3; i++ {
			snap.Volumes[0].Slots[i].ReadyForPrimary = false
		}
		return snap
	}
	last := map[string]time.Time{"r1": t0, "r2": t0, "r3": t0}
	tick(h, notReady(), last, t0)
	tick(h, notReady(), last, t0.Add(2*time.Second))
	if l := gateLine(t, buf.String(), "vol-rf3"); !strings.HasSuffix(l, " primary_lost=true decision=replace(no_candidate_to_fence)") || len(p.survivors) != 0 {
		t.Fatalf("%q, fenced %v; want the too-few verdict and no round", l, p.survivors)
	}
}

// A master pause (its own loop gap longer than the window) leaves every
// primary's last receipt old at the first tick after it; that is the
// master's silence, not the primaries': a primary that still reports is never
// lost (NoLossOfReporting), and nothing is fenced.
func TestAMasterPauseNeverFencesAPrimaryThatStillReports(t *testing.T) {
	t0 := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	p := &fenceProbe{plain: lossPlain, fenced: lossFenced}
	h, buf := lossMaster(t, p)
	all := []string{"r1", "r2", "r3"}
	last := map[string]time.Time{"r1": t0, "r2": t0, "r3": t0}
	tick(h, silentPrimary(), last, t0)
	// The master's process pauses 10 s. At the first tick after it the
	// survivors' queued reports are already in, r1's is not yet: ingest
	// looks fresh, but r1's receipt is 10 s old.
	resume := t0.Add(10 * time.Second)
	h.notePrimaryLosses(rx(last, resume), ptr(silentPrimary()))
	snap := silentPrimary()
	h.applyPromotionEvidenceGate(&snap)
	for i := 1; i <= 8; i++ { // then every primary reports again
		now := resume.Add(time.Duration(i) * 500 * time.Millisecond)
		h.notePrimaryLosses(fakeReceipts{last: last, live: all, now: now}, ptr(silentPrimary()))
		snap := silentPrimary()
		h.applyPromotionEvidenceGate(&snap)
	}
	if h.primaryLostAt("vol-rf3", "r1", 1) || len(p.survivors) != 0 {
		t.Fatalf("a master pause fenced a primary that reports (fenced %v)", p.survivors)
	}
	if !strings.Contains(buf.String(), "the master's own loop paused 10s") {
		t.Fatalf("the pause was not logged:\n%s", buf.String())
	}
}

// A primary that died during the master's pause is lost only a full window
// after the resume, and then replaced.
func TestAPrimaryThatDiedDuringAPauseIsLostAWindowAfterTheResume(t *testing.T) {
	t0 := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	p := &fenceProbe{plain: lossPlain, fenced: lossFenced}
	h, _ := lossMaster(t, p)
	last := map[string]time.Time{"r1": t0, "r2": t0, "r3": t0}
	tick(h, silentPrimary(), last, t0)
	resume := t0.Add(10 * time.Second)
	h.notePrimaryLosses(rx(last, resume), ptr(silentPrimary()))
	for i := 1; i <= 3; i++ { // the survivors report; r1 is dead
		h.notePrimaryLosses(rx(last, resume.Add(time.Duration(i)*500*time.Millisecond)), ptr(silentPrimary()))
	}
	h.notePrimaryLosses(rx(last, resume.Add(2*time.Second-time.Millisecond)), ptr(silentPrimary()))
	if h.primaryLostAt("vol-rf3", "r1", 1) {
		t.Fatal("lost inside a window of the resume")
	}
	tick(h, silentPrimary(), last, resume.Add(2*time.Second))
	if !h.primaryLostAt("vol-rf3", "r1", 1) || len(p.survivors) != 2 {
		t.Fatalf("not lost and fenced a window after the resume (fenced %v)", p.survivors)
	}
}

// An ingest gap (no report accepted from any server for the window, the
// loop still ticking: a blocked heartbeat handler) restarts every silence
// clock too: no primary is lost during it, and a dead primary is lost only a
// window after reports are accepted again.
func TestAnIngestGapRestartsEverySilenceClock(t *testing.T) {
	t0 := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	p := &fenceProbe{plain: lossPlain, fenced: lossFenced}
	h, buf := lossMaster(t, p)
	last := map[string]time.Time{"r1": t0, "r2": t0, "r3": t0}
	tick(h, silentPrimary(), last, t0)
	var now time.Time
	for i := 1; i <= 10; i++ { // 5 s of ticks, nothing ingested
		now = t0.Add(time.Duration(i) * 500 * time.Millisecond)
		h.notePrimaryLosses(fakeReceipts{last: last, now: now}, ptr(silentPrimary()))
	}
	if h.primaryLostAt("vol-rf3", "r1", 1) {
		t.Fatal("a primary was lost during an ingest gap")
	}
	if !strings.Contains(buf.String(), "no report accepted from any server for 2s or more") {
		t.Fatalf("the ingest gap was not logged:\n%s", buf.String())
	}
	gapEnd := now             // the last tick of the gap restarted the clocks
	for i := 1; i <= 3; i++ { // reports accepted again: the survivors, not r1
		h.notePrimaryLosses(rx(last, gapEnd.Add(time.Duration(i)*500*time.Millisecond)), ptr(silentPrimary()))
	}
	h.notePrimaryLosses(rx(last, gapEnd.Add(2*time.Second-time.Millisecond)), ptr(silentPrimary()))
	if h.primaryLostAt("vol-rf3", "r1", 1) {
		t.Fatal("lost inside a window of the ingest gap's end")
	}
	h.notePrimaryLosses(rx(last, gapEnd.Add(2*time.Second)), ptr(silentPrimary()))
	if !h.primaryLostAt("vol-rf3", "r1", 1) {
		t.Fatal("not lost a window after the ingest gap's end")
	}
}
