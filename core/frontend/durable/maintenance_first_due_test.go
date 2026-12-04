package durable

import (
	"context"
	"testing"
	"time"
)

// The maintenance status names when the first pass is due, so a check can tell
// "not yet due" from overdue: with the shipped hour-long interval it is one
// interval after the loop starts, and it clears once a pass has ended.
func TestMaintenanceStatusNamesWhenTheFirstPassIsDue(t *testing.T) {
	layer := maintenanceStubLayer{}
	slot := &maintenanceSlot{}
	c := &countingPass{n: make(chan int, 8)}
	p := &DurableProvider{volumes: map[string]*volHandle{"v1": {chunk: layer, maintenance: slot}},
		cfg: ProviderConfig{ChunkMaintenanceInterval: time.Hour, ChunkMaintenance: c.run}}
	kick := make(chan struct{}, 1)
	before := time.Now()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.chunkMaintenanceLoop(ctx, "v1", layer, func() bool { return true }, kick, nil)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("the maintenance loop did not stop")
		}
	})
	deadline := time.Now().Add(5 * time.Second)
	for slot.status().FirstDueNs == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	after := time.Now()
	due := slot.status().FirstDueNs
	if due < before.Add(time.Hour).UnixNano() || due > after.Add(time.Hour).UnixNano() {
		t.Fatalf("firstDueNs %d; want one interval (1h) after the loop started, between %d and %d", due, before.Add(time.Hour).UnixNano(), after.Add(time.Hour).UnixNano())
	}
	if st := slot.status(); st.LastPass != nil || st.PassesOK != 0 {
		t.Fatalf("a pass before any was due: %+v", st)
	}
	kick <- struct{}{}
	c.next(t, 5*time.Second)
	deadline = time.Now().Add(5 * time.Second)
	for slot.status().LastPass == nil && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if st := slot.status(); st.LastPass == nil || st.FirstDueNs != 0 {
		t.Fatalf("after the first pass: %+v; want the pass recorded and firstDueNs cleared", st)
	}
}
