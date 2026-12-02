package durable

import (
	"context"
	"errors"
	"fmt"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"testing"
	"testing/synctest"
	"time"
)

// Exercises the running provider loop and its public pass result, not a timer alone.
func TestMaintenanceProgressingPastOneMinuteCompletes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		layer := maintenanceStubLayer{}
		slot := &maintenanceSlot{}
		p := &DurableProvider{volumes: map[string]*volHandle{"v1": {chunk: layer, maintenance: slot}}, cfg: ProviderConfig{
			ChunkMaintenanceInterval: time.Hour, ChunkMaintenanceTimeout: time.Minute,
			ChunkMaintenance: func(ctx context.Context, _ string) error {
				for i := 0; i < 6; i++ {
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(15 * time.Second):
					}
					layout.ReportMaintenanceObject(ctx, fmt.Sprintf("v1/pool/%d", i))
				}
				return nil
			},
		}}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		kick := make(chan struct{}, 1)
		go func() {
			defer close(done)
			p.chunkMaintenanceLoop(ctx, "v1", layer, func() bool { return true }, kick, nil)
		}()
		defer func() { cancel(); <-done }()
		kick <- struct{}{}
		time.Sleep(95 * time.Second)
		synctest.Wait()
		got := slot.status()
		if got.PassesOK < 1 || got.InProgress || got.LastPass.Processed != 6 {
			t.Fatalf("progressing 90s pass must complete beyond the 1min window: %+v", got)
		}
	})
}

func TestMaintenanceRepeatedObjectDoesNotHideAStall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		err := maintenancePass(context.Background(), maintenanceStubLayer{}, func() bool { return true }, time.Minute, func(ctx context.Context) error {
			layout.ReportMaintenanceObject(ctx, "v1/pool/one")
			for {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(10 * time.Second):
					layout.ReportMaintenanceObject(ctx, "v1/pool/one")
				}
			}
		})
		if !errors.Is(err, ErrMaintenanceNoProgress) || time.Since(start) != time.Minute {
			t.Fatalf("repeated object renewed stall: elapsed=%v err=%v", time.Since(start), err)
		}
	})
}

func TestMaintenanceSilentPassReturnsTypedNoProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		err := maintenancePass(context.Background(), maintenanceStubLayer{}, func() bool { return true }, time.Minute, func(ctx context.Context) error {
			<-ctx.Done()
			layout.ReportMaintenanceObject(ctx, "late/object")
			// Even a late completion and a callback that loses its cancellation error cannot report success.
			return nil
		})
		if !errors.Is(err, ErrMaintenanceNoProgress) || time.Since(start) != time.Minute {
			t.Fatalf("silent pass: elapsed=%v err=%v", time.Since(start), err)
		}
	})
}
