package chunkstore

import (
	"context"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"google.golang.org/grpc"
	"testing"
	"testing/synctest"
	"time"
)

type maintenanceDeadlineClient struct {
	filerpb.SeaweedFilerClient
	calls     int
	deadlines []time.Duration
}

func (c *maintenanceDeadlineClient) LookupDirectoryEntry(ctx context.Context, r *filerpb.LookupDirectoryEntryRequest, _ ...grpc.CallOption) (*filerpb.LookupDirectoryEntryResponse, error) {
	c.calls++
	dl, ok := ctx.Deadline()
	if ok {
		c.deadlines = append(c.deadlines, time.Until(dl))
	}
	if c.calls < 3 {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return &filerpb.LookupDirectoryEntryResponse{Entry: &filerpb.Entry{Name: r.Name}}, nil
}
func TestMaintenanceLookupRetriesItsOwnDeadlineWithoutProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		progress := 0
		ctx = layout.WithMaintenanceProgress(ctx, func(layout.MaintenancePosition) { progress++ })
		client := &maintenanceDeadlineClient{}
		sw := &SWFS{fc: client}
		_, err := sw.LookupEntry(ctx, "/v/pool/0", "chunk")
		if err != nil || client.calls != 3 {
			t.Fatalf("request did not retry independently of the pass: calls=%d err=%v", client.calls, err)
		}
		for _, d := range client.deadlines {
			if d != 30*time.Second {
				t.Fatalf("per-call deadline=%v; want 30s", d)
			}
		}
		if progress != 0 {
			t.Fatal("request retries renewed object progress")
		}
	})
}

func TestOrdinaryLookupKeepsItsCallerDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		client := &maintenanceDeadlineClient{calls: 2}
		sw := &SWFS{fc: client}
		if _, err := sw.LookupEntry(ctx, "/v/pool/0", "chunk"); err != nil {
			t.Fatal(err)
		}
		if len(client.deadlines) != 1 || client.deadlines[0] != 3*time.Minute {
			t.Fatalf("non-maintenance request changed: %v", client.deadlines)
		}
	})
}
