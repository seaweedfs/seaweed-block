package durable_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

type firstWriteStorage struct {
	storage.LogicalStorage
	write func(context.Context) error
	read  func(context.Context) error
	calls int
}

func (s *firstWriteStorage) WriteContext(ctx context.Context, lba uint32, data []byte) (uint64, error) {
	s.calls++
	if s.write != nil {
		if err := s.write(ctx); err != nil {
			return 0, err
		}
	}
	return s.LogicalStorage.Write(lba, data)
}

func (s *firstWriteStorage) ReadContext(ctx context.Context, lba uint32) ([]byte, error) {
	if s.read != nil {
		if err := s.read(ctx); err != nil {
			return nil, err
		}
	}
	return s.LogicalStorage.Read(lba)
}

// Readiness admits a command; it does not reserve WAL capacity or promise that
// its deadline or a required replica acknowledgement will succeed. Exercise the
// real adapter and NVMe mapper together, keeping the distinguishing Reason.
func TestFirstWriteAfterReadyCompletionPaths(t *testing.T) {
	deadline := func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
	for _, tc := range []struct {
		name      string
		setup     func(*durable.StorageBackend, *firstWriteStorage)
		timed     bool
		expired   bool
		partial   bool
		gateMoves bool
		sc        uint8
		reason    string
		calls     int
	}{
		{name: "healthy", sc: nvme.SCSuccess, calls: 1},
		{name: "wal-pressure", setup: func(_ *durable.StorageBackend, s *firstWriteStorage) {
			s.write = func(context.Context) error { return storage.ErrWALPressureTimeout }
		}, sc: nvme.SCNamespaceNotReady, reason: storage.ErrWALPressureTimeout.Error(), calls: 1},
		{name: "held-storage-deadline", timed: true, setup: func(_ *durable.StorageBackend, s *firstWriteStorage) {
			s.write = deadline
		}, sc: nvme.SCNamespaceNotReady, reason: "context deadline exceeded", calls: 1},
		{name: "arrival-budget-expired", expired: true, sc: nvme.SCNamespaceNotReady, reason: "chunk attachment readiness", calls: 0},
		{name: "required-observer-deadline", timed: true, setup: func(b *durable.StorageBackend, _ *firstWriteStorage) {
			b.SetWriteObserver(writeObserverFunc{observe: func(ctx context.Context, _ uint32, _ uint64, _ []byte) error { return deadline(ctx) }})
			b.SetWriteAckPolicy(durable.WriteAckRequireObserverAck)
		}, sc: nvme.SCNamespaceNotReady, reason: durable.ErrReplicationAckUnavailable.Error(), calls: 1},
		{name: "partial-rmw-hydration", timed: true, partial: true, setup: func(_ *durable.StorageBackend, s *firstWriteStorage) {
			s.read = func(ctx context.Context) error { return errors.Join(storage.ErrChunkHydrationPending, deadline(ctx)) }
		}, sc: nvme.SCNamespaceNotReady, reason: "chunk hydration pending", calls: 0},
		{name: "readiness-withdrawn", gateMoves: true, setup: func(b *durable.StorageBackend, _ *firstWriteStorage) {
			b.SetOperational(false, "admission withdrawn after status observation")
		}, sc: nvme.SCNamespaceNotReady, reason: "admission withdrawn", calls: 0},
		{name: "precopy-pause", timed: true, gateMoves: true, setup: func(b *durable.StorageBackend, _ *firstWriteStorage) {
			resume, err := b.BeginPrecopyPause(context.Background())
			if err != nil {
				panic(err)
			}
			t.Cleanup(resume)
		}, sc: nvme.SCNamespaceNotReady, reason: "chunk attachment readiness", calls: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1}
			s := &firstWriteStorage{LogicalStorage: storage.NewBlockStore(8, 4096)}
			b := durable.NewStorageBackend(s, newStubView(healthyProj(id)), id)
			b.SetOperational(true, "ready")
			if err := b.AdmitsIO(); err != nil {
				t.Fatalf("initial FrontendPrimaryReady: %v", err)
			}
			if tc.setup != nil {
				tc.setup(b, s)
			}
			if !tc.gateMoves {
				if err := b.AdmitsIO(); err != nil {
					t.Fatalf("immediate pre-write readiness: %v", err)
				}
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tc.timed {
				cancel()
				ctx, cancel = context.WithTimeout(context.Background(), 20*time.Millisecond)
				defer cancel()
			}
			if tc.expired {
				cancel()
				ctx, cancel = context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
				defer cancel()
			}
			blockSize, slba := uint32(4096), uint64(0)
			if tc.partial {
				blockSize, slba = 512, 1
			}
			h := nvme.NewIOHandler(nvme.HandlerConfig{Backend: b, BlockSize: blockSize, VolumeSize: 8 * 4096})
			start := time.Now()
			got := h.Handle(ctx, nvme.IOCommand{Opcode: 1, NSID: 1, SLBA: slba, NLB: 1, Data: make([]byte, blockSize)})
			t.Logf("ready observed; completion=%#x storage_calls=%d elapsed=%s reason=%q", nvme.MakeStatusField(got.SCT, got.SC, false), s.calls, time.Since(start), got.Reason)
			if got.SC != tc.sc || got.SCT != nvme.SCTGeneric || s.calls != tc.calls || !strings.Contains(got.Reason, tc.reason) {
				t.Fatalf("completion=%+v calls=%d; want SC=%#x calls=%d reason containing %q", got, s.calls, tc.sc, tc.calls, tc.reason)
			}
			if !tc.gateMoves {
				if err := b.AdmitsIO(); err != nil {
					t.Fatalf("post-completion readiness changed: %v", err)
				}
			}
		})
	}
}
