package chunkstore

import (
	"context"
	"fmt"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestCutVerificationTimeoutRetriesTheIndividualLookup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int64
		var elapsed time.Duration
		_, _, err := c1Cut(t, func(w *c1Remote) func(context.Context, storage.ChunkHeadVersion, storage.ChunkHead) error {
			return func(ctx context.Context, e storage.ChunkHeadVersion, n storage.ChunkHead) error {
				w.ff.slowLookup = func(p string) time.Duration {
					if strings.Contains(p, "/pool/") && calls.Add(1) == 1 {
						return 31 * time.Second
					}
					return 0
				}
				start := time.Now()
				err := w.LayoutRemote.CheckCommit(ctx, e, n)
				elapsed = time.Since(start)
				return err
			}
		})
		if err != nil || elapsed != storage.CutRequestTimeout {
			t.Fatalf("verification call must time out and retry within the cut window: elapsed=%s calls=%d err=%v", elapsed, calls.Load(), err)
		}
	})
}

type deadlineVerificationObjects struct {
	layout.ObjectStore
	calls int
}

func (s *deadlineVerificationObjects) Stat(ctx context.Context, rel string) (layout.ObjectMeta, bool, error) {
	s.calls++
	if s.calls == 1 {
		<-ctx.Done()
		return layout.ObjectMeta{}, false, fmt.Errorf("filer lookup: %w", status.Error(codes.DeadlineExceeded, "lookup expired"))
	}
	return layout.ObjectMeta{Session: "kept"}, true, nil
}
func TestCutVerificationRetriesTheProductionGRPCDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := storage.WithCutProgressWindow(context.Background(), time.Minute)
		defer cancel()
		calls := &deadlineVerificationObjects{}
		meta, found, err := (cutVerificationObjects{calls}).Stat(ctx, "object")
		if err != nil || !found || meta.Session != "kept" || calls.calls != 2 {
			t.Fatalf("GRPC deadline lost retry: meta=%+v found=%t err=%v calls=%d", meta, found, err, calls.calls)
		}
	})
}
