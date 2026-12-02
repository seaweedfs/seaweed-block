package chunkstore

import (
	"context"
	"github.com/seaweedfs/seaweed-block/core/storage"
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
