package chunkstore

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

type publisherDelayKey struct{}
type pausedPublisherFiler struct {
	Filer
	paused bool
}

func (f *pausedPublisherFiler) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	if ctx.Value(publisherDelayKey{}) == true && name == layout.HeadName && !f.paused {
		f.paused = true
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return f.Filer.LookupEntry(ctx, dir, name)
}

func TestMaintenanceWaitingPublisherRunsBeforeNextBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		cat, ref, st, _ := cleanFixture(t)
		cat.f = &pausedPublisherFiler{Filer: cat.f}
		remote, err := NewLayoutRemote(cat, ref, cleanHolder)
		if err != nil {
			t.Fatal(err)
		}
		g := &cat.cleaningCursor(ref).admission
		release, err := g.batch(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := layout.RunBeginClean(ctx, st, cleanHolder, "first-batch"); err != nil {
			release()
			t.Fatal(err)
		}
		publisher := make(chan error, 1)
		go func() {
			remote.mu.Lock()
			_, err := remote.beginSessionLocked(context.WithValue(ctx, publisherDelayKey{}, true))
			remote.mu.Unlock()
			publisher <- err
		}()
		synctest.Wait() // The cut has registered its mark while the first batch holds.
		g.mu.Lock()
		waiting := g.publishers
		g.mu.Unlock()
		if waiting != 1 {
			release()
			t.Fatalf("publisher mark=%d; want 1", waiting)
		}
		next := make(chan error, 1)
		go func() {
			done, err := g.batch(ctx)
			if err != nil {
				next <- err
				return
			}
			defer done()
			_, err = layout.RunBeginClean(ctx, st, cleanHolder, "second-batch")
			next <- err
		}()
		synctest.Wait()
		if _, err := layout.RunEndClean(ctx, st, cleanHolder, "first-batch", layout.CauseCleanEnd); err != nil {
			release()
			t.Fatal(err)
		}
		release()
		// The publisher is deliberately slow AFTER admission, before its HEAD write.
		// A pause/chance is insufficient: no second batch may enter during this gap.
		time.Sleep(10 * time.Millisecond)
		select {
		case err := <-next:
			t.Fatalf("second batch passed waiting publisher before its write: %v", err)
		default:
		}
		if err := <-publisher; err != nil {
			t.Fatal(err)
		}
		if err := <-next; !errors.Is(err, layout.ErrBusy) {
			t.Fatalf("next begin did not observe publisher's open snapshot: %v", err)
		}
		h, _, err := st.ReadHead(ctx)
		if err != nil || h.Activity != (layout.Activity{Kind: layout.ActSnap, Session: remote.session}) {
			t.Fatalf("publisher did not win: %+v err=%v", h.Activity, err)
		}
		if _, err := layout.RunAbort(ctx, st, cleanHolder, remote.session, layout.CauseSessionRollback); err != nil {
			t.Fatal(err)
		}
		t.Log("waiting same-catalog cut wrote HEAD before the next batch could begin")
	})
}

func TestMaintenanceCancelledPublisherWithdrawsItsMark(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g cleanAdmission
		release, err := g.batch(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		result := make(chan error, 1)
		go func() {
			done, err := g.publisher(ctx)
			if done != nil {
				done()
			}
			result <- err
		}()
		synctest.Wait()
		cancel()
		if err := <-result; !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled publisher: %v", err)
		}
		release()
		done, err := g.batch(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		done()
		g.mu.Lock()
		defer g.mu.Unlock()
		if g.publishers != 0 || g.cleaning {
			t.Fatalf("orphaned admission: publishers=%d cleaning=%v", g.publishers, g.cleaning)
		}
	})
}

func TestMaintenancePublisherWaitKeepsRemoteDeadlineClassification(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cat, ref, st, _ := cleanFixture(t)
		remote, err := NewLayoutRemote(cat, ref, cleanHolder)
		if err != nil {
			t.Fatal(err)
		}
		before, _, err := st.ReadHead(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		g := &cat.cleaningCursor(ref).admission
		release, err := g.batch(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err = remote.Begin(ctx)
		if !errors.Is(err, storage.ErrChunkRemoteUnavailable) || !errors.Is(err, context.DeadlineExceeded) {
			release()
			t.Fatalf("admission wait changed caller classification: %v", err)
		}
		after, _, err := st.ReadHead(context.Background())
		if err != nil || before.Gen != after.Gen {
			release()
			t.Fatalf("cancelled waiter wrote HEAD: err=%v", err)
		}
		g.mu.Lock()
		pending := g.publishers
		g.mu.Unlock()
		release()
		if pending != 0 {
			t.Fatalf("cancelled remote left %d publisher marks", pending)
		}
		session, err := remote.Begin(context.Background())
		if err != nil {
			t.Fatalf("fresh publisher after cancellation: %v", err)
		}
		if _, err := layout.RunAbort(context.Background(), st, cleanHolder, session, layout.CauseSessionRollback); err != nil {
			t.Fatal(err)
		}
	})
}

func TestMaintenanceOwnCutStillCancelsAndJoinsItsCleanerBeforeAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cat, ref, st, _ := cleanFixture(t)
		remote, err := NewLayoutRemote(cat, ref, cleanHolder)
		if err != nil {
			t.Fatal(err)
		}
		release, err := remote.admission.batch(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		cleanCtx, cleanCancel := context.WithCancel(context.Background())
		defer cleanCancel()
		remote.cleaning, remote.cleanCancel, remote.cleanDone = "own-cleaner", cleanCancel, make(chan struct{})
		joined := make(chan struct{})
		go func() {
			<-cleanCtx.Done()
			release()
			remote.mu.Lock()
			remote.cleaning = ""
			close(remote.cleanDone)
			remote.mu.Unlock()
			close(joined)
		}()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		session, err := remote.Begin(ctx)
		if err != nil {
			t.Fatalf("own cut waited on admission without cancelling/joining cleaner: %v", err)
		}
		<-joined
		if cleanCtx.Err() != context.Canceled {
			t.Fatal("own cleaner was not cancelled")
		}
		if _, err := layout.RunAbort(context.Background(), st, cleanHolder, session, layout.CauseSessionRollback); err != nil {
			t.Fatal(err)
		}
	})
}
