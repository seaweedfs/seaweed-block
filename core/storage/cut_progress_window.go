package storage

import (
	"context"
	"errors"
	"sync"
	"time"
)

// ErrCutStalled means the cut completed no payload upload during its window.
// It grants neither publication nor readiness; retries retain immutable work.
var ErrCutStalled = errors.New("storage: cut_stalled")

const DefaultCutProgressWindow = 5 * time.Minute
const CutRequestTimeout = 30 * time.Second

type cutWindowKey struct{}
type cutProgressWindow struct {
	mu      sync.Mutex
	last    time.Time
	window  time.Duration
	timer   *time.Timer
	cancel  context.CancelCauseFunc
	stopped bool
}

// WithCutProgressWindow bounds silence, never total cut duration. Nested
// provider/layer calls share the caller's window rather than restarting it.
func WithCutProgressWindow(ctx context.Context, window time.Duration) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Value(cutWindowKey{}).(*cutProgressWindow); ok {
		return ctx, func() {}
	}
	if window <= 0 {
		window = DefaultCutProgressWindow
	}
	c, cancel := context.WithCancelCause(ctx)
	w := &cutProgressWindow{last: time.Now(), window: window, cancel: cancel}
	w.timer = time.AfterFunc(window, func() { w.expire() })
	return context.WithValue(c, cutWindowKey{}, w), func() {
		w.mu.Lock()
		w.stopped = true
		w.timer.Stop()
		w.mu.Unlock()
		cancel(context.Canceled)
	}
}
func (w *cutProgressWindow) expire() {
	w.mu.Lock()
	if w.stopped {
		w.mu.Unlock()
		return
	}
	left := w.window - time.Since(w.last)
	if left > 0 {
		w.timer.Reset(left)
		w.mu.Unlock()
		return
	}
	w.stopped = true
	w.mu.Unlock()
	w.cancel(ErrCutStalled)
}
func reportCompletedCutUpload(ctx context.Context) {
	w, _ := ctx.Value(cutWindowKey{}).(*cutProgressWindow)
	if w == nil {
		return
	}
	w.mu.Lock()
	if w.stopped {
		w.mu.Unlock()
		return
	}
	now := time.Now()
	if now.Sub(w.last) >= w.window {
		w.stopped = true
		w.timer.Stop()
		w.mu.Unlock()
		w.cancel(ErrCutStalled)
		return
	}
	w.last = now
	w.timer.Reset(w.window)
	w.mu.Unlock()
}

// CutWindowError preserves the typed silence cause through storage adapters
// that conventionally return ctx.Err() after joining their canceled workers.
func CutWindowError(ctx context.Context, err error) error {
	if err != nil && !errors.Is(err, ErrCutStalled) && errors.Is(context.Cause(ctx), ErrCutStalled) {
		return errors.Join(err, ErrCutStalled)
	}
	return err
}

// completedCutUpload records one proved payload completion, including a lost
// reply resolved by exact bytes. Immutable reuse does not call this again.
// The series ends only on a confirmed publication; reopening starts a new one.
func (l *chunkLayerImpl) completedCutUpload(ctx context.Context, bytes int) {
	l.cutUploadTotal.Add(1)
	l.cutUploadBytes.Add(int64(bytes))
	reportCompletedCutUpload(ctx)
}

// RunCutRequest bounds one metadata request inside a cut, retrying only its
// own expired calls. It never renews upload progress and leaves non-cut
// callers and ordinary operational failures unchanged.
func RunCutRequest(ctx context.Context, call func(context.Context) error) error {
	if _, ok := ctx.Value(cutWindowKey{}).(*cutProgressWindow); !ok {
		return call(ctx)
	}
	for {
		if err := ctx.Err(); err != nil {
			return CutWindowError(ctx, err)
		}
		step, cancel := context.WithTimeout(ctx, CutRequestTimeout)
		err := call(step)
		expired := errors.Is(step.Err(), context.DeadlineExceeded)
		cancel()
		if !expired || !errors.Is(err, context.DeadlineExceeded) {
			return CutWindowError(ctx, err)
		}
	}
}
