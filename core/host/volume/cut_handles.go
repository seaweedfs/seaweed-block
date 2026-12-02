package volume

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// cutHandleCap is the number of manual cut handles one volume retains
// (CutTime r6's N). At the cap a new observed cut is refused at once,
// retryable; no handle is evicted.
const cutHandleCap = 4

// cutHandleSlack is added to a request's answer window to form the client
// window Wc a finished cut's handle is kept for. It is at least the
// observing CLI's own slack, so a still-waiting client has given up on its
// own window before its handle is retired.
const cutHandleSlack = 30 * time.Second

// errCutHandlesFull refuses an observed cut while its volume holds
// cutHandleCap handles.
var errCutHandlesFull = errors.New("handles_full")

// cutHandle is one observed manual cut: it exists from admission, carries
// the count of the cut's completed steps (its sequence), and once the cut
// ends, its terminal answer. It is kept Wc after the end, never dropped on
// sending that answer and never overwritten by a later cut.
type cutHandle struct {
	id    string
	wc    time.Duration
	seq   atomic.Uint64
	done  chan struct{}
	res   ChunkCutResponse
	err   error
	ended time.Time
}

// ended reports whether h's cut has ended, with its answer.
func (h *cutHandle) answer() (ChunkCutResponse, error, bool) {
	select {
	case <-h.done:
		return h.res, h.err, true
	default:
		return ChunkCutResponse{}, nil, false
	}
}

// cutHandles is the holder's in-memory store of observed manual cuts, per
// volume. A holder restart loses it: the ids of another incarnation are
// unknown. Its workers are joined by close.
type cutHandles struct {
	mu     sync.Mutex
	now    func() time.Time
	byVol  map[string]map[string]*cutHandle
	base   context.Context
	stop   context.CancelFunc
	wg     sync.WaitGroup
	closed bool
}

func newCutHandles() *cutHandles {
	base, stop := context.WithCancel(context.Background())
	return &cutHandles{now: time.Now, byVol: map[string]map[string]*cutHandle{}, base: base, stop: stop}
}

// retireLocked drops volume's handles whose cut ended at least Wc ago.
func (s *cutHandles) retireLocked(volume string) {
	now := s.now()
	for id, h := range s.byVol[volume] {
		if _, _, ended := h.answer(); ended && now.Sub(h.ended) >= h.wc {
			delete(s.byVol[volume], id)
		}
	}
}

// start admits an observed manual cut of volume with answer window w, and
// runs cut in a worker the store owns, under the store's context (not the
// request's), bounded only by deadline when it is set. The worker counts the
// cut's completed steps into the handle's sequence and ends the handle with
// the cut's answer. At the cap it refuses with errCutHandlesFull.
func (s *cutHandles) start(volume string, w time.Duration, deadline time.Time, cut func(context.Context) (ChunkCutResponse, error)) (*cutHandle, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return nil, err
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, context.Canceled
	}
	s.retireLocked(volume)
	if len(s.byVol[volume]) >= cutHandleCap {
		s.mu.Unlock()
		return nil, errCutHandlesFull
	}
	h := &cutHandle{id: hex.EncodeToString(b[:]), wc: w + cutHandleSlack, done: make(chan struct{})}
	if s.byVol[volume] == nil {
		s.byVol[volume] = map[string]*cutHandle{}
	}
	s.byVol[volume][h.id] = h
	s.wg.Add(1)
	s.mu.Unlock()
	ctx, cancel := s.base, context.CancelFunc(func() {})
	if !deadline.IsZero() {
		ctx, cancel = context.WithDeadline(ctx, deadline)
	}
	ctx = storage.WithCutStepObserver(ctx, func() { h.seq.Add(1) })
	go func() {
		defer s.wg.Done()
		defer cancel()
		res, err := cut(ctx)
		s.mu.Lock()
		h.res, h.err, h.ended = res, err, s.now()
		close(h.done)
		s.mu.Unlock()
	}()
	return h, nil
}

// get returns volume's handle id, or false: an id of another incarnation,
// or one retired Wc after its cut ended.
func (s *cutHandles) get(volume, id string) (*cutHandle, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.retireLocked(volume)
	h, ok := s.byVol[volume][id]
	return h, ok
}

// close cancels the running cuts and joins their workers within ctx.
func (s *cutHandles) close(ctx context.Context) error {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	s.stop()
	joined := make(chan struct{})
	go func() { s.wg.Wait(); close(joined) }()
	select {
	case <-joined:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
