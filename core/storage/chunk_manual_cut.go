package storage

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync"
)

// CutBusyError identifies the current capture owner, or a full handle table.
// Neither refusal admits work or evicts an earlier answer.
type CutBusyError struct {
	CutID  string
	Reason string
}

func (e *CutBusyError) Error() string {
	return fmt.Sprintf("storage: cut_busy: %s (%s)", e.Reason, e.CutID)
}

// captureMutex publishes the lock's identity atomically with its ownership.
// A failed manual admission can therefore name the holder without a gap
// between acquiring a mutex and recording its owner. Internal callers wait
// as before; only a manual caller uses tryManual.
type captureMutex struct {
	mu      sync.Mutex
	changed *sync.Cond
	held    bool
	id      string
}

func (m *captureMutex) Lock() {
	m.mu.Lock()
	if m.changed == nil {
		m.changed = sync.NewCond(&m.mu)
	}
	for m.held {
		m.changed.Wait()
	}
	m.held = true
	m.id = rand.Text()
	m.mu.Unlock()
}
func (m *captureMutex) TryLock() bool { ok, _ := m.tryManual(""); return ok }
func (m *captureMutex) tryManual(id string) (bool, string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.held {
		return false, m.id
	}
	if id == "" {
		id = rand.Text()
	}
	m.held = true
	m.id = id
	return true, id
}
func (m *captureMutex) Unlock() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.held {
		panic("storage: unlock of free capture mutex")
	}
	m.held = false
	m.id = ""
	if m.changed != nil {
		m.changed.Broadcast()
	}
}

// AdmitManualChunkCut reserves the capture lock without waiting. Its returned
// function must be invoked exactly once, also on cancellation, to join and
// release the reservation. Scheduled cuts use their existing waiting path.
func AdmitManualChunkCut(ctx context.Context, layer ChunkLayer, id string) (func(context.Context) (ChunkCutResult, error), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	l, ok := layer.(*chunkLayerImpl)
	if !ok {
		return nil, errors.New("storage: manual cut admission unsupported")
	}
	if id == "" {
		return nil, errors.New("storage: manual cut requires an identity")
	}
	if ok, running := l.capMu.tryManual(id); !ok {
		return nil, &CutBusyError{CutID: running, Reason: "capture_held"}
	}
	return func(ctx context.Context) (ChunkCutResult, error) {
		defer l.unlockCap()
		ctx, stop := WithCutProgressWindow(ctx, DefaultCutProgressWindow)
		defer stop()
		if err := ctx.Err(); err != nil {
			return ChunkCutResult{}, CutWindowError(ctx, err)
		}
		r, err := l.captureLocked(ctx, false)
		return r, CutWindowError(ctx, err)
	}, nil
}
