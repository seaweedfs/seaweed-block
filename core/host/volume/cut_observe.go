package volume

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
)

// cutHandles is the server's store of observed manual cuts, made on first use.
func (s *StatusServer) cutHandles() *cutHandles {
	s.cutsOnce.Do(func() { s.cuts = newCutHandles() })
	return s.cuts
}

// cutAnswerWindow is an observed cut's answer window: the request's
// timeoutMs, at most the operation deadline. It bounds the answer, never
// the cut.
func cutAnswerWindow(timeoutMs int64) time.Duration {
	d := chunkstore.DefaultOpDeadline
	if timeoutMs > 0 && timeoutMs < d.Milliseconds() {
		d = time.Duration(timeoutMs) * time.Millisecond
	}
	return d
}

// observedCut admits a manual cut under a handle (CutTime r6) and answers
// within the window: its terminal answer, or in_progress with its cut id and
// sequence for the client to poll. The cut runs on in its own worker,
// bounded only by deadlineNs when it is set. At the volume's handle cap it
// is refused at once: cut_busy, reason handles_full, retryable.
func (s *StatusServer) observedCut(w http.ResponseWriter, r *http.Request, ctl ChunkControl, volumeID string, minLSN uint64, timeoutMs, deadlineNs int64) {
	window := cutAnswerWindow(timeoutMs)
	var deadline time.Time
	if deadlineNs > 0 {
		deadline = time.Unix(0, deadlineNs)
	}
	h, err := s.cutHandles().start(volumeID, window, deadline, func(ctx context.Context) (ChunkCutResponse, error) {
		return ctl.Cut(ctx, volumeID, minLSN)
	})
	if errors.Is(err, errCutHandlesFull) {
		writeChunkJSON(w, http.StatusServiceUnavailable, map[string]any{"code": "cut_busy", "reason": "handles_full", "retryable": true,
			"message": "this volume holds the most observed cuts the holder keeps; retry once one has been answered"})
		return
	}
	if err != nil {
		writeChunkFailure(w, err)
		return
	}
	timer := time.NewTimer(window)
	defer timer.Stop()
	select {
	case <-h.done:
	case <-timer.C:
	case <-r.Context().Done():
		return
	}
	writeCutHandle(w, h)
}

// handleChunkCutStatus answers GET /chunk/cut?volumeID=&cutID= read-only:
// in_progress with the sequence, the terminal answer, or unknown_cut_id for
// an id of another incarnation or one retired after its window.
func (s *StatusServer) handleChunkCutStatus(w http.ResponseWriter, r *http.Request) {
	if !s.chunkAdmit(w, r, http.MethodGet) {
		return
	}
	volumeID, id := r.URL.Query().Get("volumeID"), r.URL.Query().Get("cutID")
	if s.chunkTarget(w, volumeID) == nil {
		return
	}
	h, ok := s.cutHandles().get(volumeID, id)
	if !ok {
		writeChunkJSON(w, http.StatusNotFound, chunkErrorBody{Code: "unknown_cut_id", CutID: id, Message: "this holder does not know the cut id (it restarted, or the cut ended longer ago than its window)"})
		return
	}
	writeCutHandle(w, h)
}

// writeCutHandle writes h's terminal answer with its cut id, or in_progress
// with its sequence.
func writeCutHandle(w http.ResponseWriter, h *cutHandle) {
	res, err, ended := h.answer()
	if !ended {
		writeChunkJSON(w, http.StatusAccepted, map[string]any{"code": "in_progress", "cutID": h.id, "sequence": h.seq.Load()})
		return
	}
	if err != nil {
		status, body := chunkFailure(err)
		body.CutID = h.id
		writeChunkJSON(w, status, body)
		return
	}
	writeChunkJSON(w, http.StatusOK, struct {
		ChunkCutResponse
		CutID string `json:"cutID"`
	}{res, h.id})
}
