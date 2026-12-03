package master

import (
	"context"
	"errors"
	"fmt"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"time"
)

// PruneUnusedSpecPlacements removes only placement-only entries at startup.
// A volume record, authority line, binding, reservation or uncertain authority
// recovery keeps the entry. No controller or RPC may run during this step.
func (h *Host) PruneUnusedSpecPlacements(ctx context.Context, desired []string) error {
	h.workspaceMu.Lock()
	defer h.workspaceMu.Unlock()
	if h.started.Load() {
		return fmt.Errorf("spec placement cleanup requires a host that has not started")
	}
	stores := h.Lifecycle()
	if stores == nil {
		return fmt.Errorf("spec placement cleanup requires lifecycle stores")
	}
	if len(h.Publisher().LoadErrors()) != 0 {
		return nil
	}
	keep := make(map[string]bool, len(desired))
	for _, id := range desired {
		keep[id] = true
	}
	h.specDesired = keep
	for _, p := range stores.Placements.ListPlacements() {
		if err := ctx.Err(); err != nil {
			return err
		}
		id := p.VolumeID
		if keep[id] || stores.Deletions.Reserved(id) {
			continue
		}
		if _, exists := stores.Volumes.GetVolume(id); exists {
			continue
		}
		if _, exists := h.Publisher().VolumeAuthorityLine(id); exists {
			continue
		}
		if _, bound, err := stores.WorkspaceBindings.Get(id); err != nil {
			return err
		} else if bound {
			continue
		}
		if err := stores.Placements.DeletePlacement(id); err != nil {
			return err
		}
	}
	return nil
}

// ReconcileDeletedSpecVolumes checks the master's lease barrier BEFORE each
// bounded HEAD read. No cached or pre-barrier HEAD can authorize retirement.
func (h *Host) ReconcileDeletedSpecVolumes(ctx context.Context) error {
	stores := h.Lifecycle()
	if stores == nil || h.cfg.LayoutReadHead == nil {
		return nil
	}
	// Only extant volume records need remote reads. Retirement removes its
	// record last, so a crash between local removals remains discoverable.
	for _, rec := range stores.Volumes.ListVolumes() {
		id := rec.Spec.VolumeID
		if !stores.Deletions.CommittedSnapshot(id) {
			continue
		}
		if err := h.Publisher().NoLiveWorkspaceLease(ctx, id); err != nil {
			continue
		}
		readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		head, err := h.cfg.LayoutReadHead(readCtx, rec.Spec)
		cancel()
		absent := errors.Is(err, layout.ErrHeadAbsent)
		if err != nil && !absent {
			continue
		}
		state := head.State
		if absent {
			err = nil
			state = layout.StateDeleted
		}
		if state != layout.StateDeleting && state != layout.StateDeleted {
			continue
		}
		h.noWork.Store(id, state)
		h.workspaceMu.Lock()
		retire := h.specDesired != nil && !h.specDesired[id] && state == layout.StateDeleted
		if retire {
			// Recheck permanent local guards under the lock used by all lifecycle
			// writers. Remote HEAD is monotone after the lease barrier/reservation.
			if !stores.Deletions.CommittedSnapshot(id) {
				h.workspaceMu.Unlock()
				continue
			}
			err = h.Publisher().RetireDeletedWorkspace(ctx, id)
			if err == nil {
				err = stores.Placements.DeletePlacement(id)
			}
			if err == nil {
				err = stores.WorkspaceBindings.DeleteVolume(id)
			}
			if err == nil {
				err = stores.Volumes.DeleteVolume(id)
			}
			if err == nil {
				h.noWork.Delete(id)
				h.log.Printf("blockmaster: retired spec-removed volume metadata volume=%q head_state=%s reservation=committed", id, state)
			}
		}
		h.workspaceMu.Unlock()
		if err != nil {
			return err
		}
	}
	return nil
}
