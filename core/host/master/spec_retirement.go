package master

import (
	"context"
	"fmt"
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
