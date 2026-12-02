package layout

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// DeleteSweepPolicy supplies admitted request bounds, not a guess from the
// duration of a deletion. Persisted policy wins on every later invocation.
type DeleteSweepPolicy struct {
	RequestBound time.Duration
	Interval     time.Duration
	Now          func() time.Time
}

func (p DeleteSweepPolicy) position(generation uint64) (VolumeDeletePosition, error) {
	if p.Now == nil {
		return VolumeDeletePosition{}, ErrMalformed
	}
	now := p.Now().UnixNano()
	next := VolumeDeletePosition{Generation: generation, Phase: RootDir,
		RequestBoundNs: int64(p.RequestBound), IntervalNs: int64(p.Interval),
		PassStartNs: now, ResweepStartNs: now}
	if now <= 0 || p.RequestBound <= 0 || int64(p.RequestBound) > (1<<63-1-now)/2 {
		return next, ErrMalformed
	}
	next.ResweepUntilNs = now + 2*int64(p.RequestBound)
	return next, next.check(StateDeleting)
}

const DeletePageLimit = 128

// DeletePage is a bounded, ordered listing in the current phase. After is
// the last examined canonical path, or the input cursor for an empty page.
// Exhausted proves this phase ended, never that a time window is complete.
type DeletePage struct {
	Objects   []string
	After     string
	Exhausted bool
}

// DeleteVolumePage performs at most one listing page and persists its cursor
// only after all conditional effects succeed. Its ordering is the same as
// DeleteVolume. No receipt or previous executor's memory is needed to resume.
func DeleteVolumePage(ctx context.Context, st HeadStore, auth DeleteAuthority, id VolumeID, sources []HeadStore, os ObjectStore, policy DeleteSweepPolicy, list func(context.Context, VolumeDeletePosition) (DeletePage, error)) (Head, error) {
	if os == nil || list == nil || policy.Now == nil {
		return Head{}, ErrMalformed
	}
	identity, found, err := st.ReadHead(ctx)
	if err != nil {
		return Head{}, err
	}
	if !found {
		return Head{}, ErrHeadAbsent
	}
	if identity.VolumeID != id {
		return Head{}, ErrIdentity
	}
	if identity.Version < HeadVersion1 && FormatLevelOf(ctx) < 1 {
		return Head{}, ErrFormatLevelBelowHeadVersion
	}
	if identity.VolumeDelete == nil {
		if auth == nil {
			return Head{}, ErrMalformed
		}
		// Reject an invalid policy before acquiring permanent authority. This
		// sample is discarded; RunMarkDeleting samples again after lease end.
		if _, err := policy.position(identity.Gen + 1); err != nil {
			return Head{}, err
		}
		if err := auth.Reserve(ctx); err != nil {
			return Head{}, err
		}
	}
	h := identity
	if identity.VolumeDelete == nil {
		h, err = RunMarkDeleting(ctx, st, auth, policy)
		if err != nil {
			return Head{}, err
		}
	}
	if h.VolumeID != id || h.VolumeDelete == nil {
		return Head{}, ErrIdentity
	}
	if err := h.VolumeDelete.check(h.State); err != nil {
		return Head{}, err
	}
	for _, source := range sources {
		if _, err := RunReleaseDependent(ctx, source, id); err != nil {
			return Head{}, err
		}
	}
	before := *h.VolumeDelete
	if before.Phase == SweepPhaseSwept {
		return h, nil
	}
	if before.Phase == SweepPhaseWaiting {
		if policy.Now().UnixNano() < before.NextResweepNs {
			return h, nil
		}
		next, err := before.BeginResweep(policy.Now().UnixNano())
		if err != nil {
			return Head{}, err
		}
		return persistDeleteProgress(ctx, st, h.State, before, h.State, next)
	}
	page, err := list(ctx, before)
	if err != nil {
		return Head{}, err
	}
	if len(page.Objects) > DeletePageLimit {
		return Head{}, fmt.Errorf("%w: delete listing exceeded its page limit", ErrMalformed)
	}
	last := before.After
	for _, rel := range page.Objects {
		if err := checkDeleteAfter(before.Phase, rel); err != nil || rel <= last {
			return Head{}, ErrMalformed
		}
		last = rel
	}
	if page.After < last || len(page.Objects) > 0 && page.After != last {
		return Head{}, ErrMalformed
	}
	// Validate the proposed cursor before any effect; validate again inside
	// the conditional HEAD transition after every effect has succeeded.
	next, state, err := before.AdvancePage(h.State, page.After, page.Exhausted, policy.Now().UnixNano())
	if err != nil {
		return Head{}, err
	}
	for _, rel := range page.Objects {
		if err := os.DeleteOfVolume(ctx, rel, id); err != nil && !errors.Is(err, ErrPrecondition) && !errors.Is(err, ErrMissing) {
			return Head{}, err
		}
	}
	return persistDeleteProgress(ctx, st, h.State, before, state, next)
}

func persistDeleteProgress(ctx context.Context, st HeadStore, beforeState string, before VolumeDeletePosition, state string, next VolumeDeletePosition) (Head, error) {
	h, err := runTransition(ctx, st, CauseDeleteProgress, func(h Head) (Head, bool, error) {
		if h.State != beforeState || h.VolumeDelete == nil || *h.VolumeDelete != before {
			return Head{}, false, ErrPrecondition
		}
		h = h.clone()
		h.State, h.VolumeDelete = state, &next
		return h, true, nil
	})
	if err == nil {
		return h, nil
	}
	// Settle a lost CAS reply only from exactly the proposed durable facts.
	observed, found, readErr := st.ReadHead(ctx)
	if readErr == nil && found && observed.State == state && observed.VolumeDelete != nil && *observed.VolumeDelete == next {
		return observed, nil
	}
	return Head{}, err
}
