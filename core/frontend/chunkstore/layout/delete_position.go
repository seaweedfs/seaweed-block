package layout

import (
	"fmt"
	"math"
	"strings"
)

// VolumeDeletePosition belongs to the enclosing full VolumeID. Generation
// identifies the first deleting HEAD write; Pass prevents an old cursor
// matching a later resweep. Swept is non-terminal: late orphans can remain.
// ResweepStartNs is the time no live holder lease was observed, persisted
// before the initial sweep, never the later time "deleted" was recorded.
type VolumeDeletePosition struct {
	Generation     uint64 `json:"generation"`
	Phase          string `json:"phase"`
	After          string `json:"after,omitempty"`
	Pass           uint64 `json:"pass"`
	RequestBoundNs int64  `json:"request_bound_ns"`
	IntervalNs     int64  `json:"interval_ns"`
	PassStartNs    int64  `json:"pass_start_ns"`
	ResweepStartNs int64  `json:"resweep_start_ns,omitempty"`
	ResweepUntilNs int64  `json:"resweep_until_ns,omitempty"`
	NextResweepNs  int64  `json:"next_resweep_ns,omitempty"`
}

const (
	SweepPhaseWaiting = "waiting"
	SweepPhaseSwept   = "swept"
)

// AdvancePage computes the cursor after a successful, bounded page of
// effects. The executor must persist this with a CAS against the exact
// position whose effects it performed. A failed effect must not call it.
// finished means the lister proved the current directory phase exhausted.
func (p VolumeDeletePosition) AdvancePage(state, after string, finished bool, nowNs int64) (VolumeDeletePosition, string, error) {
	if err := p.check(state); err != nil {
		return p, state, err
	}
	if p.Phase == SweepPhaseWaiting || p.Phase == SweepPhaseSwept || nowNs < p.PassStartNs {
		return p, state, ErrPrecondition
	}
	if err := checkDeleteAfter(p.Phase, after); err != nil {
		return p, state, err
	}
	if after < p.After || (!finished && after == p.After) {
		return p, state, ErrPrecondition
	}
	next := p
	next.After = after
	if !finished {
		return next, state, nil
	}
	next.After = ""
	switch p.Phase {
	case RootDir:
		next.Phase = SegDir
	case SegDir:
		next.Phase = PoolDir
	case PoolDir:
		next.Phase = ListDir
	case ListDir:
		if p.Pass == math.MaxUint64 {
			return p, state, ErrPrecondition
		}
		next.Pass++
		if state == StateDeleted && p.PassStartNs >= p.ResweepUntilNs {
			next.Phase = SweepPhaseSwept
		} else {
			next.Phase = SweepPhaseWaiting
			// Clamp before adding, so even a late retry cannot overflow.
			next.NextResweepNs = p.ResweepUntilNs
			if nowNs < p.ResweepUntilNs && p.IntervalNs < p.ResweepUntilNs-nowNs {
				next.NextResweepNs = nowNs + p.IntervalNs
			}
		}
		state = StateDeleted
	}
	if err := next.check(state); err != nil {
		return p, state, err
	}
	return next, state, nil
}

// BeginResweep resumes a due waiting cursor without resetting its lease-end
// window. Persisting this start time prevents a restart from treating a pass
// begun before the window closed as a qualifying final pass.
func (p VolumeDeletePosition) BeginResweep(nowNs int64) (VolumeDeletePosition, error) {
	if err := p.check(StateDeleted); err != nil {
		return p, err
	}
	if p.Phase != SweepPhaseWaiting || nowNs < p.NextResweepNs || nowNs < p.PassStartNs {
		return p, ErrPrecondition
	}
	p.Phase, p.After, p.NextResweepNs, p.PassStartNs = RootDir, "", 0, nowNs
	return p, nil
}

func (p VolumeDeletePosition) check(state string) error {
	bad := func() error { return fmt.Errorf("%w: invalid volume-delete position", ErrMalformed) }
	if state != StateDeleting && state != StateDeleted || p.Generation == 0 || p.RequestBoundNs <= 0 || p.RequestBoundNs > math.MaxInt64/2 || p.IntervalNs <= 0 || p.IntervalNs > 2*p.RequestBoundNs {
		return bad()
	}
	switch p.Phase {
	case RootDir, SegDir, PoolDir, ListDir:
		if err := checkDeleteAfter(p.Phase, p.After); err != nil {
			return err
		}
		if p.NextResweepNs != 0 {
			return bad()
		}
	case SweepPhaseWaiting, SweepPhaseSwept:
		if state != StateDeleted || p.After != "" {
			return bad()
		}
	default:
		return bad()
	}
	if p.ResweepStartNs <= 0 || p.ResweepStartNs > math.MaxInt64-2*p.RequestBoundNs || p.ResweepUntilNs < p.ResweepStartNs+2*p.RequestBoundNs {
		return bad()
	}
	if p.PassStartNs < p.ResweepStartNs || p.Phase == SweepPhaseSwept && p.PassStartNs < p.ResweepUntilNs {
		return bad()
	}
	if state == StateDeleting {
		if p.Pass != 0 {
			return bad()
		}
	} else {
		if p.Pass == 0 {
			return bad()
		}
		if p.Phase == SweepPhaseWaiting {
			if p.NextResweepNs < p.ResweepStartNs || p.NextResweepNs > p.ResweepUntilNs {
				return bad()
			}
		} else if p.NextResweepNs != 0 {
			return bad()
		}
	}
	return nil
}

func checkDeleteAfter(kind, after string) error {
	if after == "" {
		return nil
	}
	parts := strings.Split(after, "/")
	bad := func() error { return fmt.Errorf("%w: invalid delete cursor path %q", ErrMalformed, after) }
	if len(after) > 256 || len(parts) < 2 || parts[0] != kind {
		return bad()
	}
	switch kind {
	case RootDir:
		if len(parts) != 2 {
			return bad()
		}
		_, err := ParseRootName(parts[1])
		return err
	case SegDir:
		if len(parts) != 2 {
			return bad()
		}
		_, err := ParseSegName(parts[1])
		return err
	case ListDir:
		if len(parts) != 2 {
			return bad()
		}
		_, err := parseHash(parts[1])
		return err
	case PoolDir:
		if len(parts) != 3 {
			return bad()
		}
		sh, err := parseIndex(parts[1])
		if err != nil {
			return err
		}
		// Empty records a shard not yet examined, never a skipped object.
		if parts[2] == "" {
			return nil
		}
		n, err := ParseChunkName(parts[2])
		if err != nil {
			return err
		}
		if Shard(n.Index) != sh {
			return bad()
		}
		return nil
	}
	return bad()
}
