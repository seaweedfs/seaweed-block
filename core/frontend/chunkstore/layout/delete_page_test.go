package layout

import (
	"context"
	"errors"
	"sort"
	"strings"
	"testing"
	"time"
)

func deletePageFixture(t *testing.T) (*chainStore, *fakeMaster, DeleteSweepPolicy, *int64, func(context.Context, VolumeDeletePosition) (DeletePage, error)) {
	t.Helper()
	s, _, _ := deleteIntentFixture(t)
	s.h.Version = HeadVersion1
	now := int64(100)
	policy := DeleteSweepPolicy{RequestBound: 10, Interval: 5, Now: func() time.Time { return time.Unix(0, now) }}
	list := func(_ context.Context, p VolumeDeletePosition) (DeletePage, error) {
		var names []string
		for full := range s.objs {
			rel := strings.TrimPrefix(full, s.root+"/")
			if strings.HasPrefix(rel, p.Phase+"/") && rel > p.After {
				names = append(names, rel)
			}
		}
		sort.Strings(names)
		page := DeletePage{After: p.After, Exhausted: len(names) <= 1}
		if len(names) > 0 {
			page.Objects, page.After = names[:1], names[0]
		}
		return page, nil
	}
	return s, &fakeMaster{}, policy, &now, list
}

func TestDeletePageProgress_Closure(t *testing.T) {
	ctx := context.Background()
	s, auth, policy, now, list := deletePageFixture(t)
	if _, err := DeleteVolumePage(ctx, s, auth, idFor("different"), nil, s, policy, list); !errors.Is(err, ErrIdentity) || auth.reserved {
		t.Fatalf("wrong identity changed deletion authority: %v", err)
	}
	auth.leases = 1
	if _, err := DeleteVolumePage(ctx, s, auth, s.volume, nil, s, policy, list); !errors.Is(err, ErrHolderActive) || s.h.VolumeDelete != nil {
		t.Fatalf("live lease admitted deletion: %v", err)
	}
	auth.leases = 0
	for i := range 4 {
		var admission DeleteAuthority
		if i == 0 {
			admission = auth
		}
		if _, err := DeleteVolumePage(ctx, s, admission, s.volume, nil, s, policy, list); err != nil {
			t.Fatal(err)
		}
	}
	if s.h.State != StateDeleted || s.h.VolumeDelete.Phase != SweepPhaseWaiting || len(s.objs) != 0 {
		t.Fatalf("initial pass did not delete then wait: %+v objects=%v", s.h.VolumeDelete, s.objs)
	}
	// A late object behind the old cursor must be found by a fresh pass.
	late := NameChunk(0, []byte("late request"))
	s.put(late.Path(), []byte("late request"), "old-holder")
	*now = 120
	if _, err := DeleteVolumePage(ctx, s, auth, s.volume, nil, s, policy, list); err != nil {
		t.Fatal(err)
	}
	for range 4 {
		if _, err := DeleteVolumePage(ctx, s, auth, s.volume, nil, s, policy, list); err != nil {
			t.Fatal(err)
		}
	}
	if s.h.VolumeDelete.Phase != SweepPhaseSwept || len(s.objs) != 0 {
		t.Fatalf("post-window pass leaked late objects: %+v objects=%v", s.h.VolumeDelete, s.objs)
	}
}

type vanishedDeleteProgress struct{ *memHead }

func (s vanishedDeleteProgress) UpdateHead(context.Context, uint64, Head, HeadWriteCause) error {
	s.h = nil
	return errKilled
}

func TestDeletePageAbsentHEADNeverSettlesProgress(t *testing.T) {
	s, auth, policy, _, list := deletePageFixture(t)
	h := *s.h
	s.h = nil
	if _, err := DeleteVolumePage(context.Background(), s, auth, s.volume, nil, s, policy, list); !errors.Is(err, ErrHeadAbsent) || auth.reserved {
		t.Fatalf("absent HEAD admitted work: %v", err)
	}
	h.State, h.Version = StateDeleting, HeadVersion1
	p, err := policy.position(h.Gen)
	if err != nil {
		t.Fatal(err)
	}
	h.VolumeDelete = &p
	next := p
	next.Phase = SegDir
	store := vanishedDeleteProgress{&memHead{h: &h}}
	if _, err := persistDeleteProgress(context.Background(), store, h.State, p, h.State, next); !errors.Is(err, errKilled) {
		t.Fatalf("absent settlement confirmed a cursor: %v", err)
	}
}

func TestRunDeletePageProgress_InterruptAtEveryStep(t *testing.T) {
	for _, after := range []bool{false, true} {
		for kill := 1; kill <= 5; kill++ {
			s, auth, policy, _, list := deletePageFixture(t)
			s.memHead.killAt, s.memHead.after = kill, after
			for range 5 {
				_, err := DeleteVolumePage(context.Background(), s, auth, s.volume, nil, s, policy, list)
				if err != nil {
					if !errors.Is(err, errKilled) {
						t.Fatal(err)
					}
					break
				}
			}
			// Only the persisted HEAD and objects survive the executor restart.
			s.memHead.dead, s.memHead.killAt = false, 0
			for range 6 {
				if _, err := DeleteVolumePage(context.Background(), s, auth, s.volume, nil, s, policy, list); err != nil {
					t.Fatalf("kill=%d after=%v resume: %v", kill, after, err)
				}
				if s.h.VolumeDelete.Phase == SweepPhaseWaiting {
					break
				}
			}
			if s.h.State != StateDeleted || s.h.VolumeDelete.Phase != SweepPhaseWaiting || len(s.objs) != 0 {
				t.Fatalf("kill=%d after=%v lost work: head=%+v objects=%v", kill, after, s.h, s.objs)
			}
		}
	}
}

func TestDeletePageEffectFailureNeverAdvancesTheCursor(t *testing.T) {
	s, auth, policy, _, list := deletePageFixture(t)
	s.memObjects.killAt = len(s.writes) + 1
	_, err := DeleteVolumePage(context.Background(), s, auth, s.volume, nil, s, policy, list)
	if !errors.Is(err, errKilled) || s.h.VolumeDelete.Phase != RootDir || s.h.VolumeDelete.After != "" {
		t.Fatalf("failed effect advanced cursor: %+v %v", s.h.VolumeDelete, err)
	}
}
