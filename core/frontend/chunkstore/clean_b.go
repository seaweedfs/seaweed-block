package chunkstore

import (
	"context"
	"errors"
	"path"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

var cleanPage uint32 = 1000

// CleanResult counts names examined/deleted by this bounded pass, all kinds.
type CleanResult struct {
	Shards          int
	Planned         int
	PlannedChunks   int
	PlannedRoots    int
	PlannedSegments int
	PlannedLists    int
	Removed         int
	Roots           int
	Segments        int
	Lists           int
}

// The cursor is scheduling only: after a timeout a new session re-plans tags
// and validates HEAD; no cached safety decision survives the pass. Completing
// the last shard wraps to roots so earlier/new names are revisited next time.
type cleanCursor struct {
	mu           sync.Mutex
	phase        int // roots, segments, chunks
	shard        string
	after        string
	segmentAfter string
	poolAfter    string
	listAfter    string
}

func (c *BCatalog) cleaningCursor(v VolumeRef) *cleanCursor {
	c.cleanMu.Lock()
	defer c.cleanMu.Unlock()
	if c.cursors == nil {
		c.cursors = map[VolumeRef]*cleanCursor{}
	}
	cur := c.cursors[v]
	if cur == nil {
		cur = &cleanCursor{}
		c.cursors[v] = cur
	}
	return cur
}

// RemoveUnreachableAll resumes a paged full sweep. Roots are removed before
// segments, then chunks and unreachable list pages. This remains proportional
// to the namespace, not the number of changes; interruptions leave unnamed
// content for a later pass.
func (c *BCatalog) RemoveUnreachableAll(ctx context.Context, v VolumeRef, me layout.HolderID, session string) (res CleanResult, err error) {
	ctx = layout.WithMaintenancePhase(ctx, layout.MaintenanceSweep)
	cur := c.cleaningCursor(v)
	if !cur.mu.TryLock() {
		return res, layout.ErrBusy
	}
	defer cur.mu.Unlock()
	s, r, err := c.open(v)
	if err != nil {
		return res, err
	}
	cleaner := layout.NewCleaner(s, r, s, me, session)
	// Clean entered with this pass's activity. Release it before enumeration;
	// each bounded candidate page below acquires its own activity and fresh view.
	closed, err := endCleanBatch(ctx, s, me, session)
	if err != nil {
		return res, err
	}
	page := func(kind string, shard uint64, names []string) (out layout.RemovalResult, err error) {
		if len(names) == 0 {
			return out, nil
		}
		if err = ctx.Err(); err != nil {
			return out, err
		}
		var opened layout.Head
		if opened, err = layout.RunBeginClean(ctx, s, me, session); err != nil {
			return out, err
		}
		// Keep a cached view only if the sole HEAD write since our acknowledged
		// close is this begin. Any intervening write requires fresh reachability.
		if opened.Gen != closed.Gen+1 {
			cleaner.ResetReachability()
		}
		out, err = cleaner.Page(ctx, kind, shard, names)
		var closeErr error
		closed, closeErr = endCleanBatch(ctx, s, me, session)
		// Cursor advancement is acknowledged only after the close has settled.
		if closeErr != nil {
			return layout.RemovalResult{}, errors.Join(err, closeErr)
		}
		return out, err
	}
	// Every new session starts at the first root: between sessions an operator
	// may un-name one whose segments this session would otherwise remove first.
	// Preserve segment/chunk progress, but never carry a root-phase view forward.
	if cur.phase == 1 {
		cur.segmentAfter = cur.after
	}
	cur.phase, cur.after = 0, ""
	for cur.phase < 2 {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		kind := layout.RootDir
		if cur.phase == 1 {
			kind = layout.SegDir
		}
		entries, err := c.f.ListEntries(ctx, path.Join(c.base, v.Dir(), kind), "", cur.after, cleanPage)
		if err != nil {
			return res, err
		}
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			if e == nil || e.IsDirectory || e.Name <= cur.after {
				return res, layout.ErrCorrupt
			}
			names = append(names, e.Name)
		}
		res.Planned += len(names)
		if kind == layout.RootDir {
			res.PlannedRoots += len(names)
		} else {
			res.PlannedSegments += len(names)
		}
		out, err := page(kind, 0, names)
		res.Removed += len(out.Names)
		if kind == layout.RootDir {
			res.Roots += len(out.Names)
		} else {
			res.Segments += len(out.Names)
		}
		if out.After != "" {
			cur.after = path.Base(out.After)
		}
		if err != nil {
			return res, err
		}
		if uint32(len(names)) < cleanPage {
			cur.phase++
			cur.after = ""
			if cur.phase == 1 {
				cur.after = cur.segmentAfter
			} else {
				cur.segmentAfter = ""
			}
		}
	}
	shards, err := s.List(ctx, path.Join(c.base, v.Dir(), layout.PoolDir))
	if err != nil {
		return res, err
	}
	sort.Strings(shards)
	for _, name := range shards {
		shard, perr := strconv.ParseUint(name, 10, 64)
		if perr != nil || strconv.FormatUint(shard, 10) != name {
			return res, errors.Join(layout.ErrCorrupt, errors.New("chunkstore: pool shard "+strconv.Quote(name)))
		}
		if name < cur.shard {
			continue
		}
		if name != cur.shard {
			cur.shard = name
			cur.poolAfter = ""
		}
		res.Shards++
		for {
			if err := ctx.Err(); err != nil {
				return res, err
			}
			candidates, err := s.ListChunkCandidates(ctx, shard, cur.poolAfter, cleanPage)
			if err != nil {
				return res, err
			}
			names := make([]string, len(candidates))
			for i, n := range candidates {
				names[i] = n.String()
			}
			res.Planned += len(candidates)
			res.PlannedChunks += len(candidates)
			out, err := page(layout.PoolDir, shard, names)
			res.Removed += len(out.Names)
			if out.After != "" {
				cur.poolAfter = path.Base(out.After)
			}
			if err != nil {
				return res, err
			}
			if uint32(len(candidates)) < cleanPage {
				break
			}
		}
	}
	// Retire metadata only after the data sweep. A current continuation is
	// protected by Cleaner.Page's complete-chain reachability check; being in
	// an abandoned producer's chain is never removal authority.
	for {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		entries, err := c.f.ListEntries(ctx, path.Join(c.base, v.Dir(), layout.ListDir), "", cur.listAfter, cleanPage)
		if err != nil {
			return res, err
		}
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			if e == nil || e.IsDirectory || e.Name <= cur.listAfter {
				return res, layout.ErrCorrupt
			}
			names = append(names, e.Name)
		}
		res.Planned += len(names)
		res.PlannedLists += len(names)
		out, err := page(layout.ListDir, 0, names)
		res.Removed += len(out.Names)
		res.Lists += len(out.Names)
		if out.After != "" {
			cur.listAfter = path.Base(out.After)
		}
		if err != nil {
			return res, err
		}
		if uint32(len(names)) < cleanPage {
			break
		}
	}
	cur.phase, cur.shard, cur.after, cur.poolAfter, cur.listAfter = 0, "", "", "", ""
	return res, nil
}

// endCleanBatch settles an applied-but-unanswered close before any re-entry.
// Only this pass's activity may be retried; another session is never ended.
func endCleanBatch(ctx context.Context, st layout.HeadStore, me layout.HolderID, session string) (layout.Head, error) {
	for {
		if err := ctx.Err(); err != nil {
			return layout.Head{}, err
		}
		closed, err := layout.RunEndClean(ctx, st, me, session, layout.CauseCleanEnd)
		if err != nil {
			h, found, readErr := st.ReadHead(ctx)
			if readErr != nil || !found {
				return layout.Head{}, errors.Join(err, readErr)
			}
			if h.Epoch != me.Epoch || h.Holder != me.Holder || h.ClaimID != me.ClaimID {
				return layout.Head{}, errors.Join(err, layout.ErrNotHolder)
			}
			switch h.Activity {
			case layout.Activity{Kind: layout.ActIdle}:
				// It closed, but another writer may have acted before this read.
				// Do not attribute this observed generation to our cached view.
				h.Gen = 0
				return h, nil
			case layout.Activity{Kind: layout.ActClean, Session: session}:
				select {
				case <-ctx.Done():
					return layout.Head{}, ctx.Err()
				case <-time.After(time.Second):
				}
				continue // Still ours: retry the same close, never a new begin.
			default:
				return layout.Head{}, err
			}
		}
		return closed, nil
	}
}
