package chunkstore

import (
	"context"
	"path"
	"strconv"
	"strings"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// SweepVolumePage resumes one persisted volume-delete page. Sources are
// released before deleting any root; retries may over-protect missing roots
// but never infer a missing dependency from a failed read.
func (c *BCatalog) SweepVolumePage(ctx context.Context, v VolumeRef, auth layout.DeleteAuthority, policy layout.DeleteSweepPolicy) (layout.Head, error) {
	s, r, err := c.open(v)
	if err != nil {
		return layout.Head{}, err
	}
	h, found, err := s.ReadHead(ctx)
	if err != nil {
		return layout.Head{}, err
	}
	if !found {
		return layout.Head{}, layout.ErrHeadAbsent
	}
	owners, _, err := foreignOwners(ctx, r, h)
	if err != nil {
		return layout.Head{}, err
	}
	var sources []layout.HeadStore
	for _, owner := range owners {
		source, err := c.Store(owner)
		if err != nil {
			return layout.Head{}, err
		}
		sources = append(sources, source)
	}
	return layout.DeleteVolumePage(ctx, s, auth, v.ID, sources, s, policy, func(ctx context.Context, p layout.VolumeDeletePosition) (layout.DeletePage, error) {
		return c.volumeDeletePage(ctx, v, p)
	})
}

func (c *BCatalog) volumeDeletePage(ctx context.Context, v VolumeRef, p layout.VolumeDeletePosition) (layout.DeletePage, error) {
	page := layout.DeletePage{After: p.After}
	dir := path.Join(c.base, v.Dir(), p.Phase)
	list := func(dir, after string, limit uint32, directories bool) ([]*filerpb.Entry, error) {
		entries, err := c.f.ListEntries(ctx, dir, "", after, limit)
		if err != nil {
			return nil, err
		}
		if len(entries) > int(limit) {
			return nil, layout.ErrCorrupt
		}
		for _, e := range entries {
			if e == nil || e.IsDirectory != directories || e.Name <= after || strings.ContainsAny(e.Name, "/\\") {
				return nil, layout.ErrCorrupt
			}
			after = e.Name
		}
		return entries, nil
	}
	after := ""
	if p.After != "" {
		after = path.Base(p.After)
	}
	if p.Phase == layout.PoolDir {
		shard := ""
		if p.After != "" {
			parts := strings.Split(p.After, "/")
			if len(parts) != 3 {
				return page, layout.ErrMalformed
			}
			shard, after = parts[1], parts[2]
		} else {
			entries, err := list(dir, "", 1, true)
			if err != nil {
				return page, err
			}
			if len(entries) == 0 {
				page.Exhausted = true
				return page, nil
			}
			shard = entries[0].Name
		}
		sh, err := strconv.ParseUint(shard, 10, 64)
		if err != nil || strconv.FormatUint(sh, 10) != shard {
			return page, layout.ErrCorrupt
		}
		entries, err := list(path.Join(dir, shard), after, layout.DeletePageLimit, false)
		if err != nil {
			return page, err
		}
		for _, e := range entries {
			page.Objects = append(page.Objects, path.Join(layout.PoolDir, shard, e.Name))
		}
		if len(page.Objects) > 0 {
			page.After = page.Objects[len(page.Objects)-1]
			return page, nil // next call checks the next shard, with bounded work
		}
		buckets, err := list(dir, shard, 1, true)
		if err != nil {
			return page, err
		}
		if len(buckets) == 0 {
			page.Exhausted = true
		} else {
			page.After = layout.PoolDir + "/" + buckets[0].Name + "/"
		}
		return page, nil
	}
	if p.Phase != layout.RootDir && p.Phase != layout.SegDir && p.Phase != layout.ListDir {
		return page, layout.ErrMalformed
	}
	entries, err := list(dir, after, layout.DeletePageLimit, false)
	if err != nil {
		return page, err
	}
	for _, e := range entries {
		page.Objects = append(page.Objects, path.Join(p.Phase, e.Name))
	}
	if len(page.Objects) > 0 {
		page.After = page.Objects[len(page.Objects)-1]
	}
	page.Exhausted = len(entries) < layout.DeletePageLimit
	return page, nil
}
