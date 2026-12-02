package chunkstore

import (
	"context"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// Each verification lookup/adoption gets its own call deadline. The check
// remains outside the bounded HEAD update, with no total bound around its
// object count. Conditional adoption and all identity checks are unchanged.
type cutVerificationObjects struct{ layout.ObjectStore }

func (s cutVerificationObjects) Stat(ctx context.Context, rel string) (meta layout.ObjectMeta, found bool, err error) {
	err = storage.RunCutRequest(ctx, func(step context.Context) error {
		var callErr error
		meta, found, callErr = s.ObjectStore.Stat(step, rel)
		return callErr
	})
	return
}
func (s cutVerificationObjects) Reuse(ctx context.Context, rel string, expect layout.ObjectMeta, session string) error {
	return storage.RunCutRequest(ctx, func(step context.Context) error { return s.ObjectStore.Reuse(step, rel, expect, session) })
}
