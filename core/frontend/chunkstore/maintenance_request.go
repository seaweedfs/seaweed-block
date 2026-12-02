package chunkstore

import (
	"context"
	"errors"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"time"
)

// maintenanceRequestTimeout bounds a single metadata or blob operation,
// independent of the pass's completed-object inactivity window.
const maintenanceRequestTimeout = 30 * time.Second

func maintenanceCall[T any](ctx context.Context, call func(context.Context) (T, error)) (T, error) {
	if !layout.HasMaintenanceProgress(ctx) {
		return call(ctx)
	}
	for {
		request, cancel := context.WithTimeout(ctx, maintenanceRequestTimeout)
		value, err := call(request)
		cancel()
		if err == nil || ctx.Err() != nil || !(errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded) {
			return value, err
		}
		// A failed or unanswered request is not completed object work. Retry the
		// same conditional operation; its normal precondition/settlement still decides.
		select {
		case <-ctx.Done():
			var zero T
			return zero, ctx.Err()
		case <-time.After(time.Second):
		}
	}
}
func maintenanceError(ctx context.Context, call func(context.Context) error) error {
	_, err := maintenanceCall(ctx, func(ctx context.Context) (struct{}, error) { return struct{}{}, call(ctx) })
	return err
}
