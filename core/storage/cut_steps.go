package storage

import "context"

type cutStepObserverKey struct{}

// WithCutStepObserver returns ctx under which a cut reports each completed
// per-object step (an upload stored, or found already stored) to note. A
// manual cut's handle counts them as its sequence: only a rise renews a
// waiting client (CutTime r6). A cut without an observer reports nothing.
func WithCutStepObserver(ctx context.Context, note func()) context.Context {
	return context.WithValue(ctx, cutStepObserverKey{}, note)
}

// reportCompletedCutUpload reports one completed per-object step of the cut
// ctx runs.
func reportCompletedCutUpload(ctx context.Context) {
	if note, ok := ctx.Value(cutStepObserverKey{}).(func()); ok && note != nil {
		note()
	}
}

// NoteCutStep is reportCompletedCutUpload for a cut implemented outside this
// package (a provider wrapper, or a test).
func NoteCutStep(ctx context.Context) { reportCompletedCutUpload(ctx) }
