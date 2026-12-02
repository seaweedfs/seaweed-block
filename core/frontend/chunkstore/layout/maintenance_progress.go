package layout

import "context"

type maintenanceProgressKey struct{}

// WithMaintenanceProgress observes completed objects of one maintenance pass.
// The observer deduplicates full object identities; requests and attempts are not progress.
func WithMaintenanceProgress(ctx context.Context, completed func(string)) context.Context {
	return context.WithValue(ctx, maintenanceProgressKey{}, completed)
}

// ReportMaintenanceObject reports a completed object, never a request attempt.
func ReportMaintenanceObject(ctx context.Context, identity string) {
	if f, ok := ctx.Value(maintenanceProgressKey{}).(func(string)); ok && identity != "" {
		f(identity)
	}
}

// HasMaintenanceProgress scopes request deadlines to a maintenance pass only.
func HasMaintenanceProgress(ctx context.Context) bool {
	_, ok := ctx.Value(maintenanceProgressKey{}).(func(string))
	return ok
}
