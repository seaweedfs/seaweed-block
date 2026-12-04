package answer

import (
	"errors"
	"fmt"

	"google.golang.org/grpc/status"
)

type failure struct {
	phase Phase
	kind  Kind
	cause error
}

func (f *failure) Error() string              { return f.cause.Error() }
func (f *failure) Unwrap() error              { return f.cause }
func (f *failure) GRPCStatus() *status.Status { return status.Convert(f.cause) }

// Record attaches the evidence of one transport attempt without deciding
// its outcome. An unlisted kind remains unlisted at PolicyOf.
func Record(phase Phase, err error) error {
	if err == nil {
		return nil
	}
	kind, _ := ErrorKind(err)
	return &failure{phase: phase, kind: kind, cause: err}
}

// PolicyOf reads evidence preserved by a transport adapter. Unannotated
// errors are not evidence that an operation was never admitted.
func PolicyOf(err error) (Policy, error) {
	var f *failure
	if errors.As(err, &f) {
		return Lookup(f.phase, f.kind)
	}
	return Policy{}, fmt.Errorf("answer: failure has no admission evidence: %v", err)
}
