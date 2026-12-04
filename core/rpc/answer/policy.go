// Package answer owns the operator failure policy shared by CLI and RPC
// adapters. Transport adapters supply facts; they do not decide retry safety.
package answer

import "fmt"

// Phase is admission evidence, not a guess based on an error message.
type Phase string

const (
	Unsent           Phase = "unsent"
	PossiblyAdmitted Phase = "possibly_admitted"
)

type Kind string

const (
	Connection  Kind = "connection"
	Certificate Kind = "certificate"
	Trust       Kind = "trust"
	Name        Kind = "name"
	DNS         Kind = "dns"
	Timeout     Kind = "timeout"
	Canceled    Kind = "canceled"
)

// RetryRule describes recovery of this operation, never a new operation.
type RetryRule string

const (
	Resend  RetryRule = "resend_same_operation"
	Recover RetryRule = "replay_key_or_poll"
	Never   RetryRule = "fix_before_retry"
)

type Policy struct {
	Code      string
	Retryable bool
	Retry     RetryRule
	Cure      string
	Exit      int
}

type key struct {
	phase Phase
	kind  Kind
}

// The registry is the sole owner of classification, cure and exit policy.
var registry = map[key]Policy{
	{Unsent, Connection}:            {"remote_unavailable", true, Resend, "retry the same operation when the remote is reachable", 75},
	{PossiblyAdmitted, Connection}:  {"outcome_unknown", true, Recover, "recover the same operation by its replay key or poll its existing handle; do not start another operation", 3},
	{Unsent, DNS}:                   {"remote_unavailable", true, Resend, "check name resolution, then retry the same operation", 75},
	{PossiblyAdmitted, DNS}:         {"outcome_unknown", true, Recover, "recover the same operation by its replay key or poll its existing handle; do not start another operation", 3},
	{Unsent, Certificate}:           {"not_authorized", false, Never, "fix the client certificate, its key and the peer's certificate policy before retrying", 78},
	{PossiblyAdmitted, Certificate}: {"not_authorized", false, Never, "fix the client certificate, its key and the peer's certificate policy before retrying", 78},
	{Unsent, Trust}:                 {"not_authorized", false, Never, "fix the trusted CA before retrying", 78},
	{PossiblyAdmitted, Trust}:       {"not_authorized", false, Never, "fix the trusted CA before retrying", 78},
	{Unsent, Name}:                  {"not_authorized", false, Never, "fix the peer address or its certificate names before retrying", 78},
	{PossiblyAdmitted, Name}:        {"not_authorized", false, Never, "fix the peer address or its certificate names before retrying", 78},
	{Unsent, Timeout}:               {"remote_unavailable", true, Resend, "retry the same operation when the remote is reachable", 75},
	{PossiblyAdmitted, Timeout}:     {"outcome_unknown", true, Recover, "recover the same operation by its replay key or poll its existing handle; do not start another operation", 3},
	{Unsent, Canceled}:              {"canceled", false, Never, "the caller canceled before sending; explicitly start the same operation again if still wanted", 1},
	{PossiblyAdmitted, Canceled}:    {"outcome_unknown", true, Recover, "recover the same operation by its replay key or poll its existing handle; do not start another operation", 3},
}

// Lookup refuses unlisted combinations. Callers must not invent a retry
// policy when an adapter supplies a new error kind or lacks phase evidence.
func Lookup(phase Phase, kind Kind) (Policy, error) {
	policy, ok := registry[key{phase, kind}]
	if !ok {
		return Policy{}, fmt.Errorf("answer: unlisted phase %q, error kind %q", phase, kind)
	}
	return policy, nil
}
