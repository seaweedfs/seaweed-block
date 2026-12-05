// Package answer owns the operator failure policy shared by CLI and RPC
// adapters. Transport adapters supply facts; they do not decide retry safety.
package answer

import (
	"fmt"
	"google.golang.org/grpc/codes"
	"time"
)

// Phase is admission evidence, not a guess based on an error message.
type Phase string

const (
	Unsent           Phase = "unsent"
	PossiblyAdmitted Phase = "possibly_admitted"
)

// Contract is the existing output protocol, not a retry decision. It is
// part of the error kind so the same pure registry preserves wire exits.
type Contract string

const (
	Chunk           Contract = "chunk"
	Workspace       Contract = "workspace"
	VolumeCreate    Contract = "volume_create"
	VolumeResolve   Contract = "volume_resolve"
	Cluster         Contract = "cluster"
	Restore         Contract = "restore"
	Failover        Contract = "failover"
	VolumeJob       Contract = "volume_job"
	VolumeStop      Contract = "volume_stop"
	VolumePlacement Contract = "volume_placement"
	Shell           Contract = "shell"
	Ops             Contract = "ops"
)

type Kind struct {
	Name            string
	Contract        Contract
	ServerCode      string
	ServerRetryable bool
	ServerMessage   string
}

func (kind Kind) String() string {
	name := string(kind.Contract) + "/" + kind.Name
	if kind.ServerCode != "" && len(kind.ServerCode) <= 64 {
		name += "/" + kind.ServerCode
	}
	return name
}
func ForContract(contract Contract, kind Kind) Kind { kind.Contract = contract; return kind }

var (
	Connection     = Kind{Name: "connection"}
	Certificate    = Kind{Name: "certificate"}
	Trust          = Kind{Name: "trust"}
	Name           = Kind{Name: "name"}
	DNS            = Kind{Name: "dns"}
	Timeout        = Kind{Name: "timeout"}
	Canceled       = Kind{Name: "canceled"}
	Credential     = Kind{Name: "local_credential"}
	Configuration  = Kind{Name: "local_configuration"}
	CallerDeadline = Kind{Name: "caller_deadline"}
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
var registry = buildRegistry()

func buildRegistry() map[key]Policy {
	base := map[key]Policy{
		{Unsent, Credential}:               {"bad_request", false, Never, "fix the local credential files (certificate, key, CA or token) before dialing again", 2},
		{Unsent, Configuration}:            {"bad_request", false, Never, "correct the local address or transport configuration before dialing again", 2},
		{PossiblyAdmitted, Configuration}:  {"bad_request", false, Never, "correct the local address or transport configuration, then recover the same operation", 2},
		{Unsent, CallerDeadline}:           {"deadline_exceeded", true, Resend, "the caller's deadline passed before sending; retry the same operation with a sufficient caller window", 1},
		{PossiblyAdmitted, CallerDeadline}: {"outcome_unknown", true, Recover, "recover the same operation by its replay key or poll its existing handle; do not start another operation", 3},
		{PossiblyAdmitted, Credential}:     {"bad_request", false, Never, "fix the local credential files (certificate, key, CA or token), then recover the same operation", 2},
		{Unsent, Connection}:               {"remote_unavailable", true, Resend, "retry the same operation when the remote is reachable", 75},
		{PossiblyAdmitted, Connection}:     {"outcome_unknown", true, Recover, "recover the same operation by its replay key or poll its existing handle; do not start another operation", 3},
		{Unsent, DNS}:                      {"remote_unavailable", true, Resend, "check name resolution, then retry the same operation", 75},
		{PossiblyAdmitted, DNS}:            {"outcome_unknown", true, Recover, "recover the same operation by its replay key or poll its existing handle; do not start another operation", 3},
		{Unsent, Certificate}:              {"not_authorized", false, Never, "fix the client certificate, its key and the peer's certificate policy before retrying", 78},
		{PossiblyAdmitted, Certificate}:    {"not_authorized", false, Never, "fix the client certificate, its key and the peer's certificate policy before retrying", 78},
		{Unsent, Trust}:                    {"not_authorized", false, Never, "fix the trusted CA before retrying", 78},
		{PossiblyAdmitted, Trust}:          {"not_authorized", false, Never, "fix the trusted CA before retrying", 78},
		{Unsent, Name}:                     {"not_authorized", false, Never, "fix the peer address or its certificate names before retrying", 78},
		{PossiblyAdmitted, Name}:           {"not_authorized", false, Never, "fix the peer address or its certificate names before retrying", 78},
		{Unsent, Timeout}:                  {"remote_unavailable", true, Resend, "retry the same operation when the remote is reachable", 75},
		{PossiblyAdmitted, Timeout}:        {"outcome_unknown", true, Recover, "recover the same operation by its replay key or poll its existing handle; do not start another operation", 3},
		{Unsent, Canceled}:                 {"canceled", false, Never, "operation interrupted by its caller", 1},
		{PossiblyAdmitted, Canceled}:       {"outcome_unknown", true, Recover, "recover the same operation by its replay key or poll its existing handle; do not start another operation", 3},
	}
	for _, row := range []struct {
		code   codes.Code
		policy Policy
	}{
		{codes.InvalidArgument, Policy{"bad_request", false, Never, "correct the server's stated argument error before retrying", 2}},
		{codes.FailedPrecondition, Policy{"not_admitted", false, Never, "resolve the server's stated precondition before retrying", 1}},
		{codes.NotFound, Policy{"not_found", false, Never, "check the requested identity; do not create a replacement as a retry", 1}},
		{codes.AlreadyExists, Policy{"target_exists", false, Never, "read the existing target and reconcile the original operation", 1}},
		{codes.PermissionDenied, Policy{"not_authorized", false, Never, "check the certificate's role in the server's role file before retrying", 5}},
		{codes.Unauthenticated, Policy{"not_authorized", false, Never, "check the certificate and the server's trusted CA and role file before retrying", 5}},
		{codes.Unimplemented, Policy{"unsupported", false, Never, "use a server that supports this operation", 1}},
		{codes.DataLoss, Policy{"readout_unproven", false, Never, "inspect the stored operation and its loss or integrity evidence before proceeding", 4}},
		{codes.Internal, Policy{"outcome_unknown", true, Recover, "recover the same operation by its replay key or poll its existing handle; do not start another operation", 3}},
		{codes.Unknown, Policy{"outcome_unknown", true, Recover, "recover the same operation by its replay key or poll its existing handle; do not start another operation", 3}},
		{codes.Aborted, Policy{"outcome_unknown", true, Recover, "recover the same operation by its replay key or poll its existing handle; do not start another operation", 3}},
		{codes.OutOfRange, Policy{"outcome_unknown", true, Recover, "recover the same operation by its replay key or poll its existing handle; do not start another operation", 3}},
		{codes.ResourceExhausted, Policy{"outcome_unknown", true, Recover, "recover the same operation by its replay key or poll its existing handle; do not start another operation", 3}},
	} {
		for _, phase := range []Phase{Unsent, PossiblyAdmitted} {
			base[key{phase, rpcKindKey(row.code)}] = row.policy
		}
	}
	// All compatibility projections live here. Adapters identify their wire
	addDomainCells(base)
	// contract; none contains an exit or retry-policy table of its own.
	type exits struct {
		contract                                    Contract
		unsent, unknown, auth, credential, canceled int
		refused, unproven                           int
	}
	for _, wire := range []exits{
		{Chunk, 75, 3, 1, 2, 1, 1, 1},
		{Workspace, 3, 3, 5, 2, 3, 1, 4},
		{VolumeCreate, 75, 75, 78, 2, 75, 78, 75},
		{VolumeResolve, 75, 75, 78, 78, 75, 78, 78},
		{Cluster, 75, 75, 1, 75, 1, 1, 1},
		{Restore, 75, 3, 1, 2, 1, 1, 1},
		{Failover, 3, 3, 1, 1, 3, 1, 3},
		{VolumeJob, 1, 1, 1, 1, 1, 2, 1},
		{VolumeStop, 2, 2, 2, 2, 2, 2, 2},
		{VolumePlacement, 1, 1, 1, 1, 1, 2, 1},
		{Shell, 1, 1, 1, 1, 1, 1, 1},
		{Ops, 1, 1, 1, 1, 1, 1, 1},
	} {
		for cell, policy := range base {
			if cell.kind.Contract != "" {
				continue
			}
			projected := policy
			switch cell.kind {
			case Certificate, Trust, Name, rpcKindKey(codes.PermissionDenied), rpcKindKey(codes.Unauthenticated):
				projected.Exit = wire.auth
			case rpcKindKey(codes.InvalidArgument), rpcKindKey(codes.FailedPrecondition), rpcKindKey(codes.NotFound), rpcKindKey(codes.AlreadyExists), rpcKindKey(codes.Unimplemented):
				projected.Exit = wire.refused
				if cell.kind == rpcKindKey(codes.InvalidArgument) && (wire.contract == Chunk || wire.contract == Restore) {
					projected.Exit = 2
				}
				if cell.kind == rpcKindKey(codes.NotFound) && (wire.contract == Restore || wire.contract == VolumeJob) {
					projected.Code = "snapshot_not_found"
				}
				if cell.kind == rpcKindKey(codes.NotFound) && wire.contract == VolumePlacement {
					projected.Exit = 1
				}
				if cell.kind == rpcKindKey(codes.FailedPrecondition) && wire.contract == Cluster {
					projected.Exit = 2
				}
			case rpcKindKey(codes.DataLoss):
				projected.Exit = wire.unproven
				if wire.contract == VolumeCreate {
					projected = base[key{PossiblyAdmitted, Connection}]
					projected.Exit = wire.unknown
				}
			case Credential, Configuration:
				projected.Exit = wire.credential
			case LeaseBarrier(""):
				projected.Exit = wire.unsent
			case Canceled:
				projected.Exit = wire.canceled
				if cell.phase == PossiblyAdmitted {
					projected.Exit = wire.unknown
				}
			case CallerDeadline:
				projected.Exit = wire.canceled
				if cell.phase == PossiblyAdmitted {
					projected.Exit = wire.unknown
				}
			default:
				if isDomainKind(cell.kind) {
					projected.Exit = wire.refused
					if cell.kind == Guard("bad_request") {
						projected.Exit = 2
					}
					if cell.kind == Guard("readout_unproven") {
						projected.Exit = wire.unproven
					}
					if cell.kind == Guard("outcome_unknown") || cell.kind == Guard("unsupported_error_code") {
						projected.Exit = wire.unknown
					}
					base[key{cell.phase, ForContract(wire.contract, cell.kind)}] = projected
					continue
				}
				projected.Exit = wire.unsent
				if cell.phase == PossiblyAdmitted {
					projected.Exit = wire.unknown
				}
				if wire.contract == Cluster && cell.kind != Connection && cell.kind != DNS && cell.kind != Timeout {
					projected.Exit = wire.refused
				}
				if (wire.contract == VolumeCreate || wire.contract == VolumeResolve) && (cell.kind == rpcKindKey(codes.Aborted) || cell.kind == rpcKindKey(codes.OutOfRange) || cell.kind == rpcKindKey(codes.ResourceExhausted)) {
					projected = base[key{Unsent, rpcKindKey(codes.FailedPrecondition)}]
					projected.Exit = wire.refused
				}
			}
			if wire.contract == VolumeCreate && projected.Retryable {
				projected.Cure = "earlier steps may remain recorded; retry identical name, geometry and placement"
			}
			if wire.contract == Failover {
				if cell.kind == rpcKindKey(codes.Aborted) || cell.kind == rpcKindKey(codes.OutOfRange) {
					projected = base[key{Unsent, rpcKindKey(codes.FailedPrecondition)}]
				}
				if projected.Retryable || cell.kind == Canceled || cell.kind == CallerDeadline || cell.kind == rpcKindKey(codes.DataLoss) {
					projected = Policy{"outcome_unknown", true, Recover, "read the current authority line before another move; do not blindly repeat an uncertain move", 3}
				}
			}
			if wire.contract == Workspace && (cell.kind == rpcKindKey(codes.PermissionDenied) || cell.kind == rpcKindKey(codes.Unauthenticated)) {
				projected.Cure = "not authorized by blockmaster: " + projected.Cure
			}
			if wire.contract == VolumePlacement && cell.kind == rpcKindKey(codes.PermissionDenied) {
				projected.Exit = 2
			}

			base[key{cell.phase, ForContract(wire.contract, cell.kind)}] = projected
		}
	}
	addHTTPStatusCells(base)
	return base
}

// Lookup refuses unlisted combinations. Callers must not invent a retry
// policy when an adapter supplies a new error kind or lacks phase evidence.
func Lookup(phase Phase, kind Kind) (Policy, error) {
	lookup := kind
	if kind.Name == "server_domain" {
		if kind.ServerCode == "" || len(kind.ServerCode) > 64 {
			return Policy{}, fmt.Errorf("answer: server domain code must have 1..64 bytes")
		}
		lookup.ServerMessage, lookup.ServerRetryable = "", false
	}
	if kind.Name == "delete_lease_barrier" {
		if len(kind.ServerMessage) > 64 {
			return Policy{}, fmt.Errorf("answer: invalid lease barrier stamp")
		}
		if _, err := time.Parse(time.RFC3339Nano, kind.ServerMessage); err != nil {
			return Policy{}, fmt.Errorf("answer: invalid lease barrier stamp: %w", err)
		}
		lookup.ServerMessage = ""
	}
	policy, ok := registry[key{phase, lookup}]
	if !ok {
		return Policy{}, fmt.Errorf("answer: unlisted phase %q, error kind %q", phase, kind)
	}
	if kind.Name == "server_domain" {
		policy = projectDomain(policy, kind)
	}
	if kind.Name == "delete_lease_barrier" {
		policy.Cure = "retry the same --request-id after " + kind.ServerMessage
	}
	if kind.Contract == Shell && kind.Name != "server_domain" && kind.Name != "delete_lease_barrier" && kind.Name != CallerDeadline.Name && policy.Retryable {
		policy.Cure = "recover this read-only inspection by polling the same record; this inspection does not mutate the volume"
	}

	return policy, nil
}
