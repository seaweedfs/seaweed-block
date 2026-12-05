package answer

import "strings"

// Domain preserves an authoritative typed answer, rather than inferring
// admission or retry safety from a transport diagnostic.
func Domain(code string, retryable bool, message string) Kind {
	return Kind{Name: "server_domain", ServerCode: code, ServerRetryable: retryable, ServerMessage: message}
}

// Guard names an existing definite local/kernel refusal.
func Guard(code string) Kind { return Kind{Name: "guard/" + code} }

func isDomainKind(kind Kind) bool {
	return kind.Name == "server_domain" || strings.HasPrefix(kind.Name, "guard/")
}

func addDomainCells(registry map[key]Policy) {
	for _, phase := range []Phase{Unsent, PossiblyAdmitted} {
		registry[key{phase, Kind{Name: "server_domain"}}] = Policy{Exit: 1, Retry: Never}
	}
	for _, row := range []struct {
		code  string
		retry bool
		cure  string
	}{
		{"bad_request", false, "correct the request before sending it again"},
		{"deadline_exceeded", true, "retry the same operation with a sufficient no-progress window"},
		{"internal", false, "inspect the reported error before retrying the operation"},
		{"readout_unproven", false, "inspect the stored range and its integrity evidence; never infer no loss from an unproven readout"},
		{"outcome_unknown", true, "recover the same operation by its replay key or poll its existing handle; do not start another operation"},
		{"queue_full", false, "let pending work drain before retrying the same operation"},
		{"layout_busy", true, "retry the same operation after the current layout activity releases"},
		{"snapshot_not_found", false, "check the snapshot identity; do not target a replacement as a retry"},
		{"snapshot_delete_requires_operation", false, "delete through the snapshot operation interface with a stable request id"},
		{"snapshot_has_dependents", false, "remove dependent volumes or release their dependency before resuming the same request id"},
		{"restore_source_not_own", false, "use a source that owns its snapshot's chunks"},
		{"volume_not_found", false, "check the recorded volume identity"},
		{"target_exists", false, "read the existing target and reconcile the original operation"},
		{"volume_deleting", false, "resume the existing deletion instead of creating a new operation"},
		{"not_admitted", false, "resolve the stated admission refusal before retrying"},
		{"target_live", false, "stop and release the target before retrying"},
		{"identity_mismatch", false, "use the recorded full volume identity"},
		{"geometry_mismatch", false, "use the recorded geometry"},
		{"conflict", true, "read the current state and retry the same operation"},
		{"invalid_policy", false, "correct the retention policy before retrying"},
	} {
		exit := 1
		if row.code == "bad_request" {
			exit = 2
		}
		if row.code == "readout_unproven" {
			exit = 4
		}
		if row.code == "outcome_unknown" {
			exit = 3
		}
		rule := Never
		if row.retry {
			rule = Resend
		}
		if row.code == "outcome_unknown" {
			rule = Recover
		}
		for _, phase := range []Phase{Unsent, PossiblyAdmitted} {
			registry[key{phase, Guard(row.code)}] = Policy{row.code, row.retry, rule, row.cure, exit}
		}
	}
}

func projectDomain(policy Policy, kind Kind) Policy {
	policy.Code, policy.Retryable, policy.Cure = kind.ServerCode, kind.ServerRetryable, kind.ServerMessage
	if kind.ServerRetryable {
		policy.Retry = Resend
	}
	if kind.ServerCode == "outcome_unknown" || kind.ServerCode == "in_progress" || kind.ServerCode == "no_progress" {
		policy.Retry = Recover
	}
	if kind.ServerCode == "remote_unavailable" && kind.ServerRetryable {
		remote := registry[key{Unsent, ForContract(kind.Contract, Connection)}]
		policy.Exit = remote.Exit
		if !strings.HasSuffix(policy.Cure, remote.Cure) {
			policy.Cure += "; " + remote.Cure
		}
	}
	if kind.ServerCode == "not_admitted" && kind.ServerRetryable && kind.Contract == Chunk {
		policy.Exit = 75
	}
	return policy
}
