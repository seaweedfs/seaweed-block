# Shared failure policy

The operator policy is a pure lookup of `(phase, error kind)`. Its result
contains a typed code, retryable flag, same-operation retry rule, cure and
exit code. Transport adapters retain facts and translate concrete errors
to kinds. They do not decide which operations may be resent.

A definite typed domain answer from the server takes precedence over a
local transport diagnosis. Otherwise an initial attempt is **unsent** only
when the transport proves that no request stream was sent. Missing evidence
is **possibly admitted**. A reset, EOF, cancellation or deadline after a
request may have left cannot authorize a second non-idempotent operation.
Recover through the original operation's replay key or existing poll handle.

This projects the existing CutTime `Poll` / `CliGiveUp` boundary and the
snapshot same-request-id replay contract. It introduces no server state or
authority transition.

## Transport registry

The registry is in `core/rpc/answer`. A kind includes the existing output
contract, so one registry preserves each command family's wire exit numbers.
The common chunk contract is shown below; workspace, create, resolve, cluster
and failover projections remain explicit cells in that same registry.

| Kind | Unsent | Possibly admitted |
| --- | --- | --- |
| Connection failure or EOF | `remote_unavailable`, retryable, resend the same operation, 75 | `outcome_unknown`, recover by replay key or poll, 3 |
| DNS failure | `remote_unavailable`, retryable, check resolution and resend the same operation, 75 | `outcome_unknown`, recover by replay key or poll, 3 |
| Timeout | `remote_unavailable`, retryable, resend the same operation, 75 | `outcome_unknown`, recover by replay key or poll, 3 |
| Caller-owned deadline | `deadline_exceeded`, resend the same operation with a sufficient caller window, 1 | `outcome_unknown`, recover by replay key or poll, 3 |
| Local credential load, parse or validity failure | `bad_request`, terminal until local credentials are fixed, 2 | The same local configuration provenance, with the wire contract preserved |
| Caller cancellation | `canceled`, no automatic retry, 1 | `outcome_unknown`, recover by replay key or poll, 3 |
| Certificate rejected or invalid | `not_authorized`, terminal until certificate configuration is fixed, 1 | The same terminal certificate policy, 1 |
| Unknown certificate authority | `not_authorized`, terminal until the CA is fixed, 1 | The same terminal CA policy, 1 |
| Certificate name mismatch | `not_authorized`, terminal until the address or names are fixed, 1 | The same terminal name policy, 1 |

TLS 1.3 can deliver a server's client-certificate rejection on the first
read after the client has written its request. That certificate-family
alert is a definite rejection of this connection, not an ambiguous applied
request. It remains terminal even in the post-write phase. The TLS adapter
recognizes the finite certificate-alert family at the structured TLS error
boundary; it does not search arbitrary gRPC diagnostic text.

HTTP records connection acquisition across the entire call. A missing
`WroteHeaders` callback never proves that a partial write did not happen.
Polling an admitted operation retains its admission evidence even if the
poll's own dial fails. Response-body read failures retain post-send evidence.

gRPC records `OutHeader` per RPC, monotonically across transparent retry
attempts. Unary and streaming failures preserve the original gRPC status
and details. TLS credentials preserve concrete certificate errors before
gRPC flattens them into `Unavailable`. Each dial gets its own evidence even
when its credentials option is reused. Established RPCs use their own
connection's late-alert evidence. An unsent call uses only a fresh attempt
observed during that call, never a cached certificate diagnostic from an old
attempt. Concurrent initial connections to different resolved peers still
require an attribution control before all-peer qualification is claimed.

## Evidence and remaining work

Tests produce actual loopback TCP refusal and reset, owned DNS NXDOMAIN,
read timeout, caller cancellation, EOF and TLS verification failures. A TLS
1.3 test completes the client handshake and write before observing a missing
client-certificate alert. HTTP and gRPC tests distinguish an unsent call
from a received request whose answer is lost. Unlisted errors, kinds and
phases fail the registry check.

The registry now includes every gRPC status, typed domain answers, local
kernel refusals and caller-owned deadline provenance. Workspace rendering,
chunk catalog and partial verify errors, restore, volume create/resolve,
cluster finalize/retire and failover use the shared policy. HTTP boundaries
retain phase evidence, including snapshot polls and whole-job volume reads.
A seven-contract grid checks produced TCP refusal/reset, DNS and timeout
errors in both phases, with an unlisted-row negative for each contract.

The deliberate transport semantics correction is `Unavailable` after a
request stream may have been sent: it is UNKNOWN, never proof of safe resend.
A bare status without evidence is conservative. TLS certificate rejection
is a terminal, not-admitted exception even after a TLS 1.3 request write.

Remaining work includes the whole-job volume/shell presentation paths,
removal of legacy classification fallbacks, a full command-entry coverage
census, concurrent initial-peer TLS attribution, and Linux/race qualification.
This branch does not yet claim that all CLI failures use the new policy.

## Cost cells

| Operation | Formula and bound | Exhaustion | Attribution |
| --- | --- | --- | --- |
| Policy lookup | O(1) lookup and fixed registry space, independent of S/C/N/V/H/T | Unlisted key is an explicit check error; never a safe-resend default | Shared registry |
| HTTP evidence | O(1) state per in-flight request, independent of S/C/N/V/H/T | Unsupported trace evidence remains possibly admitted | Calling command |
| RPC evidence | O(1) state per in-flight RPC and per TLS connection; one fresh attempt fact per channel | Missing provenance cannot prove unsent or certificate rejection | Calling RPC client |
| All-command policy grid | OWED until every command family is migrated and exercised | No all-command qualification claim | CLI adapters |
