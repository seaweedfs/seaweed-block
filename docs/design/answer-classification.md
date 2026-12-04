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

The initial transport slice is in `core/rpc/answer`. The exit numbers below
are the current branch's candidate wire policy; command-family migration
and its compatibility decisions remain incomplete.

| Kind | Unsent | Possibly admitted |
| --- | --- | --- |
| Connection failure or EOF | `remote_unavailable`, retryable, resend the same operation, 75 | `outcome_unknown`, recover by replay key or poll, 3 |
| DNS failure | `remote_unavailable`, retryable, check resolution and resend the same operation, 75 | `outcome_unknown`, recover by replay key or poll, 3 |
| Timeout | `remote_unavailable`, retryable, resend the same operation, 75 | `outcome_unknown`, recover by replay key or poll, 3 |
| Caller cancellation | `canceled`, no automatic retry, 1 | `outcome_unknown`, recover by replay key or poll, 3 |
| Certificate rejected or invalid | `not_authorized`, terminal until certificate configuration is fixed, 78 | The same terminal certificate policy, 78 |
| Unknown certificate authority | `not_authorized`, terminal until the CA is fixed, 78 | The same terminal CA policy, 78 |
| Certificate name mismatch | `not_authorized`, terminal until the address or names are fixed, 78 | The same terminal name policy, 78 |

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
gRPC flattens them into `Unavailable`. Established RPCs use their own
connection's late-alert evidence. Initial connection failures currently
retain the latest attempt fact per credentials option; concurrent initial
connections to different resolved peers require further attribution checks.

## Evidence and remaining work

Tests produce actual loopback TCP refusal and reset, owned DNS NXDOMAIN,
read timeout, caller cancellation, EOF and TLS verification failures. A TLS
1.3 test completes the client handshake and write before observing a missing
client-certificate alert. HTTP and gRPC tests distinguish an unsent call
from a received request whose answer is lost. Unlisted errors, kinds and
phases fail the registry check.

Remaining work includes definite-domain rows, all command-family adapters,
the command-family x phase x error-kind grid, output compatibility, and Linux
qualification. Existing command output paths have not yet been migrated.
This branch does not claim that all CLI failures use the new policy.

## Cost cells

| Operation | Formula and bound | Exhaustion | Attribution |
| --- | --- | --- | --- |
| Policy lookup | O(1) time and space; 14 fixed transport cells | Unlisted key is an explicit check error; never a safe-resend default | Shared registry |
| HTTP evidence | O(1) state per in-flight request, independent of S/C/N/V/H/T | Unsupported trace evidence remains possibly admitted | Calling command |
| RPC evidence | O(1) state per in-flight RPC and per TLS connection; one latest fact per credentials option | Missing provenance cannot prove unsent or certificate rejection | Calling RPC client |
| All-command policy grid | OWED until every command family is migrated and exercised | No all-command qualification claim | CLI adapters |
