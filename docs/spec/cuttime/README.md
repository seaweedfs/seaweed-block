# CutTime r8b

The supplied r8b refinement adds PublishLost, Settle, SettleStall and
CliServerUnknown. A completed own-proposal settlement read with retained authority or landed proof
renews the worker's window and raises its CLI sequence. The lost publication either succeeds
from HEAD or re-proposes with immutable uploads kept; unanswered settlement
is typed unknown, never a false cut_stalled failure. `recorded-r8b/RESULT.txt`
preserves the supplied exhaustive 42/42 result: four safe configurations,
all mutants and all witnesses, no bound. No new local model run is claimed.
The model also contains the separate detach waiter refinement; this change
projects its manual-cut settlement path only.

Projection: `captureManualCut` keeps capture and the original pending
proposal while `resolvePendingWithProgress` reads/re-proposes it. A successful read of this invocation's own proposal reports the shared progress
step only if it proves publication or retains publication authority. A definite
foreign-holder fence terminates without renewing the window or sequence.
An inherited pending proposal is recovered before this invocation takes its own
barrier; its old result cannot satisfy the new invocation. The registered worker follows layer
and control cancellation and is joined before close. The CLI handles the
same ID's terminal settlement unknown without another POST or another Wc.
`TestManualCutSettlesLostPublicationWithoutUploadingAgain` covers landed and
unapplied lost answers, one upload and own-sequence renewal;
`TestManualCutUnansweredSettlementIsUnknownNeverStalled` covers silence;
`TestCutCLISettlementUnknownEndsWithoutRepostingOrWaitingAnotherWindow`
covers terminal observation. `TestManualCutForeignHeadFenceTerminatesSettlement`
proves an authoritative fence ends settlement and releases capture without a
foreign-read sequence rise. `TestManualCutInheritedPublicationCannotReplaceItsOwnBarrier`
proves recovery of an earlier publication cannot skip the current barrier. These
are projection corrections to own-proposal settlement and the existing holder
fence, not new model transitions. Native/race qualification remains owed.

## Earlier r6 handle projection

The model covers completed own-object steps, per-call deadlines, inactivity
windows, immediate capture-busy refusal, and one admission POST followed by
read-only polling. The running cut belongs to the control lifetime. A holder
restart loses its in-memory identity without claiming that publication failed.

A manual handle survives from admission until its terminal answer has aged
its own Wc. Sending the answer never removes it; a later cut never overwrites
it. Four manual handles per volume bound the implementation. Capacity refusal
is immediate `cut_busy` with reason `handles_full`, with no eviction. Scheduled
cuts have no polling handles. The capacity number is a projection bound;
retention and lost-answer behavior are modeled by Retire and ReplyLost.

`recorded-r6` preserves the supplied 30/30 exhaustive results, no bound verdict.
Safe configurations explored 18,019, 43,899 and 30,139 states. All 18 mutants
violated their intended invariants; all nine witnesses were reached. These are
supplied results, not a new implementation-side model run. Only provenance
comments and host labels were edited for publication.

Projection: `manual_cut.go` implements Admit, InProgress, Poll, Retire and
terminal observation; the control root cancels and joins admitted workers.
`chunk_manual_cut.go` provides immediate capture admission and Busy identity.
`cut_progress_window.go` counts completed own-object steps without renewing
on reads. `TestManualCutHandlesKeepLostTerminalRepliesUntilTheirOwnWindow`,
`TestManualCutHTTPReturnsHandleAndCloseJoinsWorker`,
`TestManualCutBusyNamesTheRunningCaptureWithoutQueueing` and
`TestManualCutObserverCancellationDoesNotCancelAdmittedWork` cover retention,
restart, cancellation and admission. Native/race and real CLI qualification
remain owed; the PR remains Draft.

Every manual POST enters the handle path; the observe opt-in and synchronous compatibility branch are removed. The CLI only polls after 202 and accepts a v1.0 holder's terminal answer directly. Upload and successful own-object verification completions share the same sequence/window update; `timeoutMs` supplies the observed cut's own window.

Server boundary witnesses: `TestManualCutBusyNamesTheRunningCaptureWithoutQueueing` uses the real provider; `TestManualCutHTTPRetentionUsesUncappedClientWindow` keeps an HTTP handle through a ten-minute window plus slack (a five-minute-retention mutant fails); `TestManualCutServerCloseCancelsCaptureBeforeJoiningSnapshot` closes the actual server while a real snapshot waits behind the observed cut. Both workers join after the shared operation root is canceled.

`TestManualCutRealAdmissionCloseRaceJoinsBothSidesOfReservation` gates the real provider before and after capture reservation, closes the server while admission is registered, and proves the reservation can be acquired again after joining. `TestManualCutRealPostGetReportsPromptOwnProgress` exercises production POST/GET with real uploads, same-id nondecreasing sequence, a prompt initial progress answer, and the terminal result.

Default-route controls: `TestManualCutDefaultPostUsesHandleAndPromptProgress` proves a field-free POST allocates a handle and returns progress. `TestManualCutExplicitDeadlineCancelsTheHandleWorker` proves only the selected absolute deadline ends its owned work. `TestCutCLILegacyTerminalAnswerNeedsNoPolling` proves a terminal answer completes without polling or an opt-in field.

The v1.1 cut responses carry `apiVersion: "v1.1"`, including POST progress/terminal/refusal and GET status/unknown-ID answers. This is protocol metadata, not an opt-in or persisted format. The CLI accepts this version, treats an unsupported version as an unknown outcome, and still accepts an immediate unversioned terminal answer from a v1.0 holder. `TestManualCutAPIVersionCoversEveryCutAnswer` and `TestCutCLIUsesTheAnswerAPIVersion` cover the boundary. CutTime remains r8b.
