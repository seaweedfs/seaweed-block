# CutTime r6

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

The polling projection is opt-in: POST `observe:true`. Requests without it retain the legacy terminal-only answer and request deadline, allocate no handle, and never receive 202. The new CLI always opts in. Upload and successful own-object verification completions share the same sequence/window update; `timeoutMs` supplies the observed cut's own window.

Server boundary witnesses: `TestManualCutBusyNamesTheRunningCaptureWithoutQueueing` uses the real provider; `TestManualCutHTTPRetentionUsesUncappedClientWindow` keeps an HTTP handle through a ten-minute window plus slack (a five-minute-retention mutant fails); `TestManualCutServerCloseCancelsCaptureBeforeJoiningSnapshot` closes the actual server while a real snapshot waits behind the observed cut. Both workers join after the shared operation root is canceled.

`TestManualCutRealAdmissionCloseRaceJoinsBothSidesOfReservation` gates the real provider before and after capture reservation, closes the server while admission is registered, and proves the reservation can be acquired again after joining. `TestManualCutRealPostGetReportsPromptOwnProgress` exercises production POST/GET with real uploads, same-id nondecreasing sequence, a prompt initial progress answer, and the terminal result.
