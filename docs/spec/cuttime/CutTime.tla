------------------------------ MODULE CutTime ------------------------------
(***************************************************************************)
(* CutTime r6 (2026-12-02, bounded polling handles): the poll's *)
(* cut handle. A manual cut's handle is kept by cut id from admission;     *)
(* once the cut ended it is retired ONLY when it has aged Wc (the          *)
(* request's own CLI window), never on sending the terminal answer (a      *)
(* reply can be lost and the CLI polls again) and never by a later cut.    *)
(* At a per-volume cap a new manual cut is refused, retryable; nothing is  *)
(* evicted (cap not modelled: refusals touch no state here).               *)
(* CutTime r5 (2026-12-02; recorded contract correcting recorded contract; recorded contract,    *)
(* recorded contract; after CutWindow r1, recorded contract). r5: cuts have no request id or     *)
(* receipt, so the CLI POLLS a read-only status by the cut's in-memory id  *)
(* (never re-POSTs: a re-POST would meet its own cut's lock as cut_busy).  *)
(* A holder restart loses the id: the poll answers "unknown cut id" and    *)
(* the CLI exits unknown (the steps stay in the store and are adopted by   *)
(* a later cut). The V3 time contract for a cut and for the CLI            *)
(* that waits on it. A cut works through U per-object steps of its own     *)
(* set, fixed at the barrier (a payload upload, or a verification lookup   *)
(* or adoption of one object: recorded contract (1)), one request at a time, then     *)
(* publishes.                                                              *)
(*  - A MANUAL cut that finds another cut holding the volume's capture     *)
(*    lock does not queue: it is refused at once, typed cut_busy {running  *)
(*    cut id}, retryable (recorded contract (2)). Otherwise it is admitted, and its   *)
(*    window starts at admission. Internal scheduled cuts keep their       *)
(*    queue (not modelled).                                                *)
(*  - Each request has its own per-call deadline P: a request that does    *)
(*    not answer is cancelled and retried later, never left running.       *)
(*  - The cut's no-progress window W_cut (W) is renewed ONLY by a          *)
(*    completed per-object step of this cut, once per object per attempt. *)
(*    W steps with none fail the attempt, typed cut_stalled. NO total      *)
(*    bound.                                                               *)
(*  - The cut call, then each CLI poll by cut id, is answered with the     *)
(*    terminal result (published, cut_stalled, cut_busy, unknown cut id)   *)
(*    or in_progress {cut id, sequence}. Only a rise of the                *)
(*    sequence renews the CLI's window Wc; no rise or no answer for Wc     *)
(*    gives exit unknown. --deadline DL (0 = none) is absolute.            *)
(*  - Prompt: TRUE, the server answers as soon as the sequence rises (or   *)
(*    the cut ended), else at the latest W after the request: then         *)
(*    Wc = W + slack suffices. FALSE needs Wc = 2W + slack.                *)
(*  - After the CLI answered, the background schedule retries a failed or  *)
(*    cancelled cut with the steps already done kept.                      *)
(*  - P is the bound VolDelSweep's resweep window (recorded contract) derives from.   *)
(*                                                                         *)
(*  Break = "none", or ONE of:                                             *)
(*   "total_cap"             a total bound around the cut (today's 5 min)  *)
(*   "attempt_renews"        sending a request renews the window           *)
(*   "timeout_renews"        a cancelled request renews the window         *)
(*   "window_not_reset"      a completed step does not renew the window    *)
(*   "no_call_deadline"      a request that does not answer stays in       *)
(*                           flight                                        *)
(*   "retry_loses_progress"  a retry starts the steps over                 *)
(*   "cli_total_timeout"     the CLI's --timeout is a total bound          *)
(*   "cli_no_window"         only the server times out                     *)
(*   "global_renews"         a process-global counter renews the CLI       *)
(*   "cli_no_slack"          the CLI's window equals W_cut                 *)
(*   "queued_stalls"         a manual cut queues behind the lock holder    *)
(*                           with its window running, and answers          *)
(*                           cut_stalled                                   *)
(*   "busy_when_free"        cut_busy answered while no cut holds the lock *)
(*   "repost"                the CLI re-POSTs instead of polling: its own  *)
(*                           running cut answers it cut_busy               *)
(*   "restart_as_failed"     a holder restart answers cut_stalled (a       *)
(*                           failure) instead of unknown                   *)
(*   "forget_on_send"        the handle is dropped when the terminal       *)
(*                           answer is sent                                *)
(*   "overwrite_next"        a later manual cut overwrites the handle      *)
(*   "retire_early"          the handle is retired before it aged Wc (a    *)
(*                           guessed TTL)                                  *)
(*  and the cfg row mut_answer_late: Prompt = FALSE with Wc = W + 1.       *)
(*                                                                         *)
(* Bounded by construction: done and ever subsets of 1..U, inflight 0..U,  *)
(* age 0..P+1, since 0..W, real 0..W+1, pollAge 0..W, lastSeq 0..U,        *)
(* cliSince and realCli 0..Wc+1, total 0..TCap, attempts 1..MaxAtt; the    *)
(* rest phases and Booleans.                                               *)
(***************************************************************************)
EXTENDS Integers, FiniteSets

CONSTANTS U, W, Wc, P, CapT, TCap, MaxAtt, DL, Prompt, Break

Ups == 1..U
VARIABLES phase, done, ever, inflight, hung, age, since, real, total, attempts, other,
          cli, link, pollOut, pollAge, lastSeq, cliSince, realCli,
          early, cliEarly, linkLost, timedOutOnce, failedOnce, stallQueued, busyFalse, restarted, busyOwn,
          handle, hAge, lostOnce
vars == <<phase, done, ever, inflight, hung, age, since, real, total, attempts, other,
          cli, link, pollOut, pollAge, lastSeq, cliSince, realCli,
          early, cliEarly, linkLost, timedOutOnce, failedOnce, stallQueued, busyFalse, restarted, busyOwn,
          handle, hAge, lostOnce>>
\* restarted, busyOwn, handle, hAge and lostOnce sit in both groups: every action that does not name them keeps them
cliVars  == <<cli, link, pollOut, pollAge, lastSeq, cliSince, realCli, cliEarly, linkLost, restarted, busyOwn, handle, hAge, lostOnce>>
restVars == <<phase, done, ever, inflight, hung, age, since, real, total, attempts, other,
              early, timedOutOnce, failedOnce, stallQueued, busyFalse, restarted, busyOwn, handle, hAge, lostOnce>>
Ended    == phase \in {"published", "failed"}
Min2(a, b) == IF a < b THEN a ELSE b
Waiting  == cli = "waiting"
Seq      == Cardinality(done)   \* the cut's own completed-step sequence (the CLI waits on the first attempt, done starts empty)
CliWin   == IF Break = "cli_no_slack" THEN W ELSE Wc
Terminal == phase \in {"published", "failed", "busy", "lost"}
Queued   == phase = "admitting" /\ Break = "queued_stalls"

Init == /\ phase = "admitting" /\ done = {} /\ ever = {} /\ inflight = 0 /\ hung = FALSE /\ age = 0
        /\ since = 0 /\ real = 0 /\ total = 0 /\ attempts = 1 /\ other \in {"none", "running"}
        /\ cli = "waiting" /\ link = "up" /\ pollOut = TRUE /\ pollAge = 0 /\ lastSeq = 0 /\ cliSince = 0 /\ realCli = 0
        /\ early = FALSE /\ cliEarly = FALSE /\ linkLost = FALSE /\ timedOutOnce = FALSE /\ failedOnce = FALSE
        /\ stallQueued = FALSE /\ busyFalse = FALSE /\ restarted = FALSE /\ busyOwn = FALSE
        /\ handle = "none" /\ hAge = 0 /\ lostOnce = FALSE

\* ---- admission of the manual cut ----
\* no other cut holds the capture lock: admitted; the window starts here (since and real are 0: no time passed)
Admit == /\ phase = "admitting" /\ other = "none" /\ phase' = "uploading" /\ handle' = "held"
         /\ UNCHANGED <<done, ever, inflight, hung, age, since, real, total, attempts, other,
                        early, timedOutOnce, failedOnce, stallQueued, busyFalse>>
         /\ UNCHANGED <<cli, link, pollOut, pollAge, lastSeq, cliSince, realCli, cliEarly, linkLost, restarted, busyOwn, hAge, lostOnce>>
\* another cut holds it: refused at once, typed cut_busy {running cut id}, retryable; no waiting state
Busy == /\ phase = "admitting" /\ Break # "queued_stalls"
        /\ other = "running" \/ Break = "busy_when_free"
        /\ phase' = "busy" /\ busyFalse' = (busyFalse \/ other = "none")
        /\ UNCHANGED <<done, ever, inflight, hung, age, since, real, total, attempts, other,
                       early, timedOutOnce, failedOnce, stallQueued>> /\ UNCHANGED cliVars
\* the other cut ends and releases the lock
OtherEnd == /\ other = "running" /\ other' = "none"
            /\ UNCHANGED <<phase, done, ever, inflight, hung, age, since, real, total, attempts,
                           early, timedOutOnce, failedOnce, stallQueued, busyFalse>> /\ UNCHANGED cliVars

\* ---- the cut ----
\* a request for step u is sent; it may hang (no answer)
Start(u) == /\ phase = "uploading" /\ inflight = 0 /\ u \notin done
            /\ inflight' = u /\ age' = 0 /\ hung' \in BOOLEAN
            /\ since' = (IF Break = "attempt_renews" THEN 0 ELSE since)
            /\ UNCHANGED <<phase, done, ever, real, total, attempts, other,
                           early, timedOutOnce, failedOnce, stallQueued, busyFalse>> /\ UNCHANGED cliVars

\* the step completes: done and kept, the cut's window renewed
Complete == /\ phase = "uploading" /\ inflight # 0 /\ ~hung
            /\ done' = done \cup {inflight} /\ ever' = ever \cup {inflight} /\ inflight' = 0 /\ age' = 0
            /\ since' = (IF Break = "window_not_reset" THEN since ELSE 0)
            /\ real' = 0
            /\ UNCHANGED <<phase, hung, total, attempts, other,
                           early, timedOutOnce, failedOnce, stallQueued, busyFalse>> /\ UNCHANGED cliVars

\* the per-call deadline cancels a request that has not answered; it is retried later
CallTimeout == /\ phase = "uploading" /\ inflight # 0 /\ age >= P /\ Break # "no_call_deadline"
               /\ inflight' = 0 /\ age' = 0 /\ hung' = FALSE /\ timedOutOnce' = TRUE
               /\ since' = (IF Break = "timeout_renews" THEN 0 ELSE since)
               /\ UNCHANGED <<phase, done, ever, real, total, attempts, other,
                              early, failedOnce, stallQueued, busyFalse>> /\ UNCHANGED cliVars

\* every step done: the HEAD write publishes the cut
Publish == /\ phase = "uploading" /\ inflight = 0 /\ done = Ups /\ phase' = "published"
           /\ UNCHANGED <<done, ever, inflight, hung, age, since, real, total, attempts, other,
                          early, timedOutOnce, failedOnce, stallQueued, busyFalse>> /\ UNCHANGED cliVars

\* W steps with no completed step (or, in the mutant, the total bound): cut_stalled
CapDue == Break = "total_cap" /\ total >= CapT
Fail == /\ phase = "uploading" \/ Queued
        /\ since >= W \/ CapDue
        /\ phase' = "failed" /\ inflight' = 0 /\ age' = 0 /\ hung' = FALSE /\ failedOnce' = TRUE
        /\ early' = (early \/ real < W)
        /\ stallQueued' = (stallQueued \/ phase = "admitting")
        /\ UNCHANGED <<done, ever, since, real, total, attempts, other, timedOutOnce, busyFalse>> /\ UNCHANGED cliVars

\* the holder process restarts: the running cut dies and its in-memory id is gone; the steps already in the store stay
HolderRestart == /\ phase = "uploading" /\ ~restarted
                 /\ phase' = (IF Break = "restart_as_failed" THEN "failed" ELSE "lost")
                 /\ inflight' = 0 /\ age' = 0 /\ hung' = FALSE /\ restarted' = TRUE
                 /\ UNCHANGED <<done, ever, since, real, total, attempts, other,
                                early, timedOutOnce, failedOnce, stallQueued, busyFalse, busyOwn, handle, hAge, lostOnce>>
                 /\ UNCHANGED <<cli, link, pollOut, pollAge, lastSeq, cliSince, realCli, cliEarly, linkLost>>

\* after the CLI answered, the background schedule retries with the steps already done (adopted from the store)
Retry == /\ phase \in {"failed", "cancelled", "lost"} /\ ~Waiting /\ attempts < MaxAtt
         /\ attempts' = attempts + 1 /\ phase' = "uploading" /\ since' = 0 /\ real' = 0
         /\ done' = (IF Break = "retry_loses_progress" THEN {} ELSE done)
         /\ UNCHANGED <<ever, inflight, hung, age, total, other,
                        early, timedOutOnce, failedOnce, stallQueued, busyFalse>> /\ UNCHANGED cliVars

\* ---- the CLI: polls a read-only status by cut id; in_progress {cut id, sequence} or the terminal result ----
Poll == /\ Waiting /\ ~pollOut /\ pollOut' = TRUE /\ pollAge' = 0
          /\ UNCHANGED restVars /\ UNCHANGED <<cli, link, lastSeq, cliSince, realCli, cliEarly, linkLost>>

\* the server answers in_progress with this cut's sequence; only a rise renews the CLI's window
InProgress == /\ Waiting /\ pollOut /\ link = "up" /\ phase \in {"uploading", "admitting"}
              /\ pollOut' = FALSE
              /\ IF Seq > lastSeq
                    THEN lastSeq' = Seq /\ cliSince' = 0 /\ realCli' = 0
                    ELSE UNCHANGED <<lastSeq, cliSince, realCli>>
              /\ UNCHANGED restVars /\ UNCHANGED <<cli, link, pollAge, cliEarly, linkLost>>

\* the CLI's requests stop getting answers (transport or server process gone), and stay so
LinkDrop == /\ Waiting /\ link = "up" /\ link' = "silent" /\ linkLost' = TRUE
            /\ UNCHANGED restVars /\ UNCHANGED <<cli, pollOut, pollAge, lastSeq, cliSince, realCli, cliEarly>>

\* (mutant) another cut's completed step moves a process-global counter the CLI watches
OtherUpload == /\ Break = "global_renews" /\ Waiting /\ cliSince' = 0
               /\ UNCHANGED restVars /\ UNCHANGED <<cli, link, pollOut, pollAge, lastSeq, realCli, cliEarly, linkLost>>

\* the terminal answers over a live link: exit 0 published; exit 1 cut_stalled; a distinct retryable exit on cut_busy
Justified == real >= W \/ (DL > 0 /\ total >= DL)
CliOk      == /\ Waiting /\ pollOut /\ link = "up" /\ phase = "published" /\ handle = "held" /\ cli' = "ok"
              /\ UNCHANGED restVars /\ UNCHANGED <<link, pollOut, pollAge, lastSeq, cliSince, realCli, cliEarly, linkLost>>
CliBusy    == /\ Waiting /\ pollOut /\ link = "up" /\ phase = "busy" /\ cli' = "busy"
              /\ UNCHANGED restVars /\ UNCHANGED <<link, pollOut, pollAge, lastSeq, cliSince, realCli, cliEarly, linkLost>>
\* the holder restarted: the poll answers "unknown cut id"; the CLI exits unknown (the outcome is unknown)
CliUnknownId == /\ Waiting /\ pollOut /\ link = "up" /\ phase = "lost" /\ cli' = "unknown"
                /\ UNCHANGED restVars /\ UNCHANGED <<link, pollOut, pollAge, lastSeq, cliSince, realCli, cliEarly, linkLost>>
\* (mutant) the CLI re-POSTs the cut instead of polling: the request meets its own running cut's lock
RepostBusy == /\ Break = "repost" /\ Waiting /\ pollOut /\ link = "up" /\ phase = "uploading"
              /\ cli' = "busy" /\ busyOwn' = TRUE
              /\ UNCHANGED <<phase, done, ever, inflight, hung, age, since, real, total, attempts, other,
                             early, timedOutOnce, failedOnce, stallQueued, busyFalse, restarted, handle, hAge, lostOnce>>
              /\ UNCHANGED <<link, pollOut, pollAge, lastSeq, cliSince, realCli, cliEarly, linkLost>>
\* ---- the handle a poll reads (r6) ----
\* a terminal answer is sent but lost on the way (the link stays up); the CLI polls again
ReplyLost == /\ Waiting /\ pollOut /\ link = "up" /\ Ended /\ handle = "held"
             /\ pollOut' = FALSE /\ lostOnce' = TRUE
             /\ handle' = (IF Break = "forget_on_send" THEN "gone" ELSE "held")
             /\ UNCHANGED <<phase, done, ever, inflight, hung, age, since, real, total, attempts, other,
                            early, timedOutOnce, failedOnce, stallQueued, busyFalse, restarted, busyOwn, hAge>>
             /\ UNCHANGED <<cli, link, pollAge, lastSeq, cliSince, realCli, cliEarly, linkLost>>
\* the ended cut's handle is retired once it aged Wc, the request's own CLI window (mutant: any time)
Retire == /\ handle = "held" /\ Ended /\ (hAge >= Wc \/ Break = "retire_early") /\ handle' = "gone"
          /\ UNCHANGED <<phase, done, ever, inflight, hung, age, since, real, total, attempts, other,
                         early, timedOutOnce, failedOnce, stallQueued, busyFalse, restarted, busyOwn, hAge, lostOnce>>
          /\ UNCHANGED <<cli, link, pollOut, pollAge, lastSeq, cliSince, realCli, cliEarly, linkLost>>
\* (mutant) a later manual cut takes the slot and overwrites the ended cut's handle
OtherManual == /\ Break = "overwrite_next" /\ handle = "held" /\ Ended /\ handle' = "gone"
               /\ UNCHANGED <<phase, done, ever, inflight, hung, age, since, real, total, attempts, other,
                              early, timedOutOnce, failedOnce, stallQueued, busyFalse, restarted, busyOwn, hAge, lostOnce>>
               /\ UNCHANGED <<cli, link, pollOut, pollAge, lastSeq, cliSince, realCli, cliEarly, linkLost>>
\* the poll finds no handle for the id: "unknown cut id"; the CLI exits unknown
CliGone == /\ Waiting /\ pollOut /\ link = "up" /\ Ended /\ handle = "gone" /\ cli' = "unknown"
           /\ UNCHANGED restVars /\ UNCHANGED <<link, pollOut, pollAge, lastSeq, cliSince, realCli, cliEarly, linkLost>>
CliStalled == /\ Waiting /\ pollOut /\ link = "up" /\ phase = "failed" /\ handle = "held" /\ cli' = "stalled"
              /\ cliEarly' = (cliEarly \/ ~Justified)
              /\ UNCHANGED restVars /\ UNCHANGED <<link, pollOut, pollAge, lastSeq, cliSince, realCli, linkLost>>

\* no rise of this cut's sequence (or no answer) for the CLI's window: exit typed unknown; the cut is not touched
CliSilentDue == Waiting /\ cliSince >= CliWin /\ Break # "cli_no_window"
CliSilent  == /\ CliSilentDue /\ cli' = "unknown"
              /\ UNCHANGED restVars /\ UNCHANGED <<link, pollOut, pollAge, lastSeq, cliSince, realCli, cliEarly, linkLost>>

\* the user's deadline, or (mutant) the --timeout as a total bound: the CLI exits; a live connection cancels the cut
CliDue     == /\ Waiting
              /\ (DL > 0 /\ total >= DL) \/ (Break = "cli_total_timeout" /\ total >= CapT)
CliGiveUp  == /\ CliDue
              /\ cli' = (IF DL > 0 /\ total >= DL THEN "deadline" ELSE "timeout")
              /\ cliEarly' = (cliEarly \/ ~Justified)
              /\ IF phase = "uploading" /\ link = "up"
                    THEN phase' = "cancelled" /\ inflight' = 0 /\ age' = 0 /\ hung' = FALSE
                    ELSE UNCHANGED <<phase, inflight, age, hung>>
              /\ UNCHANGED <<done, ever, since, real, total, attempts, other,
                             early, timedOutOnce, failedOnce, stallQueued, busyFalse, restarted, busyOwn, handle, hAge, lostOnce>>
              /\ UNCHANGED <<link, pollOut, pollAge, lastSeq, cliSince, realCli, linkLost>>

\* ---- time ----
\* an answer the server owes now: a terminal result; at the latest W after the request; with Prompt, a rise
AnswerDue == /\ Waiting /\ pollOut /\ link = "up"
             /\ Terminal \/ pollAge >= W \/ (Prompt /\ Seq > lastSeq)
CliClocks == /\ cliSince' = (IF Waiting THEN Min2(cliSince + 1, Wc + 1) ELSE cliSince)
             /\ realCli' = (IF Waiting THEN Min2(realCli + 1, Wc + 1) ELSE realCli)
             /\ pollAge' = (IF Waiting /\ pollOut THEN Min2(pollAge + 1, W) ELSE pollAge)
             /\ total' = Min2(total + 1, TCap)
\* every party answers its deadlines first; the admission answers at once (no waiting state)
TimeOK == /\ ~CapDue /\ ~CliDue /\ ~CliSilentDue /\ ~AnswerDue /\ ~(Waiting /\ ~pollOut)
          /\ ~(phase = "admitting" /\ Break # "queued_stalls")

\* time passes while the cut works (in the mutant, also while it queues)
Tick == /\ phase = "uploading" \/ Queued
        /\ since < W /\ TimeOK
        /\ inflight = 0 \/ age < P \/ Break = "no_call_deadline"
        /\ since' = since + 1
        /\ real' = Min2(real + 1, W + 1)
        /\ age' = (IF inflight # 0 THEN Min2(age + 1, P + 1) ELSE age)
        /\ CliClocks
        /\ UNCHANGED <<phase, done, ever, inflight, hung, attempts, other, cli, link, pollOut, lastSeq,
                       early, cliEarly, linkLost, timedOutOnce, failedOnce, stallQueued, busyFalse, restarted, busyOwn,
                       handle, hAge, lostOnce>>

\* time passes for a CLI whose answer is lost after the cut ended (over a live link the answer comes first)
CliTick == /\ phase \notin {"uploading", "admitting"} /\ Waiting /\ TimeOK
           /\ CliClocks
           /\ hAge' = (IF handle = "held" /\ Ended THEN Min2(hAge + 1, Wc) ELSE hAge)
           /\ UNCHANGED <<phase, done, ever, inflight, hung, age, since, real, attempts, other, cli, link, pollOut, lastSeq,
                          early, cliEarly, linkLost, timedOutOnce, failedOnce, stallQueued, busyFalse, restarted, busyOwn,
                          handle, lostOnce>>

Next == \/ Admit \/ Busy \/ OtherEnd
        \/ \E u \in Ups : Start(u)
        \/ Complete \/ CallTimeout \/ Publish \/ Fail \/ HolderRestart \/ Retry
        \/ Poll \/ InProgress \/ LinkDrop \/ OtherUpload
        \/ CliOk \/ CliBusy \/ CliUnknownId \/ RepostBusy \/ CliStalled \/ CliSilent \/ CliGiveUp
        \/ ReplyLost \/ Retire \/ OtherManual \/ CliGone
        \/ Tick \/ CliTick
Spec == Init /\ [][Next]_vars

\* ---- rules ----
\* the cut answers cut_stalled only after W steps with no completed step, never on a total bound
NoEarlyFail          == ~early
\* no attempt runs past W steps without a completed step (sending or cancelling a request is not progress)
NoSilentStall        == phase = "uploading" => real <= W
\* no request outlives its per-call deadline: the bound VolDelSweep's resweep window derives from
NoLongCall           == inflight # 0 => age <= P
\* steps done are never lost to a retry
ProgressKept         == ever \subseteq done
\* the CLI fails only on cut_stalled after W, or at the deadline the user chose
CliNoEarlyExit       == ~cliEarly
\* the CLI never waits past its window without a seen rise of THIS cut's sequence
CliNoSilentWait      == Waiting => realCli <= Wc
\* the CLI answers unknown only when its requests really went unanswered, or the holder restarted (the id is gone)
CliUnknownOnlySilent == cli = "unknown" => (linkLost \/ restarted)
\* the CLI never answers cut_busy because of its own running cut (it polls, never re-POSTs)
CliBusyNotOwn        == ~busyOwn
\* a cut that was never admitted never answers cut_stalled (waiting for the lock is not this cut's silence)
NoQueuedStall        == ~stallQueued
\* cut_busy only while another cut holds the capture lock
BusyOnlyWhenHeld     == ~busyFalse

\* ---- witnesses ----
WitSlowNoFail      == ~(cli = "ok" /\ total >= TCap /\ ~failedOnce)        \* a cut longer than any total bound, progressing: CLI exit 0
WitTimedOutThenPub == ~(cli = "ok" /\ timedOutOnce)                        \* a hung request cancelled at P and retried: CLI exit 0
WitCliStalled      == ~(cli = "stalled")                                   \* no progress for W: cut_stalled, CLI exit 1
WitStalledRetryPub == ~(phase = "published" /\ cli = "stalled")            \* the background retry keeps the steps and publishes
WitCliDeadline     == ~(cli = "deadline" /\ phase = "cancelled")           \* the user's deadline passes: CLI exits, cut cancelled
WitUnknownThenPub  == ~(cli = "unknown" /\ phase = "published")            \* requests unanswered: CLI unknown, the cut still publishes
WitBusy            == ~(cli = "busy")                                      \* another cut holds the lock: cut_busy at once, retryable exit
WitRestartUnknown  == ~(cli = "unknown" /\ restarted /\ ~linkLost)         \* the holder restarted: unknown cut id, CLI unknown over a live link
WitLostReplyThenOk == ~(cli = "ok" /\ lostOnce)                            \* the terminal reply was lost; the next poll still finds the handle
=============================================================================
