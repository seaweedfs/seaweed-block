# CutTime r5

The model covers a cut's completed per-object steps, bounded individual
requests, inactivity window, immediate manual-cut busy refusal, and CLI
observation. The CLI starts once and polls read-only status by the holder's
in-memory cut ID. A restart loses that ID and answers unknown, without claiming
that the cut failed or discarding immutable stored work.

`recorded-r5` contains the model owner's supplied exhaustive run: 26/26
configurations as expected, no bound verdict. The safe configurations explored
15,901, 38,870 and 22,836 distinct states. All mutants violated their intended
invariants and all witnesses were reached; recorded rule coverage exited 0.
These are supplied results, not a new run performed by this change. Only
provenance comments in the source header were edited for this repository.

The CLI projection is covered by `TestCutCLI*`. Verification completion projects
`Complete` after the existing own-plan ownership/adoption proof, once per
object per attempt. The 262,144-object controls cover already-owned and adopted
objects; the conditional-conflict control proves attempts do not renew silence.
Server-side operation
ownership, terminal-handle retention and restart integration remain incomplete;
the PR stays Draft until those projections and their resource cells are closed.
