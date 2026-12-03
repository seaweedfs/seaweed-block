# Maintenance admission boundaries

This is process-local scheduling for one `BCatalog` and a full volume identity.
It never replaces a holder check, session, conditional HEAD write, or conditional
Mark/Delete. An independent CLI/catalog has no shared waiter and keeps
`layout_busy` and its own command window.

## Publisher entries

Every entry below registers before reading/planning its publication and releases
on all exits. Publisher interests are not exclusive writer locks: simultaneous,
nested and duplicate-volume interests coexist; their existing HEAD CAS decides.

| Entry | Volumes marked | Publication |
|---|---|---|
| `LayoutRemote.beginSessionLocked` (Begin, first upload, empty-image snapshot) | its attached volume | initial snap activity; the subsequent commit is protected by that activity |
| `BCatalog.Retain` (non-dry-run) | retained volume | automatic snapshot retirement |
| `BCatalog.DeleteSnapshot` | named volume | legacy/name-only snapshot deletion |
| `BCatalog.RunSnapshotDeleteOperation` | request volume | logical delete plus intent; staging/helper calls inherit this entry |
| `BCatalog.Restore` | source and target | source dependency and target creation |
| `BCatalog.ReleaseTarget` | source and target | target proof/tombstone and source dependency release |
| `BCatalog.DeleteVolume` | target, then the sources discovered from its actual roots | deleting/deleted and source dependency release |
| `BCatalog.CleanSnapshotDeletePage` | intent volume | persisted intent cursor publication |
| `LayoutRemote.Clean` intent loop | its volume, per consumed page | persisted intent cursor publication; no clean activity is open yet |

A cut first cancels/joins its own cleaner, as before, then registers before
waiting on another batch. Waiting is bounded by the existing caller context;
cancellation withdraws interest. No storage call runs with the admission mutex
held. Multi-volume operations release every earlier interest if a later wait is
cancelled. The list of release callbacks is O(V) in the already-discovered source
volumes for volume deletion, and at most two for restore/release; it contains no
object identities. The per-volume cursor/admission state remains O(1).

## Clean entries and transfer

| Entry | Admission lifetime |
|---|---|
| `LayoutRemote.Clean` initial `RunBeginClean` | acquired outside the remote mutex, before opening the initial activity |
| `BCatalog.RemoveUnreachableAll` initial `endCleanBatch` | after durable close/settlement, releases the initial lease before any per-page acquisition |
| optimistic/fallback page in `RemoveUnreachableAll` | acquired before Begin and released after close/settlement |

The initial lease release uses `sync.Once`. The remote defers the same release
for an error or a non-catalog callback. A synchronous publisher carrying the exact live batch context registers its
interest without waiting on itself. It still executes every original kernel
guard: name-only deletion may preserve clean activity, while a new snap Begin
still refuses busy. Once that lease is released its context cannot bypass a
later batch. The private context token is scheduling provenance, not authority. A callback
holding a clean lease does not wait on another volume's held clean: it gets
retryable `layout_busy`, and earlier interests unwind, preventing a cross-volume
wait cycle. Ordinary multi-volume publishers hold no clean lease and wait within
their existing caller context.
Holding the initial lease while asking
for a page lease would wait on itself; the transfer control rejects that case.
Production compatibility cleaning uses the catalog callback; arbitrary callback
code retains its existing caller cancellation/join contract and is not a new
promise that arbitrary code completes in five seconds.

## Entries outside PubWaitOne

- Fresh `CreateVolume` and startup conditional-write probes: there is no attached
  cleaner for that new full identity. These retain exclusive-create semantics.
- `SetRetention`, receipt/index writes and admission-target reads: they do not
  publish HEAD. A retention dry run is read-only and marks nothing.
- Holder claim/start, fencing and abort/rollback/stop settlement: authority or
  recovery boundaries, not publishers that wait behind cleaning. Their existing
  checks and conditional updates remain unchanged.
- Direct low-level `layout.Run*`/`LayoutStore.UpdateHead` users not entering
  through this catalog/remote: no catalog scheduling guarantee. Kernel safety
  still applies; those interfaces do not manufacture a shared waiter.
- Another process/catalog: no PubWaitOne guarantee; typed retryable busy and the
  command window apply.

PubWaitOne describes independently arriving publishers. Synchronous calls
carrying the exact live batch context execute their existing kernel transition
inside that batch; they are not queued behind their own return. SnapshotRemoval
and StaleClean retain their safety checks for that case.

These exclusions define the model projection scope for review; they are not
permission to bypass a public publisher entry in the holder path.

## Discriminating control

`TestMaintenanceRetainPublisherPrecedesANewCleanPass` registers real Retain behind
a held batch, then pauses it before its HEAD read. A new real remote Clean must
not enter until retention has actually retired the expired snapshot. Its callback
then runs the real catalog sweep, proving initial-to-page transfer completes.
Removing Retain registration, bypassing initial admission, or retaining the
initial lease through page admission each makes this same control fail.
Nested/duplicate catalog publication and partial multi-volume cancellation have
separate controls. All timing controls use virtual time; Linux/race qualification
is separate.
