# Operations manual (v1.1.x, standalone walstore-chunk volumes)

This manual is the entry point for running seaweed-block v1.1.x with systemd: what to do, in order, and where the
detail lives. Each section gives the essentials and links to the page that has the full procedure. For the Kubernetes
alpha line, see the [Kubernetes quick start](quickstart-kubernetes.md) and the
[legacy V1 alpha operations manual](operations-v1.md).

Contents:

1. [Install](#1-install)
2. [Cluster spec and the lifecycle store](#2-cluster-spec-and-the-lifecycle-store)
3. [Create and attach a volume](#3-create-and-attach-a-volume)
4. [Snapshots, restore and verification](#4-snapshots-restore-and-verification)
5. [Upgrade and finalize the v1.1 format](#5-upgrade-and-finalize-the-v11-format)
6. [Isolation: one I/O share per process](#6-isolation-one-io-share-per-process)
7. [Monitoring](#7-monitoring)
8. [Typed errors and what to do](#8-typed-errors-and-what-to-do)
9. [Known limitations](#9-known-limitations)

## 1. Install

Follow [Standalone deployment](standalone-deployment.md) for the files, the units and the first checks. The points
operators most often miss:

- **Matching versions.** Use one release for `blockmaster`, `blockvolume` and `sw-block` ([get the matching
  files](standalone-deployment.md#get-the-matching-files)).
- **Upgrade order.** Upgrade the `sw-block` CLI first, then `blockmaster`, then each `blockvolume`
  ([upgrade order](standalone-deployment.md#upgrade-order)). A CLI works with holders of its own version and of one
  version older. The reverse is not supported: an older CLI against a newer holder can fail.
- **Host volume lock directory.** Install the tmpfiles.d entry, or `blockvolume` exits at start with `host volume lock
  directory unavailable` ([install](operator-guide.md#install)).
- **Status listener.** Start each `blockvolume` with `--status-addr 127.0.0.1:<port>`. Monitoring and `cluster.check`
  read it, and it listens on loopback only.
- **Clocks.** Lease safety needs bounded clock skew between hosts ([clock safety](operator-guide.md#clock-safety-requirement)).
- **Authentication.** Set up mutual TLS for the control API before production use ([authenticate the control
  API](operator-guide.md#authenticate-the-control-api)).
- **Sizing.** Size each host for its volumes' memory and disk ([size a host](operator-guide.md#size-a-host)).

## 2. Cluster spec and the lifecycle store

A production cluster runs `blockmaster` with a cluster spec and a lifecycle store:

```sh
blockmaster ... --cluster-spec /etc/sw-block/cluster-spec.yaml --lifecycle-store /var/lib/sw-block/lifecycle --workspace-rpc ...
```

- The cluster spec names the nodes, and each volume's home placement. The lifecycle store keeps the volumes, their
  placements and the node inventory durable across restarts.
- A `--topology`-only setup cannot move a volume at all. The cluster spec with a lifecycle store is required for
  moves and hand-overs ([limits](operator-guide.md#limits)).
- A cluster-spec edit takes effect after a `blockmaster` restart.
- After a volume moves, its home placement is intent only: the host the move issued the volume to holds it. The old
  home can be retired and does not block the format finalize. A restart and re-import of the cluster spec does not
  move the volume back.

[Required setup](standalone-deployment.md#required-setup-make-the-volume-known-to-blockmaster) shows the steps that
make a volume known to `blockmaster`.

## 3. Create and attach a volume

- **Size.** New volumes can be up to 1 TiB (1,099,511,627,776 bytes) once the cluster is at format level 1. New
  clusters start there. An upgraded cluster gets there with the finalize (section 5). Until then, a create above
  256 GiB is refused with `SIZE_REQUIRES_FORMAT_LEVEL_1` (exit 78), and the refusal names `sw-block cluster
  finalize-format`.
- **Start time grows with size.** Attach takes about 1.4 ms per GiB (about 4 s at 1 TiB, heap about 50 MB per TiB). A
  restart after a kill takes about 1.5 ms per GiB (about 2.1 s at 1 TiB). Both are inside the 30 s startup window.
- **One live process per volume per host.** The host lock keeps two processes for one volume apart on one host. The
  assignment and the lease keep two hosts apart ([volume lifecycle](volume-lifecycle.md#rule-one-live-process-per-volume-per-host)).
- **Startup window.** `--recover-timeout` (default 30 s) is a no-progress window, not a total deadline. Every
  completed recovery step renews it, and it pauses while the volume waits for `blockmaster`'s authority. A full window
  without progress reports `recovery_stalled` (section 8).

Planned hand-over, same-host restart, recovery after a crash and delete are in [Volume lifecycle](volume-lifecycle.md).

## 4. Snapshots, restore and verification

- **Snapshots** are crash-consistent: there is no guest freeze. Scheduled snapshots, deleting snapshots, and getting
  space back are in [Snapshots, restore and space](standalone-deployment.md#snapshots-restore-and-space-walstore-chunk).
- **Restore** a snapshot into a new volume: see [restoring a snapshot into a new
  volume](standalone-deployment.md#restoring-a-snapshot-into-a-new-volume).
- **Space returns late.** A snapshot deleted with `ops chunk snapshot-delete` is cleaned at the next maintenance pass
  (`--chunk-maintenance-interval`, default 1 h). The disk space returns when SeaweedFS vacuums its volumes.
- **Verify** a store read-only with `sw-block ops chunk verify` ([read-only store
  verification](standalone-deployment.md#read-only-store-verification)). `--timeout` is a no-progress window:
  every completed object read renews it, so a large volume with many snapshots is not cut off while it progresses.
  `--deadline` optionally bounds the whole pass. Exit codes: 0 clean, 3 completed with findings, 1 could not
  complete (the answer says why), 2 usage.
- **Never** run SeaweedFS `volume.fsck` with its delete flags on a cluster holding chunk volumes
  ([why](standalone-deployment.md#seaweedfs-maintenance-commands-that-destroy-chunk-volumes)).

## 5. Upgrade and finalize the v1.1 format

v1.1 keeps writing the v1.0 format, and `blockmaster` keeps v1.0's lease semantics, until the operator finalizes the
format. The [v1.1 release notes](releases/v1.1.md#upgrade) hold the full rules.

1. **Upgrade the binaries.** Upgrade the `sw-block` CLI first (it works with holders of its own version and one
   older, not the reverse), then `blockmaster`, then every `blockvolume`. Until you finalize, you can go back: stop the
   v1.1 binaries and start v1.0.x.
2. **Finalize** when every host that holds a volume runs v1.1:

   ```sh
   sw-block cluster finalize-format --master <addr> --json
   ```

   - The finalize is refused only while a process that holds a volume reports that it reads an older format. Each
     such host is named in `hosts`. Upgrade it, or move its volumes.
   - Hosts the master cannot confirm are listed in `listed` and do not block. That covers a held volume with no
     report or a stale one, a host with no report, and an old process that holds no volume. If such a host runs an
     old binary, the master refuses it at its grant (`binary_too_old`), and its volume shows the condition in
     cluster status (section 7).
   - Exit codes: **0** finalized or already finalized; **2** refused (`FORMAT_HOSTS_TOO_OLD`); **75** the master
     could not be reached, retry; **1** any other failure (the level is unchanged).
3. **Retire** a host that holds nothing and will not come back:

   ```sh
   sw-block cluster retire-host --server <id> --confirm <id> --master <addr>
   ```

   It is refused while the host still holds a volume (`HOST_HOLDS_WORK`, each held volume named).

The finalize is **one-way**. Afterwards a v1.0.x `blockmaster` refuses the store, and a v1.0.x holder gets no
volume. None of this means damage: do not rebuild a volume; start v1.1 again.

## 6. Isolation: one I/O share per process

Give **each volume process its own cgroup**, either its own `io.max` share or an `io.weight`. Do the same for
`blockmaster` and for the filer.

- **Why per volume.** One `io.max` shared by several volume processes is one queue. One process's writeback burst
  can hold another's sync for longer than its 30 s startup window, and recovery then reports `recovery_stalled`.
  Only one recovery step bypasses the page cache: the WAL fence's zero writes, on Linux, for their aligned bytes,
  where the filesystem accepts O_DIRECT. Unaligned edges go through the page cache, and so does the whole fence where
  O_DIRECT is refused. Every other write goes through it too. Even the direct writes still wait in their cgroup's
  queue, so the separate share is what keeps one volume from starving another.
- **Why the master.** A volume's first lease grant, and a primary's store attestation, are written durably by
  `blockmaster` before they are answered. On a master starved of I/O, those writes outlast the holder's 2 s request,
  and the volume reports no lease and serves nothing until the master's disk serves them. At format level 1,
  lease renewals do not write. `blockmaster` normally runs on its own host or in its own cgroup.
- **Why the filer.** Cuts, snapshots and moves go through the filer, so give it its own share too.

Refusing service while the lease is expired is the intended fail-safe. Give `blockmaster` its own I/O share rather
than raising timeouts.

## 7. Monitoring

- **One command for a start-up failure:** `cluster.check` in `sw-block shell` runs the checks in start-up order. Each
  `FAIL` names its section in [Troubleshooting](troubleshooting.md), with the cure. Run it on the volume's host for the
  holder's own checks.
- **Cluster status:** `sw-block shell -master <addr> -c "cluster.status -o json"` prints every volume and node with
  its conditions. A volume whose holder is refused by the format gate has a condition with reason `binary_too_old`,
  naming the server and the format level it reported.
- **Holder status** (the `--status-addr` listener, loopback only). Every field is in the [status schema](status-schema.md):
  - `GET /status/recovery-progress`: `CounterProgressAt` (the last completed WAL replay record or synced fence
    slice only), `LastProgress` (the last progress of any recovery phase, including the end of an authority wait),
    `Stalled`, `AwaitingAuthority`, `FenceBytes`, `ReplayRecords`. An unchanged `CounterProgressAt` alone does not mean
    a stall: other phases move only `LastProgress`.
  - `GET /status/durable`: `CheckpointPersistence`, the reclaim progress (`ReclaimedBytes`, `FlusherPhase`,
    `LastExtentWrite`) and the fence counters (`FenceZeroed`, `FenceSkips`).
  - `GET /status/recovery` and `GET /status/peers` for recovery and replication.
- **Logs:** see [logs and verbosity](operator-guide.md#logs-and-verbosity).

## 8. Typed errors and what to do

Volume status (`/status`, heartbeats, cluster status):

| Reason | Meaning | What to do |
|---|---|---|
| `recovery_stalled` | No recovery step completed for a whole startup window. | Look for disk starvation on the host (section 6). The volume serves no I/O; it continues once the disk serves it. |
| `awaiting_authority` | Recovery finished; the volume waits for `blockmaster`'s assignment. The window is paused. | Check the master and the volume's lease (`cluster.check`: `volume.assigned`, `volume.lease`). |
| `binary_too_old` | The holder's binary reads an older format than the cluster's; the master grants it nothing. | Upgrade that host to v1.1. |
| `wal_corrupt` | The local WAL failed an integrity check. | Do not delete the store. Collect logs and status, and report it. |
| `io_error` | A local I/O error latched the store. | Check the disk. Restart the volume after the disk is healthy. |
| `store_format_newer`, `head_newer_version` (exit 78) | The store or HEAD was written by a later version. | Run the later version. The unit does not restart a final exit. |

`sw-block` commands (typed `reason` or `code` in `--json`):

| Code or reason | Meaning | What to do |
|---|---|---|
| `FORMAT_HOSTS_TOO_OLD` (finalize, exit 2) | A process holding a volume reports an older format. | Upgrade or move each host named in `hosts`. |
| `HOST_HOLDS_WORK` (retire-host, exit 2) | The host still holds the volumes named. | Move or delete them first. |
| `BINARY_TOO_OLD` (move preview) | The move target runs an older binary. | Upgrade the target, or choose another. |
| `SIZE_REQUIRES_FORMAT_LEVEL_1` (exit 78) | A volume above 256 GiB before the finalize. | Finalize the format (section 5), or create a smaller volume. |
| `deadline_exceeded` (retryable) | The command's window or deadline passed. A verify pass stopped without progress. | Retry. If it repeats, look for a slow filer or a starved disk. |
| `remote_unavailable` (retryable) | The filer or master could not be reached. | Retry once it is reachable. |
| `remote_full` | The chunk store has no space. | Add capacity, then retry. |
| `queue_full` | Reclamation work must drain before another producer publishes. | Retry later. |
| `outcome_unknown` | The request may or may not have taken effect. | Depends on the command, below the table. |
| `snapshot_exists`, `snapshot_not_found`, `snapshot_deleting`, `snapshot_limit` | Snapshot name or count conflicts. | Use another name, wait for the delete, or delete old snapshots. |
| `target_exists`, `geometry_mismatch`, `not_chunk_volume`, `invalid_name` | The restore target or the name does not fit. | Correct the command. |

**After an unknown outcome.**

- **Commands with `--request-id`** (`ops chunk snapshot`, `snapshot-delete`, `restore`, `volume-delete`,
  `ops workspace move`, also with `--clean`, and `ops workspace force-move`): repeat the command with the same request
  id. The answer settles what happened.
- **`ops chunk cut`** has no request id. Repeat the cut: a later cut gives a later durable point. It does not tell you
  whether the earlier cut committed; check the volume's snapshots and its last cut in status for that.
- **`volume stop`**: run the same `sw-block volume stop` again. The unit keeps running until a stop succeeds.

Exit codes differ per command. The command's page and its `--help` state them. Most commands use **0** done, **1**
failed, **2** usage or refused, **75** transient (retry) and **78** final (do not retry).

## 9. Known limitations

As released in v1.1.0 (see the v1.1 release notes on the release branch); a later v1.1.x may lift them:

- **Long manual cuts.** A manual cut whose upload runs longer than about five minutes ends `cut_aborted`. The chunks
  it uploaded are kept: repeat the cut, which reuses them, or give it a longer `--timeout`.
- **Stopping right after a fill.** Stopping a large volume soon after it was filled can answer that the cut's outcome
  is unknown, with the unit left running. Run the same `sw-block volume stop` again.
- **Cleaning near 1 TiB.** On volumes near 1 TiB, a cleaning pass may not finish.
- **CLI first.** The manual cut API changes in v1.1.1. Use the newest `sw-block` CLI, and upgrade it first
  (section 1).

In every v1.1.x:

- **Volume size** is at most 1 TiB, and start time grows with size (section 3).
- **The first restart right after a large fill** can take seconds longer than later restarts, while the kernel writes
  back the fill.
- **One filer per chunk store**: it is a single point of availability for cuts, snapshots and moves.
- **No guest freeze**: snapshots are crash-consistent only.
- **Shared I/O caps** can starve a volume or `blockmaster` (section 6).
- **The finalize is one-way** (section 5).
- **Unauthenticated chunk control endpoint**: keep `--chunk-control-endpoint` on loopback.
- **Cleaning is on by default**, and space returns only after the next maintenance pass and a SeaweedFS vacuum.

The full list is in the operator guide's [limits](operator-guide.md#limits) and in [what this release does not
do](volume-lifecycle.md#what-this-release-does-not-do).
