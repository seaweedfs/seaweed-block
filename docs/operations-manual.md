# Operations manual (v1.1.x, standalone walstore-chunk volumes)

This manual takes one host from nothing to a serving volume, and through snapshots, restore, stop, upgrade and
monitoring, with systemd. Every step gives the command to run. Links are for background only; you should not need
them to finish a step. The examples use one host with everything on loopback; the addresses to change for several
hosts are named where they appear. For the Kubernetes alpha line, see the
[Kubernetes quick start](quickstart-kubernetes.md).

Contents:

0. [Prerequisites](#0-prerequisites)
1. [Install the binaries and units](#1-install-the-binaries-and-units)
2. [Cluster spec and blockmaster](#2-cluster-spec-and-blockmaster)
3. [Create and attach a volume](#3-create-and-attach-a-volume)
4. [Stop a volume](#4-stop-a-volume)
5. [Snapshots, restore and verification](#5-snapshots-restore-and-verification)
6. [Upgrade and finalize the v1.1 format](#6-upgrade-and-finalize-the-v11-format)
7. [Isolation: one I/O share per process](#7-isolation-one-io-share-per-process)
8. [Monitoring](#8-monitoring)
9. [Typed errors and what to do](#9-typed-errors-and-what-to-do)
10. [Known limitations](#10-known-limitations)

## 0. Prerequisites

- **Linux with systemd and NVMe/TCP.** Ubuntu 24.04 is tested. Load the initiator and keep the clocks in sync:

  ```sh
  sudo apt-get install -y nvme-cli chrony
  sudo modprobe nvme_tcp
  ```

  Lease safety needs bounded clock skew between hosts. chrony's default `makestep 1 3` is fine
  ([clock safety](operator-guide.md#clock-safety-requirement)).
- **A SeaweedFS 4.53 cluster with exactly one filer.** A volume keeps its chunks in SeaweedFS through the filer's gRPC
  port (18888 by default). One master and one filer are required; a second filer is refused. For a single-host trial:

  ```sh
  # weed 4.53 from https://github.com/seaweedfs/seaweedfs/releases ; data on a disk with room for the chunks
  sudo systemd-run --unit=seaweedfs weed server -dir=/data/weed -ip=127.0.0.1 -filer \
    -volume.max=200 -master.volumeSizeLimitMB=1024
  ```

  The filer's gRPC address is then `127.0.0.1:18888`; this manual writes it as `FILER`.
- **A disk for the volume's local data.** Each volume keeps its WAL and local copy under
  `/var/lib/sw-block-volume/<volume>` (on the root disk by default; `--durable-root` moves it). Size the host with
  [size a host](operator-guide.md#size-a-host).

## 1. Install the binaries and units

**Get the binaries** `blockmaster`, `blockvolume` and `sw-block`, all three from one release (`TAG`, for example
`v1.1.0`). The GitHub release has no binary files: copy them out of the release image, or build them.

```sh
# from the image (the release page gives its digest)
docker create --name swb-extract ghcr.io/seaweedfs/seaweed-block:TAG
for b in blockmaster blockvolume sw-block; do docker cp swb-extract:/usr/local/bin/$b .; done
docker rm swb-extract

# or build from the tag with the Go version in go.mod (1.25)
git clone --branch TAG https://github.com/seaweedfs/seaweed-block && cd seaweed-block
for b in blockmaster blockvolume sw-block; do go build -o $b ./cmd/$b; done

./blockvolume --version
```

**Install them with the shipped units**, from the repository's `deploy/` directory at the same tag:

```sh
sudo useradd --system --no-create-home --shell /usr/sbin/nologin sw-block
sudo install -m 0755 blockmaster blockvolume sw-block /usr/local/bin/
sudo install -d -m 0750 -g sw-block /etc/sw-block
sudo install -m 0640 -g sw-block deploy/config/*.env /etc/sw-block/
sudo install -m 0644 deploy/systemd/*.service /etc/systemd/system/
sudo install -m 0644 deploy/systemd/sw-block.tmpfiles.conf /etc/tmpfiles.d/sw-block.conf
sudo systemd-tmpfiles --create /etc/tmpfiles.d/sw-block.conf    # /run/sw-block/locks; blockvolume needs it
sudo systemctl daemon-reload
```

Do **not** enable `sw-blockvolume.service`: it is the single-volume example for the `--topology` setup, which cannot
serve a walstore-chunk volume. This manual runs each volume as the template unit `sw-blockvolume@<volume>.service`,
which `sw-block volume start` creates (section 3). `sw-blockmaster.service` is enabled in section 2.

**Upgrade order** (also for later upgrades, section 6): the `sw-block` CLI first, then `blockmaster`, then each
`blockvolume`. A CLI works with holders of its own version and of one version older; an older CLI against a newer
holder is not supported. (The v1.0.2 notes' "CLI last" applied to upgrades within v1.0.x.)

**Authentication.** For production, set up mutual TLS for the control API ([authenticate the control
API](operator-guide.md#authenticate-the-control-api)). The examples here run on loopback without it.

## 2. Cluster spec and blockmaster

blockmaster needs a cluster spec (the nodes, and each volume with its size and home placement) and a lifecycle store.
The volume record comes from the cluster spec: there is no command that creates a volume.

1. **Write `/etc/sw-block/cluster-spec.yaml`:**

   ```yaml
   nodes:
     - server_id: s1
       data_addr: 127.0.0.1:9201      # several hosts: the address this host reaches blockmaster from, never loopback
       ctrl_addr: 127.0.0.1:9202
   volumes:
     - id: v1
       size_bytes: 4294967296         # 4 GiB; volume start's --size must equal it
       replication_factor: 1
       placements:
         - server_id: s1
           replica_id: r1
   ```

   ```sh
   sudo chgrp sw-block /etc/sw-block/cluster-spec.yaml && sudo chmod 0640 /etc/sw-block/cluster-spec.yaml
   ```

2. **Set these lines in `/etc/sw-block/blockmaster.env`** (the shipped unit turns them into flags; `--topology` and
   `--cluster-spec` together stop blockmaster, so the topology line stays empty):

   ```sh
   SWB_MASTER_TOPOLOGY=
   SWB_MASTER_EXPECTED_SLOTS=1
   SWB_MASTER_WORKSPACE_RPC=true
   SWB_MASTER_EXTRA_ARGS=--cluster-spec /etc/sw-block/cluster-spec.yaml --lifecycle-store /var/lib/sw-block-master/lifecycle --chunk-filer 127.0.0.1:18888 --chunk-path /swblock/chunks
   ```

   The lifecycle store must be under `/var/lib/sw-block-master` (the unit's state directory). Any other path is
   read-only under the unit, and blockmaster restarts in a loop with `read-only file system`.

3. **Start it and check:**

   ```sh
   sudo systemctl enable --now sw-blockmaster
   journalctl -u sw-blockmaster -n 20        # "new cluster: format level 1 (no prior authority state ...)"
   sw-block cluster format-level --master 127.0.0.1:9180               # format level 1
   sw-block ops workspace show --master 127.0.0.1:9180 --volume v1    # exit 0
   ```

blockmaster reads the cluster spec only at start: after editing it, `sudo systemctl restart sw-blockmaster`. Serving
volumes keep serving across that restart.

## 3. Create and attach a volume

1. **Add the volume to the cluster spec** with its `size_bytes`, restart blockmaster (section 2), and check it with
   `sw-block ops workspace show --master 127.0.0.1:9180 --volume <volume>` (exit 0).
2. **Start it** (root; `--size` must equal the spec's `size_bytes`):

   ```sh
   sudo sw-block volume start v1 --server-id s1 --replica-id r1 \
     --data-addr 127.0.0.1:9201 --ctrl-addr 127.0.0.1:9202 --status-addr 127.0.0.1:9203 \
     --size 4GiB --nvme-listen 127.0.0.1:4420 --chunk-filer 127.0.0.1:18888
   ```

   It writes `/etc/sw-block/volumes/v1.env`, starts `sw-blockvolume@v1.service`, waits until the volume is Healthy
   (default 2 minutes) and prints the `nvme connect` command. Running it again is safe.
3. **Attach the guest** with the printed command, then use the device:

   ```sh
   sudo nvme connect -t tcp -a 127.0.0.1 -s 4420 -n <the NQN the start printed>
   lsblk                                     # the new nvme device, model "SeaweedFS V3 BlockVol"
   ```

Sizes and start time:

- New volumes can be up to 1 TiB (1,099,511,627,776 bytes) once the cluster is at format level 1. New clusters start
  there; an upgraded cluster gets there with the finalize (section 6). Before that, a volume above 256 GiB in the
  cluster spec is **not registered**: blockmaster logs `size_requires_format_level_1 ... finalize the v1.1 format`
  and keeps running without it. Check blockmaster's log after adding a large volume. (`sw-block ops volume create`
  answers the same refusal with exit 78.)
- Start time grows with size: attach about 1.4 ms per GiB (about 4 s at 1 TiB), a restart after a kill about 1.5 ms
  per GiB (about 2.1 s at 1 TiB). Both are inside the 30 s startup window.
- `--recover-timeout` (default 30 s) is a no-progress window, not a total deadline. Each completed recovery step
  renews it, and it pauses while the volume waits for blockmaster. A full window without progress reports
  `recovery_stalled` (section 9).
- One live process per volume per host: a host lock keeps a second process for the same volume out; the
  assignment and the lease keep two hosts apart.

## 4. Stop a volume

```sh
sudo umount <mount point>
sudo nvme disconnect -n <NQN>
sudo sw-block volume stop v1
```

The stop refuses with exit 2 while a guest is connected (`guests: 1 guest connection(s) ... disconnect them first`).
It then takes a cut (so the object store has every write up to now), stops the unit, and ends with
`recovery point in the object store: the cut at <time>`. The unit stays enabled and starts again at boot;
`sudo sw-block volume start v1 ...` with the same flags starts it now. Running the stop again on a stopped volume
answers `not running (inactive): nothing to cut or stop`. When you know no guest uses the volume (a killed VM), add
`--force`.

## 5. Snapshots, restore and verification

**Take a snapshot** (crash-consistent; there is no guest freeze):

```sh
sw-block ops chunk snapshot --volume v1 --name snapA --status-addr 127.0.0.1:9203 --request-id snapA-1
# or, through the volume's unit:
sudo sw-block volume backup v1 --name bk1
sw-block ops chunk snapshots --volume v1 --master 127.0.0.1:9180 --chunk-filer 127.0.0.1:18888
```

A scheduled snapshot also appears (`sched-...`): holders take them by default.

**Restore a snapshot into a new volume.** The source keeps serving.

1. Add the target to the cluster spec **without `size_bytes`** (an entry with `size_bytes` creates an empty volume and
   the restore is refused with `target_exists`), and restart blockmaster:

   ```yaml
     - id: v2
       replication_factor: 1
       placements:
         - server_id: s1
           replica_id: r1
   ```

2. Restore, then start the new volume with the source's size. On the same host it needs its own ports:

   ```sh
   sw-block ops chunk restore --master 127.0.0.1:9180 --source v1 --snapshot snapA --target v2 \
     --chunk-filer 127.0.0.1:18888 --request-id restore-v2
   sudo sw-block volume start v2 --server-id s1 --replica-id r1 \
     --data-addr 127.0.0.1:9211 --ctrl-addr 127.0.0.1:9212 --status-addr 127.0.0.1:9213 \
     --size 4GiB --nvme-listen 127.0.0.1:4421 --chunk-filer 127.0.0.1:18888
   ```

   Connect it with the `nvme connect` command it prints. The data is the snapshot's.

**Verify a store** read-only:

```sh
sw-block ops chunk verify --master 127.0.0.1:9180 --volume v1 --chunk-filer 127.0.0.1:18888 --orphans
sw-block ops chunk verify --master 127.0.0.1:9180 --volume v1 --chunk-filer 127.0.0.1:18888 --depth data --timeout 10m
```

`--depth data` needs `--timeout`. `--timeout` is a no-progress window (each completed read renews it); `--deadline`
optionally bounds the whole pass. Exit codes: 0 clean, 3 completed with findings, 1 could not complete (the answer
says why), 2 usage.

**Space.** A snapshot deleted with `ops chunk snapshot-delete` is cleaned at the next maintenance pass
(`--chunk-maintenance-interval`, default 1 h), and the disk space returns when SeaweedFS vacuums its volumes. Never
run SeaweedFS `volume.fsck` with its delete flags on a cluster holding chunk volumes.

## 6. Upgrade and finalize the v1.1 format

An upgraded cluster keeps writing the v1.0 format until you finalize; until then you can go back.

1. **The CLI first:** install the new `sw-block`. It works against the old blockmaster and holders, except
   `sw-block cluster format-level` and `finalize-format`, which answer `Unimplemented` (exit 1) until blockmaster is
   v1.1.
2. **blockmaster:** replace `/usr/local/bin/blockmaster`, then `sudo systemctl restart sw-blockmaster`. Its log says
   `format level 0`. Volumes keep serving.
3. **Each holder:** replace `/usr/local/bin/blockvolume`, then `sudo systemctl restart sw-blockvolume@<volume>`. A
   connected guest can stay connected: the volume is back in about a second, with its data.
   **Going back** before the finalize: put the v1.0.x binaries back and restart the same way.
4. **Finalize** once every holder runs v1.1:

   ```sh
   sw-block cluster finalize-format --master 127.0.0.1:9180 --json
   ```

   - Refused (exit 2, `FORMAT_HOSTS_TOO_OLD`) while a holder still runs v1.0.x: it reports format level 0 and is
     named in `hosts` (for example `"reported":"volume w1 reads level 0"`). Upgrade it, or move its volume, and run
     the finalize again.
   - Hosts the master cannot confirm and that do not block are listed in `listed`: a held volume with no report or a
     stale one, a host with no report, and an old process that holds no volume.
   - Exit codes: **0** finalized or already finalized; **2** refused; **75** blockmaster unreachable, retry; **1** any
     other failure (the level is unchanged).
5. **Restart each holder after the finalize** (`sudo systemctl restart sw-blockvolume@<volume>`). A holder keeps the
   format level it attached at (its `/status` shows `"FormatLevel":0`) until it restarts. Until then its cuts can fail
   with `format_level_below_head_version` and snapshots can answer `no_progress ... snapshot stalled` for several
   minutes.
6. **Retire** a host that holds nothing and will not come back:
   `sw-block cluster retire-host --server <id> --confirm <id> --master 127.0.0.1:9180`. It is refused while the host
   holds a volume (`HOST_HOLDS_WORK`, each volume named).

The finalize is **one-way**. Afterwards a v1.0.x blockmaster on the store refuses to start, with
`corrupt record: envelope version 2 unsupported` and `json: cannot unmarshal number into Go value of type
master.attestedStores`. A v1.0.x holder gets no volume: it exits 75 (`assignment_timeout`), and cluster status shows
`binary_too_old` for it (section 8). None of this means damage: do not rebuild anything; start v1.1 again.

## 7. Isolation: one I/O share per process

Give each volume process, blockmaster and the SeaweedFS processes their own I/O share. Each systemd unit is already
its own cgroup, but the shipped units set no I/O limit and the `io` controller is not enabled by default. Setting a
property enables it. Use a bandwidth cap on the device that holds the process's data:

```sh
# the disk holding /var/lib/sw-block-volume (or --durable-root); find it with: df /var/lib/sw-block-volume
sudo systemctl set-property sw-blockvolume@v1 "IOWriteBandwidthMax=/dev/nvme0n1 400M"
sudo systemctl set-property sw-blockmaster "IOWriteBandwidthMax=/dev/nvme0n1 100M"
sudo systemctl set-property seaweedfs "IOWriteBandwidthMax=/dev/nvme0n1 400M"
```

The settings apply at once to running units and persist. `IOWeight=` alone gives no isolation on a default Ubuntu
host: with the `none` I/O scheduler (the default for NVMe and SSDs), weights are not enforced unless BFQ or blk-iocost
is configured.

Why:

- **Per volume.** One cap shared by several volume processes is one queue. One volume's writeback burst can hold
  another's sync past its 30 s startup window, and that volume reports `recovery_stalled`. Only the WAL fence's zero
  writes bypass the page cache (on Linux, aligned bytes, where the filesystem accepts O_DIRECT); every other write goes
  through it, and even direct writes wait in their cgroup's queue.
- **blockmaster.** A volume's first lease grant and a primary's store attestation are written durably by blockmaster
  before they are answered. On a master starved of I/O those writes outlast the holder's 2 s request, and the volume
  serves nothing until they complete. At format level 1, lease renewals do not write.
- **The filer.** Cuts, snapshots and moves go through it.

## 8. Monitoring

- **One command for a start-up failure**, run on the volume's host with its server id and status address:

  ```sh
  sw-block shell -master 127.0.0.1:9180 -server-id s1 -status-addr 127.0.0.1:9203 -c "cluster.check"
  ```

  Without `-server-id` (it defaults to the hostname) and `-status-addr`, the holder's checks print
  `not checked here`. Each `FAIL` names its section in [Troubleshooting](troubleshooting.md). Two FAILs are known not
  to mean a fault in v1.1.0:
  - `master.lifecycle` fails with `workspace move requires an existing RF1 volume` on a correct cluster-spec setup; its
    printed cure (`blockmaster runs without --lifecycle-store`) does not apply. Check the setup with
    `sw-block ops workspace show --master 127.0.0.1:9180 --volume v1` (exit 0) instead.
  - `volume.cleaning` fails with `no cleaning pass completed since start` for up to `--chunk-maintenance-interval`
    (1 h) after each holder start.
- **Cluster status:** `sw-block shell -master 127.0.0.1:9180 -c "cluster.status -o json"` prints every volume and node
  with its conditions. A volume whose holder runs an old binary has a condition with reason `binary_too_old`, naming
  the server and the format level it reported.
- **Holder status** (the `--status-addr` listener, loopback only; every field is in the
  [status schema](status-schema.md)):
  - `curl -s 127.0.0.1:9203/status`: health, `FormatLevel`, `NotReadyReason`, `MasterWait`.
  - `GET /status/recovery-progress`: `CounterProgressAt` (the last completed WAL replay record or synced fence slice
    only), `LastProgress` (the last progress of any recovery phase), `Stalled`, `AwaitingAuthority`, `FenceBytes`,
    `ReplayRecords`. An unchanged `CounterProgressAt` alone does not mean a stall.
  - `GET /status/durable`: `CheckpointPersistence` with the reclaim progress (`ReclaimedBytes`, `FlusherPhase`,
    `LastExtentWrite`) and the fence counters (`FenceZeroed`, `FenceSkips`).
  - `GET /status/peers` for replication. (`GET /status/recovery` exists only on a holder started with recovery
    enabled; on a standalone holder it answers 404.)
- **Logs:** `journalctl -u sw-blockmaster` and `journalctl -u sw-blockvolume@<volume>`
  ([logs and verbosity](operator-guide.md#logs-and-verbosity)).

## 9. Typed errors and what to do

Volume status (`/status`, heartbeats, cluster status):

| What you see | Meaning | What to do |
|---|---|---|
| `NotReadyReason: lease_not_held`, `MasterWait.Reason: unreachable` | The holder cannot reach blockmaster, so it has no lease and serves nothing. | Start or reach blockmaster; the volume serves again by itself. |
| `RecoveryWait` = `awaiting_authority` (recovery-progress `AwaitingAuthority: true`) | Recovery finished; the volume waits for blockmaster's assignment. The startup window is paused. | As above. |
| `recovery_stalled` | No recovery step completed for a whole startup window. | Look for disk starvation (section 7). The volume serves no I/O and continues once the disk serves it. |
| `binary_too_old` | The holder's binary reads an older format than the cluster's; it gets no assignment. | Upgrade that host to v1.1. |
| `wal_corrupt` | The local WAL failed an integrity check. | Do not delete the store. Collect logs and status, and report it. |
| `io_error` | A local I/O error latched the store. | Check the disk; restart the volume after the disk is healthy. |
| `store_format_newer`, `head_newer_version` (exit 78) | The store or HEAD was written by a later version. | Run the later version. The unit does not restart a final exit. |

`sw-block` commands (typed `code` or `reason` in the JSON answer):

| Code or reason | Seen from | Meaning | What to do |
|---|---|---|---|
| `FORMAT_HOSTS_TOO_OLD` (exit 2) | finalize | A holder of a volume reports an older format. | Upgrade or move each host in `hosts`. |
| `HOST_HOLDS_WORK` (exit 2) | retire-host | The host still holds the volumes named. | Move or delete them first. |
| `BINARY_TOO_OLD` | move preview | The move target runs an older binary. | Upgrade the target, or choose another. |
| `SIZE_REQUIRES_FORMAT_LEVEL_1` (exit 78) | `ops volume create` | A volume above 256 GiB before the finalize. | Finalize (section 6), or a smaller volume. (From the cluster spec it is a blockmaster log line, section 3.) |
| `deadline_exceeded` (retryable) | verify and others | The window or deadline passed; a verify pass stopped without progress. | Retry. If it repeats, look for a slow filer or a starved disk. |
| `remote_unavailable` (retryable) | holder calls | The filer or master could not be reached. | Retry once it is reachable. |
| `internal` | `ops chunk` commands with `--chunk-filer` | Also what an unreachable filer gives in v1.1.0 (not yet typed `remote_unavailable`). | Check the filer address and that the filer runs; then retry. |
| `remote_full` | cuts, snapshots | The chunk store has no space. | Add capacity, then retry. |
| `queue_full` | cuts, snapshots | Reclamation work must drain before another producer publishes. | Retry later. |
| `no_progress` (retryable) | snapshot, snapshot-delete | (a) A snapshot stalled: retrying with the same request id settles it, which can take several minutes (for example right after a finalize, section 6). (b) A snapshot delete blocked by a restored volume that depends on the snapshot: retrying does not help until that volume is deleted. | (a) Keep retrying with the same id. (b) Delete the dependent volume first, or keep the snapshot. |
| `outcome_unknown` | various | The request may or may not have taken effect. | See below. |
| `snapshot_exists`, `snapshot_limit` | snapshot | Name taken, or too many snapshots. | Use another name, or delete old snapshots. |
| `snapshot_not_found` | restore | No snapshot of that name. | Check `ops chunk snapshots`. |
| `not_found` | snapshot-delete | No snapshot of that name. | Nothing to delete. |
| `snapshot_deleting` | snapshot, restore | The snapshot is being deleted. | Wait for the delete. |
| `target_exists` | restore | The target already exists, or belongs to another restore request. | Use a new target name (a deleted name is never created again). |
| `geometry_mismatch`, `not_chunk_volume`, `invalid_name` | restore, snapshot | The target or the name does not fit. | Correct the command. |
| guests refusal (exit 2) | `volume stop` | A guest is still connected. | Unmount, `nvme disconnect`, stop again (section 4). |

**After an unknown outcome.**

- **Commands with `--request-id`** (`ops chunk snapshot`, `snapshot-delete`, `restore`, `volume-delete`,
  `ops workspace move`, also with `--clean`, and `ops workspace force-move`): repeat the command with the same request
  id until it answers. The answer settles what happened. This can take several minutes.
- **`ops chunk cut`** has no request id. Repeat the cut: a later cut gives a later durable point. It does not tell you
  whether the earlier cut committed; check the volume's snapshots and its last cut in status for that.
- **`volume stop`**: run the same `sudo sw-block volume stop <volume>` again. The unit keeps running until a stop
  succeeds.

Exit codes differ per command; the command's `--help` states them. Most use **0** done, **1** failed, **2** usage or
refused, **75** transient (retry) and **78** final (do not retry).

## 10. Known limitations

As released in v1.1.0 ([release notes](https://github.com/seaweedfs/seaweed-block/releases/tag/v1.1.0)); a later
v1.1.x may lift them:

- **Long manual cuts.** A manual cut whose upload runs longer than about five minutes ends `cut_aborted`. The chunks
  it uploaded are kept: repeat the cut, which reuses them, or give it a longer `--timeout`.
- **Stopping right after a fill.** Stopping a large volume soon after it was filled can answer that the cut's outcome
  is unknown, with the unit left running. Run the same `sudo sw-block volume stop` again.
- **Cleaning near 1 TiB.** On volumes near 1 TiB, a cleaning pass may not finish.
- **CLI first.** The manual cut API changes in v1.1.1. Use the newest `sw-block` CLI, and upgrade it first
  (section 1).
- **After the finalize**, restart each holder (section 6).
- **Two `cluster.check` FAILs** that are not faults (section 8).

In every v1.1.x:

- **Volume size** is at most 1 TiB, and start time grows with size (section 3).
- **The first restart right after a large fill** can take seconds longer than later restarts, while the kernel writes
  back the fill.
- **One filer per chunk store**: it is a single point of availability for cuts, snapshots and moves.
- **No guest freeze**: snapshots are crash-consistent only.
- **Shared I/O caps** can starve a volume or blockmaster (section 7).
- **The finalize is one-way** (section 6).
- **Unauthenticated chunk control endpoint**: keep `--chunk-control-endpoint` on loopback.
- **Cleaning is on by default**, and space returns only after the next maintenance pass and a SeaweedFS vacuum.
