# Seaweed Block for AI agents

A durable, movable block workspace for agents: local-disk speed for real developer workloads, and checkpoints that
are actually in object storage. It is self-hosted on SeaweedFS, under Apache-2.0.

This page is for people who run coding-agent sandboxes, long-lived agent workspaces or RL rollouts. Every number
below is measured, with its source and the build it was measured on. Anything not yet built is marked as a design
goal for v1.2.

## What it is

An agent workspace disk is one block volume held by one host (`walstore-chunk`, single replica; supported since
v1.0, current in v1.1):

- **Writes are durable on the host.** A guest `fsync` returns after the write is on the host's disk.
- **Checkpoints ("cuts") are crash-consistent and in the object store before they count.** A cut uploads the changed
  chunks, then publishes them with one conditional write of the volume's HEAD. If the host is lost, the volume
  returns to the last confirmed cut.
- **A workspace moves.** Snapshot it, restore the snapshot into a new volume, or move the volume to another host. A
  stale holder is fenced: it can no longer write once the volume has moved.
- **Any guest can use it.** The volume is exported over NVMe/TCP or iSCSI, so it works with any VM, container or host,
  independently of the sandbox runtime.

Where recent writes cannot be lost (databases or queues in an agent's stack), the same product runs as a replicated
volume (RF=2/3) on the Kubernetes line instead; that path has its own non-claims: no RTO/RPO/SLO, and no NVMe ANA
failover parity.

## Local-disk speed for agent work

Measured on Firecracker with 4 vCPU, median of 3, on pre-release build f7a6305 (run swbd0a-r5, 2026-11-15, NVMe/TCP
loopback, with the local engine the `walstore-chunk` path builds on); see
[workspace measurements](workspace-measurements.md). These are measurements, not service levels.

| Workload | Seaweed Block | Local disk |
|---|---|---|
| `npm ci` | 2.14 s | 2.14 s |
| `git clone` | 7.10 s | 6.99 s |
| untar 100k files | 1.10 s | 1.06 s |

Metadata-heavy agent work runs at local-disk speed over NVMe/TCP. Against an early FUSE prototype (not FUSE file
systems in general), the same work was 4 to 36 times faster, flush included.

A guest `fsync`, measured separately after the group-commit fix (#173; one bare-metal lab host, Firecracker guest,
fio 4 KiB random writes with an `fsync` after each, median of 3 boots), took 3.59 ms at p50 over NVMe/TCP loopback,
against 2.74 ms on a local disk. Every guest `fsync` was verified to reach the backend sync (two backend syncs per
`fsync`); an unsafe-cache control showed none.

## Cheap checkpoint and rollback

A checkpoint is a snapshot of the volume; a rollback or a fork is a restore of that snapshot into a new volume.

| Operation | Measured | What it includes |
|---|---|---|
| snapshot of a 10 GiB volume | 0.18 ms | a host-side metadata proxy (published 2026-11-28): no network, no frontend |
| cut of 256 MiB of changed data, 8 parallel uploads | 434 ms | the same proxy (published 2026-11-28) |
| restore of a 1 TiB volume | 421 ms | metadata only (v1.1 candidate, Azure, 2026-12-02) |

Lifecycle timings at 1 TiB, measured once on a v1.1 candidate on Azure (2026-12-02), from invoking the command to
its completion with the master already running:

| Step | Measured | Where the time goes |
|---|---|---|
| create | about 214 ms | the test runner's per-command floor; the product's own time was not separated |
| attach | 3.85 s | about 1.86 s waiting for the master's next 2 s assignment push; about 1.54 s initialising the state of 262,144 chunks, which grows with size |
| attach a restored volume | 6.5 s | |
| stop (detach) | 5.42 s | about 5 s waiting for the next lease renewal |
| restart the holder on the same host | 2.09 s | |

These are not targets: the waits are polling periods.

## Safety under faults

Measured on v1.0.0-rc.3; these keep that version until they are rerun on v1.1:

- fault injection: 253 writes judged, 0 acknowledged writes lost;
- a planned move between two hosts: 512 blocks compared, 0 mismatched.

## v1.1 limits, said plainly

- At most 10 named restore points (snapshots) per workspace.
- Fan-out from snapshots is bounded: at most 4 restored volumes depend on one snapshot, and at most 16 on all the
  snapshots of one source volume together.
- Remote NVMe/TCP attach is for a trusted network only: the v1.1 target has no authentication. Use loopback or a
  trusted network; iSCSI offers CHAP.
- ublk is not a supported frontend in v1.1. Measured on the same host it gave an fsync p50 of 3.23 ms (against 3.59
  ms over NVMe/TCP loopback and 2.74 ms local), about 10% better on fsync-bound work only; metadata-heavy work is
  already at local speed over NVMe/TCP.

## Design goals for v1.2

These are candidates, decided at v1.2 scoping; none of them is a feature today:

- a same-host ublk frontend for microVM sandboxes (a host device passed to the VM as virtio-blk);
- sleep and wake without the polling waits above;
- remote NVMe/TCP with authentication;
- many volumes from one template, fork from a running volume, a host-shared chunk cache, TRIM, and 1,000 sandboxes
  from one snapshot.

## Where to go next

- [Workspace measurements](workspace-measurements.md): how the numbers above were taken.
- [User capabilities](user-capabilities.md): what each frontend and command supports.
- The v1.1 release notes: [releases/v1.1.md](releases/v1.1.md).
