#!/usr/bin/env bash
# Removes, on one node, what a Seaweed Block Kubernetes install leaves there for
# volumes that stayed after their PVC was deleted, once
# scripts/k8s-remove-released-volume.sh has removed each of them from the
# cluster: their iSCSI node records, their state directories and lock files,
# and on blockmaster's node blockmaster's stores. Run it as root on every node
# that ran a volume's generated pod or mounted the volume, and on blockmaster's
# node. It discards the data it removes.
#
# Usage: k8s-node-cleanup.sh [--volume PV]... [--volume-state PATH] [--master-state PATH]
#   --volume PV          one removed PV of this install (repeat for each)
#   --volume-state PATH  the state path the volume's generated Deployment
#                        mounted (k8s-remove-released-volume.sh prints it)
#   --master-state PATH  blockmaster's stores (blockmaster.stateHostPath),
#                        only on blockmaster's node, after every volume
#
# It refuses before removing anything if a blockvolume or blockmaster process
# runs on this node, a volume's lock is held, a volume's device is still
# mounted or has a session without a device, or the iSCSI state cannot be
# read; and it refuses before removing state if a session or record of these
# volumes remains after logout and delete. Only these volumes' targets
# (iqn ...:<PV>) and their own directories are touched.
set -euo pipefail

ISCSIADM="${ISCSIADM:-iscsiadm}"
PGREP="${PGREP:-pgrep}"
FINDMNT="${FINDMNT:-findmnt}"
FLOCK="${FLOCK:-flock}"
BYPATH="${SW_BLOCK_BYPATH_DIR:-/dev/disk/by-path}"
LOCKS="${SW_BLOCK_LOCK_DIR:-/run/sw-block/locks}"

volumes=()
vstate=""
mstate=""
usage() {
  echo "usage: k8s-node-cleanup.sh [--volume PV]... [--volume-state PATH] [--master-state PATH]" >&2
  exit 2
}
while [[ $# -gt 0 ]]; do
  case "$1" in
    --volume) [[ $# -ge 2 && -n "$2" ]] || usage; volumes+=("$2"); shift 2 ;;
    --volume-state) [[ $# -ge 2 && -n "$2" ]] || usage; vstate="$2"; shift 2 ;;
    --master-state) [[ $# -ge 2 && -n "$2" ]] || usage; mstate="$2"; shift 2 ;;
    *) usage ;;
  esac
done
[[ ${#volumes[@]} -gt 0 || -n "$mstate" ]] || usage
[[ -z "$vstate" || ${#volumes[@]} -gt 0 ]] || usage

refuse() {
  echo "[node-cleanup] refused: $*; nothing was removed" >&2
  exit 1
}

# iscsi_read MODE prints `iscsiadm -m MODE`, or nothing when there is none (exit 21).
iscsi_read() {
  local out rc=0
  out=$("$ISCSIADM" -m "$1" 2>&1) || rc=$?
  case "$rc" in
    0) printf '%s\n' "$out" ;;
    21) ;;
    *) refuse "cannot read iSCSI ${1}s (exit $rc): $out" ;;
  esac
}
# owned TEXT prints "portal target" for each line whose target is iqn...:<one of the volumes>.
owned() {
  local line word v portal
  while read -r line; do
    for word in $line; do
      for v in "${volumes[@]}"; do
        if [[ "$word" == iqn.*:"$v" ]]; then
          portal=$(grep -oE '[0-9A-Za-z.:-]+:[0-9]+,[0-9]+' <<<"$line" | head -1)
          echo "${portal%,*} $word"
        fi
      done
    done
  done <<<"$1"
}

# 1. No holder or blockmaster process on this node.
for p in blockvolume blockmaster; do
  rc=0
  "$PGREP" -x "$p" >/dev/null || rc=$?
  case "$rc" in
    0) refuse "a $p process runs on this node" ;;
    1) ;;
    *) refuse "cannot list processes (pgrep exit $rc)" ;;
  esac
done

# 2. No volume lock held, and no volume device mounted.
for v in "${volumes[@]}"; do
  if [[ -e "$LOCKS/$v.lock" ]] && ! "$FLOCK" -n "$LOCKS/$v.lock" true; then
    refuse "the lock of $v is held"
  fi
done
sessions=""
if [[ ${#volumes[@]} -gt 0 ]]; then
  sessions=$(iscsi_read session)
fi
for v in "${volumes[@]}"; do
  if ! grep -qE "iqn[^ ]*:$v( |$)" <<<"$sessions"; then
    continue
  fi
  dev=""
  for link in "$BYPATH"/*"$v"-lun-*; do
    [[ -e "$link" ]] || continue
    dev=$(readlink -f -- "$link")
    break
  done
  [[ -n "$dev" ]] || refuse "$v has an iSCSI session but no device under $BYPATH"
  if mounts=$("$FINDMNT" -n -o TARGET -S "$dev"); then
    [[ -z "$mounts" ]] || refuse "$v ($dev) is still mounted at: $(tr '\n' ' ' <<<"$mounts")"
  else
    rc=$?
    [[ "$rc" -eq 1 ]] || refuse "cannot read the mounts of $dev (findmnt exit $rc)"
  fi
done

# 3. Log out and delete these volumes' targets only, then re-read.
if [[ ${#volumes[@]} -gt 0 ]]; then
  records=$(iscsi_read node)
  while read -r portal target; do
    [[ -n "$target" ]] || continue
    if grep -qF -- "$target" <<<"$sessions"; then
      "$ISCSIADM" -m node -T "$target" -p "$portal" --logout >/dev/null || refuse "logout of $target at $portal failed"
    fi
    "$ISCSIADM" -m node -T "$target" -p "$portal" -o delete || refuse "delete of the record $target at $portal failed"
  done < <(owned "$records"; owned "$sessions")
  left=$(owned "$(iscsi_read session)"; owned "$(iscsi_read node)")
  [[ -z "$left" ]] || refuse "iSCSI sessions or records of these volumes remain: $left"
fi

# 4. Remove the volumes' own state and locks, then blockmaster's stores.
for v in "${volumes[@]}"; do
  rm -f -- "$LOCKS/$v.lock"
  if [[ -n "$vstate" ]]; then
    for d in "${vstate%/}"/*/"$v"-*; do
      if [[ -d "$d" ]]; then rm -rf -- "$d"; fi
    done
  fi
done
if [[ -n "$mstate" && -d "$mstate" ]]; then
  [[ -d "$mstate/authority" || -d "$mstate/lifecycle" ]] || refuse "$mstate holds no blockmaster stores (authority/, lifecycle/)"
  rm -rf -- "$mstate"
fi
echo "[node-cleanup] done: volumes=${volumes[*]:-none} volume_state=${vstate:-none} master_state=${mstate:-none}"
