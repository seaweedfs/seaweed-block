#!/usr/bin/env bash
# Removes one volume that v1.1.x keeps after its PVC was deleted: the PV stays
# Released and its generated blockvolume Deployment keeps running. Run it after
# `helm uninstall`, once per PV of this install. It discards the volume's data.
#
# Usage: k8s-remove-released-volume.sh NAMESPACE PV
#   NAMESPACE  the release namespace (where the generated Deployments run)
#   PV         one PV this install provisioned
#
# It refuses, changing nothing, unless all of these hold:
#   - blockmaster no longer runs in NAMESPACE (the release is uninstalled);
#   - the PV is a block.csi.seaweedfs.com volume and is Released;
#   - every Deployment in NAMESPACE labelled with this volume was generated for
#     the PVC the PV was bound to (its pvc-uid annotation is the PV's claim UID).
# Then it deletes those Deployments, waits until their pods are gone, deletes
# the PV and drops the PV's finalizers (no driver is left to finish the delete).
set -euo pipefail

KUBECTL="${KUBECTL:-kubectl}"
DRIVER=block.csi.seaweedfs.com
ns="${1:?usage: k8s-remove-released-volume.sh NAMESPACE PV}"
pv="${2:?usage: k8s-remove-released-volume.sh NAMESPACE PV}"

refuse() {
  echo "[remove-volume] refused: $*; nothing was changed" >&2
  exit 1
}

if out=$("$KUBECTL" -n "$ns" get deploy sw-blockmaster -o name 2>&1); then
  refuse "blockmaster still runs in $ns: run helm uninstall first"
fi
case "$out" in
  *NotFound* | *"not found"*) ;;
  *) refuse "cannot tell whether blockmaster runs in $ns: $out" ;;
esac

fields=$("$KUBECTL" get pv "$pv" -o go-template='{{.spec.csi.driver}} {{.status.phase}} {{.spec.claimRef.uid}}') ||
  refuse "cannot read PV $pv"
read -r driver phase uid <<<"$fields"
[[ "$driver" == "$DRIVER" ]] || refuse "$pv is not a $DRIVER volume (driver: ${driver:-none})"
[[ "$phase" == Released ]] || refuse "$pv is ${phase:-unknown}, not Released: its PVC still exists or it is not deleted"
[[ -n "$uid" && "$uid" != "<no value>" ]] || refuse "$pv has no claim UID"

deploys=$("$KUBECTL" -n "$ns" get deploy -l "sw-block.seaweedfs.com/volume=$pv" \
  -o go-template='{{range .items}}{{.metadata.name}}={{with index .metadata.annotations "sw-block.seaweedfs.com/pvc-uid"}}{{.}}{{else}}none{{end}} {{end}}') ||
  refuse "cannot list the generated Deployments of $pv"
for d in $deploys; do
  [[ "${d#*=}" == "$uid" ]] || refuse "Deployment $ns/${d%%=*} was generated for PVC uid ${d#*=}, not for $pv's claim $uid"
done

placement=$("$KUBECTL" -n "$ns" get deploy -l "sw-block.seaweedfs.com/volume=$pv"   -o go-template='{{range .items}}{{index .spec.template.spec.nodeSelector "kubernetes.io/hostname"}}:{{range .spec.template.spec.volumes}}{{if eq .name "state"}}{{.hostPath.path}}{{end}}{{end}} {{end}}') ||
  refuse "cannot read where the generated Deployments of $pv run"
echo "[remove-volume] $pv: its generated pods ran on node:state path ${placement:-none}; run k8s-node-cleanup.sh on each of those nodes and on blockmaster's node"
for d in $deploys; do
  "$KUBECTL" -n "$ns" delete deploy "${d%%=*}" --wait=true --timeout=120s
done
"$KUBECTL" -n "$ns" wait --for=delete pod -l "sw-block.seaweedfs.com/volume=$pv" --timeout=120s
"$KUBECTL" delete pv "$pv" --wait=false
"$KUBECTL" patch pv "$pv" --type merge -p '{"metadata":{"finalizers":null}}'
echo "[remove-volume] removed $pv (generated Deployments: ${deploys:-none})"
