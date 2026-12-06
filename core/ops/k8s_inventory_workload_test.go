package ops

import (
	"context"
	"strings"
	"testing"
)

// releaseNamespaceDeploymentsJSON: two holders generated in the release
// namespace for the default namespace's PVCs (named by annotations, as the
// launcher writes them), and one for another namespace's PVC.
const releaseNamespaceDeploymentsJSON = `{
  "items": [
    {
      "metadata":{
        "name":"sw-blockvolume-pvc-a-r1","namespace":"kube-system",
        "labels":{"app":"sw-blockvolume","sw-block.seaweedfs.com/volume":"pvc-a","sw-block.seaweedfs.com/replica":"r1"},
        "annotations":{"sw-block.seaweedfs.com/pvc-namespace":"default","sw-block.seaweedfs.com/pvc-name":"app-a","sw-block.seaweedfs.com/pvc-uid":"uid-a"}
      },
      "spec":{"template":{"spec":{"nodeSelector":{"kubernetes.io/hostname":"m02"},"containers":[{"name":"blockvolume","args":["--server-id=m02","--volume-id=pvc-a","--replica-id=r1","--status-addr=127.0.0.1:23260","--iscsi-listen=10.0.0.2:3260"]}]}}},
      "status":{"replicas":1,"readyReplicas":1}
    },
    {
      "metadata":{
        "name":"sw-blockvolume-pvc-b-r1","namespace":"kube-system",
        "labels":{"app":"sw-blockvolume","sw-block.seaweedfs.com/volume":"pvc-b","sw-block.seaweedfs.com/replica":"r1"},
        "annotations":{"sw-block.seaweedfs.com/pvc-namespace":"default","sw-block.seaweedfs.com/pvc-name":"app-b","sw-block.seaweedfs.com/pvc-uid":"uid-b"}
      },
      "spec":{"template":{"spec":{"nodeSelector":{"kubernetes.io/hostname":"m02"},"containers":[{"name":"blockvolume","args":["--server-id=m02","--volume-id=pvc-b","--replica-id=r1","--status-addr=127.0.0.1:23261","--iscsi-listen=10.0.0.2:3261"]}]}}},
      "status":{"replicas":1,"readyReplicas":1}
    },
    {
      "metadata":{
        "name":"sw-blockvolume-pvc-z-r1","namespace":"kube-system",
        "labels":{"app":"sw-blockvolume","sw-block.seaweedfs.com/volume":"pvc-z","sw-block.seaweedfs.com/replica":"r1"},
        "annotations":{"sw-block.seaweedfs.com/pvc-namespace":"team-b","sw-block.seaweedfs.com/pvc-name":"other","sw-block.seaweedfs.com/pvc-uid":"uid-z"}
      },
      "spec":{"template":{"spec":{"nodeSelector":{"kubernetes.io/hostname":"m02"},"containers":[{"name":"blockvolume","args":["--server-id=m02","--volume-id=pvc-z","--replica-id=r1","--status-addr=127.0.0.1:23262","--iscsi-listen=10.0.0.2:3262"]}]}}},
      "status":{"replicas":1,"readyReplicas":1}
    }
  ]
}`

// A Helm install runs the generated blockvolume Deployments in the release
// namespace, not in the PVCs' namespace. With the workload namespace the
// inventory finds each PVC's holder there (named by its PVC annotations) and
// ignores a holder generated for another namespace's PVC instead of calling it
// an orphan.
func TestKubernetesInventoryReadsHoldersFromTheReleaseNamespace(t *testing.T) {
	collector := NewKubernetesVolumeInventoryCollector(KubernetesInventoryConfig{
		Namespace:         "default",
		WorkloadNamespace: "kube-system",
		ProductRevision:   "product-rev",
		RunnerRevision:    "runner-rev",
		RunCommand: fixtureKubectl(map[string]string{
			"kubectl -n default get pvc -o json":                              pvcListJSON,
			"kubectl get pv -o json":                                          pvListJSON,
			"kubectl -n kube-system get deploy -l app=sw-blockvolume -o json": releaseNamespaceDeploymentsJSON,
		}),
	})
	inventory, err := collector.Collect(context.Background())
	if err != nil {
		t.Fatalf("collect: %v", err)
	}
	if inventory.Status != "ok" {
		t.Fatalf("status=%s issues=%v; want ok with the holders in the release namespace", inventory.Status, VolumeInventoryIssues(inventory))
	}
	if len(inventory.Volumes) != 2 {
		t.Fatalf("volumes=%d (%+v); want the two default PVCs and no orphan for another namespace's holder", len(inventory.Volumes), inventory.Volumes)
	}
	for _, v := range inventory.Volumes {
		if v.ObservedReplicas != 1 || len(v.Replicas) != 1 {
			t.Fatalf("%s observed %d replicas; want its holder", v.VolumeID, v.ObservedReplicas)
		}
		r := v.Replicas[0]
		if r.LifecycleOwner != "pvc-annotation" || !strings.HasPrefix(r.OwnerReference, "PersistentVolumeClaim/default/app-") {
			t.Fatalf("%s ownership %q %q; want the PVC named by its annotations", v.VolumeID, r.LifecycleOwner, r.OwnerReference)
		}
	}
}
