package launcher

import (
	"context"
	"testing"

	"gopkg.in/yaml.v3"
)

const releaseNamespace = "sw-block-system"

func releaseConfig() K8sRenderConfig {
	return K8sRenderConfig{Namespace: releaseNamespace, MasterAddr: "m:9333", OwnerReferenceToPVC: true, MasterTLSSecretPrefix: "sw-block-node-tls"}
}

// A PVC in any application namespace gets its generated pod in the release
// namespace, next to the node TLS Secret it mounts: the Secret resolves, and
// no node key is needed in the application namespace.
func TestK8sRendererPlacesAPVCsPodInTheReleaseNamespace(t *testing.T) {
	for _, appNamespace := range []string{"default", "team-b"} {
		plan := sampleWorkloadPlan()
		plan.PVCNamespace = appNamespace
		manifests, err := RenderBlockVolumeDeployments(plan, releaseConfig())
		if err != nil {
			t.Fatal(err)
		}
		for i, m := range manifests {
			var d blockVolumeDeployment
			if err := yaml.Unmarshal(m.YAML, &d); err != nil {
				t.Fatal(err)
			}
			if d.Metadata.Namespace != releaseNamespace {
				t.Fatalf("PVC in %s: %s renders in namespace %q, want the release namespace %q, where its TLS Secret is", appNamespace, m.Name, d.Metadata.Namespace, releaseNamespace)
			}
			secret := ""
			for _, v := range d.Spec.Template.Spec.Volumes {
				if v.Secret != nil {
					secret = v.Secret.SecretName
				}
			}
			if want := "sw-block-node-tls-" + plan.Replicas[i].ServerID; secret != want {
				t.Fatalf("%s mounts Secret %q, want %q", m.Name, secret, want)
			}
			if got := d.Metadata.Annotations[AnnotationPVCNamespace]; got != appNamespace {
				t.Fatalf("%s names PVC namespace %q, want %q", m.Name, got, appNamespace)
			}
		}
	}
}

// With no ownerReference, the launcher's reconcile of the release namespace
// removes a deleted PVC's generated Deployments (its volume is no longer
// desired) and keeps those of a PVC that still exists.
func TestK8sReconcileRemovesADeletedPVCsDeployment(t *testing.T) {
	gone := sampleWorkloadPlan()
	gone.PVCNamespace = "team-b"
	kept := sampleWorkloadPlan()
	kept.VolumeID, kept.PVCName, kept.PVCUID = "pvc-b", "other-pvc", "uid-456"
	goneManifests, err := RenderBlockVolumeDeployments(gone, releaseConfig())
	if err != nil {
		t.Fatal(err)
	}
	keptManifests, err := RenderBlockVolumeDeployments(kept, releaseConfig())
	if err != nil {
		t.Fatal(err)
	}
	var existing []DeploymentIdentity
	for _, m := range append(append([]RenderedManifest{}, goneManifests...), keptManifests...) {
		id, err := DecodeRenderedDeploymentIdentity(m)
		if err != nil {
			t.Fatal(err)
		}
		existing = append(existing, id)
	}
	client := &recordingDeploymentClient{}
	// The PVC of `gone` was deleted: its volume is no longer in the plans.
	if _, err := ReconcileBlockVolumeDeployments(context.Background(), ReconcileDeploymentsInput{
		Namespace: releaseNamespace, Desired: keptManifests, Existing: existing, Client: client,
	}); err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{}
	for _, m := range goneManifests {
		want[releaseNamespace+"/"+m.Name] = true
	}
	if len(client.deleted) != len(want) {
		t.Fatalf("deleted %v, want exactly the deleted PVC's Deployments %v", client.deleted, want)
	}
	for _, d := range client.deleted {
		if !want[d] {
			t.Fatalf("deleted %s, which is not the deleted PVC's (deleted %v)", d, client.deleted)
		}
	}
}
