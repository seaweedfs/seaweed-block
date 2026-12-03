package csi

import (
	"context"
	"strings"
	"testing"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The delete of a volume whose holder still serves it (a pod uses it) is
// refused by blockmaster for its state. The CSI answer is a typed
// FailedPrecondition "delete pending" that names the holder state, not
// Internal; a transport failure stays Internal.
func TestControllerDeleteOfAServedVolumeAnswersDeletePending(t *testing.T) {
	refusal := "workspace delete: live authority requires clean revocation ACK: revoke the line with its sealed generation (sw-block ops workspace revoke --epoch E --sealed-gen G) and wait for the recorded ACK, then delete (holder: unknown)"
	client := &fakeLifecycleClient{deleteErr: status.Error(codes.FailedPrecondition, refusal)}
	s := NewControllerServerWithProvisioner(&stubLookup{}, NewControlLifecycleProvisioner(client))
	_, err := s.DeleteVolume(context.Background(), &csipb.DeleteVolumeRequest{VolumeId: "pvc-a"})
	st := status.Convert(err)
	if st.Code() != codes.FailedPrecondition {
		t.Fatalf("code=%v (%v), want FailedPrecondition: a served volume's delete is pending, not an internal fault", st.Code(), err)
	}
	for _, want := range []string{"delete pending: blockmaster keeps the volume", "has not released it", "the PV stays", "only as long as its generated pod", "holder: unknown"} {
		if !strings.Contains(st.Message(), want) {
			t.Fatalf("message %q lacks %q", st.Message(), want)
		}
	}
	if client.deleteReq.GetVolumeId() != "pvc-a" {
		t.Fatalf("delete sent %+v", client.deleteReq)
	}

	// Another state refusal shares the code: it keeps the neutral prefix and
	// its own reason, and claims nothing about a holder.
	client.deleteErr = status.Error(codes.FailedPrecondition, "lifecycle store is not configured")
	_, err = s.DeleteVolume(context.Background(), &csipb.DeleteVolumeRequest{VolumeId: "pvc-a"})
	if st := status.Convert(err); st.Code() != codes.FailedPrecondition || st.Message() != "delete pending: blockmaster keeps the volume: lifecycle store is not configured" {
		t.Fatalf("a non-holder state refusal: %v", err)
	}

	client.deleteErr = status.Error(codes.Unavailable, "connection refused")
	if _, err := s.DeleteVolume(context.Background(), &csipb.DeleteVolumeRequest{VolumeId: "pvc-a"}); status.Code(err) != codes.Internal {
		t.Fatalf("a transport failure: %v, want Internal (unchanged)", err)
	}
}
