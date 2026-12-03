package main

import (
	"errors"
	"testing"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Only an explicit listed-and-creating answer lets a plain walstore holder
// create its store; an ended volume needs its recorded store; an error or a
// timeout is never "creating"; an older master (Unimplemented) keeps a
// present store as before and refuses an empty state directory.
func TestStoreAdmissionCreatesOnlyOnAnExplicitCreatingAnswer(t *testing.T) {
	id := storage.StoreID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	ended := &control.GetReplicaStoreResponse{Listed: true, CreationEnded: true, StoreId: id[:]}
	creating := &control.GetReplicaStoreResponse{Listed: true}
	unlisted := &control.GetReplicaStoreResponse{}
	for _, tc := range []struct {
		name       string
		rec        *control.GetReplicaStoreResponse
		err        error
		exists     bool
		wantExpect storage.StoreID
		wantReason string // "" = admitted
		wantCode   int
	}{
		{"creating, empty", creating, nil, false, storage.StoreID{}, "", 0},
		{"replicated, empty", &control.GetReplicaStoreResponse{Listed: true, CreationEnded: true, Replicated: true}, nil, false, storage.StoreID{}, "", 0},
		{"creating, present", creating, nil, true, storage.StoreID{}, "", 0},
		{"ended, present", ended, nil, true, id, "", 0},
		{"ended, empty", ended, nil, false, id, "store_lost", exitWorkspaceSuperseded},
		{"ended, no recorded id, present", &control.GetReplicaStoreResponse{Listed: true, CreationEnded: true}, nil, true, storage.StoreID{}, "", 0},
		{"ended, no recorded id, empty", &control.GetReplicaStoreResponse{Listed: true, CreationEnded: true}, nil, false, storage.StoreID{}, "store_lost", exitWorkspaceSuperseded},
		{"unlisted, present", unlisted, nil, true, storage.StoreID{}, "", 0},
		{"unlisted, empty", unlisted, nil, false, storage.StoreID{}, "volume_not_listed", exitWorkspaceRetry},
		{"older master, present", nil, status.Error(codes.Unimplemented, "unknown method"), true, storage.StoreID{}, "", 0},
		{"older master, empty", nil, status.Error(codes.Unimplemented, "unknown method"), false, storage.StoreID{}, "master_too_old", exitWorkspaceRetry},
		{"unreachable, empty", nil, status.Error(codes.Unavailable, "connection refused"), false, storage.StoreID{}, "store_record_unreadable", exitWorkspaceRetry},
		{"timeout, present", nil, status.Error(codes.DeadlineExceeded, "deadline"), true, storage.StoreID{}, "store_record_unreadable", exitWorkspaceRetry},
		{"plain error, empty", nil, errors.New("boom"), false, storage.StoreID{}, "store_record_unreadable", exitWorkspaceRetry},
	} {
		expect, refuse := decideStoreAdmission(tc.rec, tc.err, tc.exists)
		if tc.wantReason == "" {
			if refuse != nil || expect != tc.wantExpect {
				t.Fatalf("%s: expect %x refuse %+v, want admitted with %x", tc.name, expect, refuse, tc.wantExpect)
			}
			continue
		}
		if refuse == nil || refuse.reason != tc.wantReason || refuse.code != tc.wantCode {
			t.Fatalf("%s: refuse %+v, want %s (exit %d)", tc.name, refuse, tc.wantReason, tc.wantCode)
		}
	}
}
