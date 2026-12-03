package main

import (
	"time"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// replicaStoreQueryTimeout bounds the holder's GetReplicaStore read before
// its durable open.
const replicaStoreQueryTimeout = 10 * time.Second

// decideStoreAdmission decides how a plain walstore holder may open its local
// store from the master's record (GetReplicaStore) and whether a local store
// exists. Only an explicit listed-and-creating answer may create; an error or
// timeout is never read as "creating". It returns the store the open must
// find (zero: any or a new one), or the exit that refuses before anything is
// written.
func decideStoreAdmission(rec *control.GetReplicaStoreResponse, err error, localExists bool) (storage.StoreID, *workspaceExit) {
	if err != nil {
		if status.Code(err) == codes.Unimplemented {
			if localExists {
				return storage.StoreID{}, nil // an older master: the present store opens as before
			}
			return storage.StoreID{}, &workspaceExit{code: exitWorkspaceRetry, reason: "master_too_old",
				detail: "blockmaster does not answer this replica's store record (an older version) and the state directory has no store: upgrade blockmaster first; an empty state directory is never assumed new"}
		}
		return storage.StoreID{}, &workspaceExit{code: exitWorkspaceRetry, reason: "store_record_unreadable",
			detail: "the master's record of this replica's store could not be read (" + err.Error() + "); nothing was written, and the start is retried"}
	}
	switch {
	case rec.GetListed() && rec.GetReplicated():
		// A replicated volume's replica is rebuilt from its peers (the
		// existing path): its local store is not the only copy.
		return storage.StoreID{}, nil
	case rec.GetListed() && rec.GetCreationEnded():
		// Creation ended: the local store is this replica's data, recorded id
		// or not. Without it the data is not here.
		id := storage.StoreIDFromBytes(rec.GetStoreId())
		if !localExists {
			return id, &workspaceExit{code: exitWorkspaceSuperseded, reason: "store_lost", detail: lostStoreDetail}
		}
		return id, nil // a zero id (none recorded) opens the present store as is
	case rec.GetListed():
		return storage.StoreID{}, nil // creating: the store may be created
	case localExists:
		return storage.StoreID{}, nil // not listed: the present store opens; the master refuses the volume elsewhere
	}
	return storage.StoreID{}, &workspaceExit{code: exitWorkspaceRetry, reason: "volume_not_listed",
		detail: "the master does not list this volume and the state directory has no store: nothing is created"}
}
