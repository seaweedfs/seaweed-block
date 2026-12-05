package master

import (
	"log"
	"os"
	"sync"

	"github.com/seaweedfs/seaweed-block/core/lifecycle"
)

func lifecycleFailStop(logger *log.Logger) lifecycle.PersistenceFailureHandler {
	var once sync.Once
	return func(failure *lifecycle.RecordPersistenceError) {
		once.Do(func() {
			logger.Printf("ERROR lifecycle persistence failure store=%q record=%q error=%q; exiting so the supervisor restarts from durable state", failure.Store, failure.Record, failure.Err)
			// A graceful close can wait on the writer that discovered the error.
			// The supervisor restarts; Open establishes the recovery barriers.
			os.Exit(1)
		})
	}
}
