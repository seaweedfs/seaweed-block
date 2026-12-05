package answer_test

import (
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
)

// The same produced failures traverse every command-family wire contract.
// Exit compatibility is explicit here, independently of the registry builder.
func TestCommandFamilyTransportGrid(t *testing.T) {
	for _, row := range []struct {
		name    string
		produce func(*testing.T) error
	}{
		{"dial-refused", refusedDial},
		{"reset-after-write", resetConnection},
		{"dns", failedDNS},
		{"read-timeout", readTimeout},
	} {
		err := row.produce(t)
		kind, listed := answer.ErrorKind(err)
		if err == nil || !listed {
			t.Fatalf("%s did not produce a listed failure: %v", row.name, err)
		}
		for _, family := range []struct {
			contract         answer.Contract
			unsent, possible int
		}{
			{answer.Chunk, 75, 3}, {answer.Workspace, 3, 3},
			{answer.VolumeCreate, 75, 75}, {answer.VolumeResolve, 75, 75},
			{answer.Cluster, 75, 75}, {answer.Restore, 75, 3}, {answer.Failover, 3, 3},
			{answer.VolumeJob, 1, 1}, {answer.VolumeStop, 2, 2}, {answer.VolumePlacement, 1, 1}, {answer.Shell, 1, 1}, {answer.Ops, 1, 1},
		} {
			t.Run(string(family.contract)+"/"+row.name, func(t *testing.T) {
				for _, phase := range []answer.Phase{answer.Unsent, answer.PossiblyAdmitted} {
					got, check := answer.Lookup(phase, answer.ForContract(family.contract, kind))
					code, rule, exit := "remote_unavailable", answer.Resend, family.unsent
					if phase == answer.PossiblyAdmitted || family.contract == answer.Failover {
						code, rule, exit = "outcome_unknown", answer.Recover, family.possible
					}
					if check != nil || got.Code != code || !got.Retryable || got.Retry != rule || got.Exit != exit || got.Cure == "" {
						t.Fatalf("phase=%s policy=%+v check=%v", phase, got, check)
					}
				}
				if _, check := answer.Lookup(answer.Unsent, answer.ForContract(family.contract, answer.Kind{Name: "unlisted"})); check == nil {
					t.Fatal("an unlisted family row passed the table check")
				}
			})
		}
	}
}

func refusedDial(t *testing.T) error {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if conn != nil {
		conn.Close()
	}
	return err
}
