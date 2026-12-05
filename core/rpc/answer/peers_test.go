package answer

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"google.golang.org/grpc/connectivity"
)

func TestPeerCertificateProofRequiresEveryFreshCompletedAttempt(t *testing.T) {
	for _, row := range []struct {
		name                      string
		completed, nonCertificate uint64
		state                     connectivity.State
		generation                uint64
		want                      Kind
	}{
		{"fresh-cert", 4, 0, connectivity.TransientFailure, 1, Trust},
		{"cached-cert", 2, 0, connectivity.TransientFailure, 1, Connection},
		{"network-then-cert-in-same-call", 4, 3, connectivity.TransientFailure, 1, Connection},
		{"network-before-call-then-fresh-cert", 4, 1, connectivity.TransientFailure, 1, Trust},
		{"attempt-in-flight", 4, 0, connectivity.Connecting, 1, Connection},
		{"resolver-changed", 4, 0, connectivity.TransientFailure, 2, Connection},
	} {
		t.Run(row.name, func(t *testing.T) {
			pool := &peerPool{generation: row.generation, peers: map[string]*peerAttempt{"peer-a": {peer: "peer-a", attempt: 3, completed: row.completed, nonCertificate: row.nonCertificate, state: row.state, kind: Trust, cause: errors.New("certificate rejected"), singleAddress: true}}}
			got := pool.observe(2, 1)
			if got.kind != row.want {
				t.Fatalf("proof authorized wrong class: got=%v want=%v cause=%v", got.kind, row.want, got.cause)
			}
		})
	}
}

func TestPeerDiagnosticTruncationNeverAuthorizesTerminalClassification(t *testing.T) {
	pool := &peerPool{generation: 1, peers: map[string]*peerAttempt{}}
	for i := 0; i < maxPeerDiagnostics; i++ {
		name := fmt.Sprintf("a-%02d", i)
		pool.peers[name] = &peerAttempt{peer: name, attempt: 3, completed: 4, state: connectivity.TransientFailure, kind: Trust, cause: errors.New("certificate rejected"), singleAddress: true}
	}
	pool.peers["z-network"] = &peerAttempt{peer: "z-network", attempt: 3, completed: 4, nonCertificate: 4, state: connectivity.TransientFailure, kind: Connection, cause: errors.New("dial refused"), singleAddress: true}
	got := pool.observe(2, 1)
	if got.kind != Connection || !strings.Contains(got.cause.Error(), "1 more peer causes omitted") {
		t.Fatalf("diagnostic cap weakened proof: %v %v", got.kind, got.cause)
	}
}
