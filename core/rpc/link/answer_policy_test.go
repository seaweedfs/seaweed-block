package link_test

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/auth/authtest"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

func TestLinkPreservesUnsentFailureEvidence(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	listener.Close()
	conn, err := link.Dial(addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = grpc_health_v1.NewHealthClient(conn).Check(ctx, &grpc_health_v1.HealthCheckRequest{})
	if err == nil {
		t.Fatal("closed listener answered")
	}
	got, check := answer.PolicyOf(err)
	if check != nil || got.Code != "remote_unavailable" || got.Exit != 75 || got.Retry != answer.Resend {
		t.Fatalf("policy=%+v check=%v error=%v", got, check, err)
	}
	stream, err := grpc_health_v1.NewHealthClient(conn).Watch(ctx, &grpc_health_v1.HealthCheckRequest{})
	if err == nil {
		_, err = stream.Recv()
	}
	if err == nil {
		t.Fatal("closed listener answered stream")
	}
	got, check = answer.PolicyOf(err)
	if check != nil || got.Code != "remote_unavailable" || got.Retry != answer.Resend {
		t.Fatalf("stream policy=%+v check=%v error=%v", got, check, err)
	}
}

type lostHealthAnswer struct {
	grpc_health_v1.UnimplementedHealthServer
	calls atomic.Int64
}

func (server *lostHealthAnswer) Check(context.Context, *grpc_health_v1.HealthCheckRequest) (*grpc_health_v1.HealthCheckResponse, error) {
	server.calls.Add(1)
	return nil, status.Error(codes.Unavailable, "answer unavailable after applying request")
}

func TestLinkNeverTurnsASentRequestIntoSafeResend(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	service := &lostHealthAnswer{}
	server := link.NewServer(link.ServerConfig{})
	grpc_health_v1.RegisterHealthServer(server, service)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	conn, err := link.Dial(listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = grpc_health_v1.NewHealthClient(conn).Check(ctx, &grpc_health_v1.HealthCheckRequest{})
	got, check := answer.PolicyOf(err)
	if service.calls.Load() != 1 || check != nil || got.Code != "outcome_unknown" || got.Retry != answer.Recover || got.Exit != 3 {
		t.Fatalf("calls=%d policy=%+v check=%v error=%v", service.calls.Load(), got, check, err)
	}
	if got := status.Convert(err).Message(); got != "answer unavailable after applying request" {
		t.Fatalf("transport annotation changed the server's status message: %q", got)
	}
}

func TestLinkKeepsCertificateFailureInsteadOfOpaqueUnavailable(t *testing.T) {
	ca := authtest.NewCA(t, "trusted")
	wrong := authtest.NewCA(t, "untrusted")
	dir := t.TempDir()
	serverCert, serverKey := ca.Issue(t, "blockmaster", time.Now().Add(time.Hour)).WriteFiles(t, dir, "server")
	clientCert, clientKey := ca.Issue(t, "operator", time.Now().Add(time.Hour)).WriteFiles(t, dir, "client")
	serverOption, err := link.ServerCredentials(link.TLSFiles{Cert: serverCert, Key: serverKey, CA: ca.WriteCA(t, dir)})
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := link.NewServer(link.ServerConfig{}, serverOption)
	grpc_health_v1.RegisterHealthServer(server, health.NewServer())
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	option, err := link.ClientCredentials(link.TLSFiles{Cert: clientCert, Key: clientKey, CA: wrong.WriteCA(t, t.TempDir())}, "localhost")
	if err != nil {
		t.Fatal(err)
	}
	conn, err := link.DialMaster(listener.Addr().String(), option)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = grpc_health_v1.NewHealthClient(conn).Check(ctx, &grpc_health_v1.HealthCheckRequest{})
	if err == nil {
		t.Fatal("untrusted server accepted")
	}
	got, check := answer.PolicyOf(err)
	if check != nil || got.Code != "not_authorized" || got.Retryable || got.Retry != answer.Never || got.Cure != "fix the trusted CA before retrying" {
		t.Fatalf("policy=%+v check=%v error=%v", got, check, err)
	}
	badCert, badKey := wrong.Issue(t, "untrusted-client", time.Now().Add(time.Hour)).WriteFiles(t, dir, "bad-client")
	option, err = link.ClientCredentials(link.TLSFiles{Cert: badCert, Key: badKey, CA: ca.WriteCA(t, t.TempDir())}, "localhost")
	if err != nil {
		t.Fatal(err)
	}
	badConn, err := link.DialMaster(listener.Addr().String(), option)
	if err != nil {
		t.Fatal(err)
	}
	defer badConn.Close()
	badCtx, badCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer badCancel()
	_, err = grpc_health_v1.NewHealthClient(badConn).Check(badCtx, &grpc_health_v1.HealthCheckRequest{})
	if err == nil {
		t.Fatal("server accepted untrusted client certificate")
	}
	got, check = answer.PolicyOf(err)
	if check != nil || got.Code != "not_authorized" || got.Retryable || got.Retry != answer.Never || got.Cure != "fix the client certificate, its key and the peer's certificate policy before retrying" {
		t.Fatalf("untrusted client policy=%+v check=%v error=%v", got, check, err)
	}
}
