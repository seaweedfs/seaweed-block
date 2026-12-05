package link_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/auth/authtest"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
	"google.golang.org/grpc"
	_ "google.golang.org/grpc/balancer/roundrobin"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/resolver/manual"
	"google.golang.org/grpc/status"
)

type heldHealthAnswer struct {
	grpc_health_v1.UnimplementedHealthServer
	entered chan struct{}
	release chan struct{}
}

func (server *heldHealthAnswer) Check(ctx context.Context, _ *grpc_health_v1.HealthCheckRequest) (*grpc_health_v1.HealthCheckResponse, error) {
	close(server.entered)
	select {
	case <-server.release:
		return nil, status.Error(codes.Unavailable, "received request, lost answer")
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// The signal follows the observed credentials' return, so the failing
// peer's typed fact is installed before the held RPC is released.
type signaledHandshake struct {
	credentials.TransportCredentials
	failed chan struct{}
	once   *sync.Once
}

func (c *signaledHandshake) ClientHandshake(ctx context.Context, authority string, raw net.Conn) (net.Conn, credentials.AuthInfo, error) {
	conn, info, err := c.TransportCredentials.ClientHandshake(ctx, authority, raw)
	if err != nil {
		c.once.Do(func() { close(c.failed) })
	}
	return conn, info, err
}
func (c *signaledHandshake) Clone() credentials.TransportCredentials {
	return &signaledHandshake{c.TransportCredentials.Clone(), c.failed, c.once}
}

func TestSentRPCDoesNotBorrowAnotherPeersCertificateFailure(t *testing.T) {
	trusted := authtest.NewCA(t, "trusted-peer")
	untrusted := authtest.NewCA(t, "untrusted-peer")
	service := &heldHealthAnswer{entered: make(chan struct{}), release: make(chan struct{})}
	serve := func(ca *authtest.CA) string {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		cert := ca.Issue(t, "localhost", time.Now().Add(time.Hour))
		server := link.NewServer(link.ServerConfig{}, grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{cert.TLS}, MinVersion: tls.VersionTLS12})))
		grpc_health_v1.RegisterHealthServer(server, service)
		go func() { _ = server.Serve(listener) }()
		t.Cleanup(server.Stop)
		return listener.Addr().String()
	}
	good, bad := serve(trusted), serve(untrusted)
	pool := x509.NewCertPool()
	pool.AddCert(trusted.Cert)
	observed, evidence := answer.ObserveCredentials(credentials.NewTLS(&tls.Config{RootCAs: pool, ServerName: "localhost", MinVersion: tls.VersionTLS12}))
	failed := make(chan struct{})
	creds := &signaledHandshake{observed, failed, &sync.Once{}}
	addresses := manual.NewBuilderWithScheme("answer-peer")
	addresses.InitialState(resolver.State{Addresses: []resolver.Address{{Addr: good}}})
	conn, err := link.DialWith("answer-peer:///service", grpc.WithResolvers(addresses), grpc.WithTransportCredentials(creds), grpc.WithChainUnaryInterceptor(evidence.UnaryInterceptor), grpc.WithDefaultServiceConfig(`{"loadBalancingConfig":[{"round_robin":{}}]}`))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := grpc_health_v1.NewHealthClient(conn).Check(ctx, &grpc_health_v1.HealthCheckRequest{})
		done <- err
	}()
	select {
	case <-service.entered:
	case <-ctx.Done():
		t.Fatal("RPC never reached the trusted peer", ctx.Err())
	}
	addresses.UpdateState(resolver.State{Addresses: []resolver.Address{{Addr: good}, {Addr: bad}}})
	select {
	case <-failed:
	case <-ctx.Done():
		t.Fatal("untrusted peer did not fail its handshake", ctx.Err())
	}
	close(service.release)
	err = <-done
	got, check := answer.PolicyOf(err, answer.Chunk)
	if check != nil || got.Code != "outcome_unknown" || got.Retry != answer.Recover || got.Exit != 3 {
		t.Fatalf("sent RPC borrowed another peer's TLS failure: policy=%+v check=%v error=%v", got, check, err)
	}
}
