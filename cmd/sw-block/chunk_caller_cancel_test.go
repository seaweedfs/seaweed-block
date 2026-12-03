package main

import (
	"bytes"
	"context"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
)

// A real gRPC call canceled by its caller keeps a cancellation answer.
func TestChunkCallerCancelIsNotTransport(t *testing.T) {
	conn, err := grpc.NewClient("127.0.0.1:1", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = grpc_health_v1.NewHealthClient(conn).Check(ctx, &grpc_health_v1.HealthCheckRequest{}, grpc.WaitForReady(true))
	t.Logf("canceled call: %v; transport=%t", err, chunkTransportFailure(err))
	if chunkTransportFailure(err) {
		t.Errorf("caller cancellation classified as a remote transport failure")
	}
	var out, diag bytes.Buffer
	if exit := chunkResult("snapshots", nil, err, &out, &diag); exit != chunkExitFailed {
		t.Fatalf("exit=%d", exit)
	}
	answer := chunkErrorOut(t, out.String())
	if answer.Code != "canceled" || answer.Retryable {
		t.Fatalf("canceled call: %+v", answer)
	}
}
