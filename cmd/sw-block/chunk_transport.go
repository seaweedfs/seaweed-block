package main

import (
	"context"
	"errors"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"net"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// chunkTransportFailure classifies transport provenance, never diagnostic text.
// A caller's own cancellation/deadline is not evidence of a remote failure.
// Known catalog/kernel outcomes keep priority in chunkResult.
func chunkTransportFailure(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var catalog *chunkstore.CatalogError
	if errors.As(err, &catalog) {
		return catalog.Code == chunkstore.CodeRemoteUnavailable
	}
	// ErrHolderActive also wraps an unanswered NoLiveLease check. That
	// wrapper is a refusal to proceed, not proof that a live holder exists.
	if layoutCode(err) != "" && !errors.Is(err, layout.ErrHolderActive) {
		return false
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled:
		return true
	}
	var address *net.AddrError
	var syntax *net.ParseError
	if errors.As(err, &address) || errors.As(err, &syntax) {
		return false
	}
	var network net.Error
	return errors.As(err, &network)
}
