package answer

import (
	"context"
	"crypto/x509"
	"errors"
	"io"
	"net"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ErrorKind translates a concrete transport error to a registry key. It
// deliberately has no output code, retry flag, cure or exit decision.
func ErrorKind(err error) (Kind, bool) {
	var recorded *failure
	if errors.As(err, &recorded) {
		return recorded.kind, recorded.kind != ""
	}
	var authority x509.UnknownAuthorityError
	if errors.As(err, &authority) {
		return Trust, true
	}
	var hostname x509.HostnameError
	if errors.As(err, &hostname) {
		return Name, true
	}
	var invalid x509.CertificateInvalidError
	if errors.As(err, &invalid) {
		return Certificate, true
	}
	if errors.Is(err, context.Canceled) {
		return Canceled, true
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return Timeout, true
	}
	var dns *net.DNSError
	if errors.As(err, &dns) {
		return DNS, true
	}
	var timed net.Error
	if errors.As(err, &timed) && timed.Timeout() {
		return Timeout, true
	}
	var network *net.OpError
	if errors.As(err, &network) {
		// crypto/tls reports TCP alerts as net.OpError with an unexported
		// tls.alert (tls.AlertError is exported for QUIC). Translate only
		// this structured remote-alert boundary and its exact finite names,
		// never arbitrary gRPC/HTTP diagnostic text. In TLS 1.3 this alert
		// may arrive on the first read after the client wrote its request.
		if network.Op == "remote error" && network.Err != nil {
			switch network.Err.Error() {
			case "tls: bad certificate", "tls: unsupported certificate", "tls: revoked certificate",
				"tls: expired certificate", "tls: unknown certificate", "tls: unknown certificate authority",
				"tls: certificate unobtainable", "tls: bad certificate status response",
				"tls: bad certificate hash value", "tls: certificate required":
				return Certificate, true
			}
		}
		return Connection, true
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return Connection, true
	}
	switch status.Code(err) {
	case codes.Unavailable:
		return Connection, true
	case codes.DeadlineExceeded:
		return Timeout, true
	case codes.Canceled:
		return Canceled, true
	}
	return "", false
}
