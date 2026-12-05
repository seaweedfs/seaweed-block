package answer

import (
	"context"
	"net"
	"sync/atomic"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

type observedTLSFailure struct{ kind Kind }

// HandshakeEvidence belongs to one credentials option, not a global cache.
// Only a fresh attempt during an unsent call may supply certificate evidence;
// a channel's cached diagnostic is not a new peer rejection. Each established
// connection owns its own late-alert fact.
type HandshakeEvidence struct {
	latest atomic.Pointer[observedTLSFailure]
}

// ObserveCredentials preserves typed TLS failures before gRPC converts a
// handshake/preface error into an opaque Unavailable status message.
func ObserveCredentials(inner credentials.TransportCredentials) (credentials.TransportCredentials, *HandshakeEvidence) {
	evidence := &HandshakeEvidence{}
	return &observedCredentials{TransportCredentials: inner, evidence: evidence}, evidence
}

type observedCredentials struct {
	credentials.TransportCredentials
	evidence *HandshakeEvidence
}

func (c *observedCredentials) Clone() credentials.TransportCredentials {
	return &observedCredentials{TransportCredentials: c.TransportCredentials.Clone(), evidence: c.evidence}
}
func (c *observedCredentials) ClientHandshake(ctx context.Context, authority string, raw net.Conn) (net.Conn, credentials.AuthInfo, error) {
	conn, info, err := c.TransportCredentials.ClientHandshake(ctx, authority, raw)
	if err != nil {
		kind, _ := ErrorKind(err)
		c.evidence.latest.Store(&observedTLSFailure{kind: kind})
		return conn, info, err
	}
	c.evidence.latest.Store(nil)
	local := &connectionTLSInfo{AuthInfo: info}
	return &observedTLSConn{Conn: conn, info: local, handshake: c.evidence}, local, nil
}

type connectionTLSInfo struct {
	credentials.AuthInfo
	late atomic.Pointer[observedTLSFailure]
}

func (info *connectionTLSInfo) GetCommonAuthInfo() credentials.CommonAuthInfo {
	if inner, ok := info.AuthInfo.(interface {
		GetCommonAuthInfo() credentials.CommonAuthInfo
	}); ok {
		return inner.GetCommonAuthInfo()
	}
	return credentials.CommonAuthInfo{}
}

type observedTLSConn struct {
	net.Conn
	info      *connectionTLSInfo
	handshake *HandshakeEvidence
}

func (conn *observedTLSConn) Read(p []byte) (int, error) {
	n, err := conn.Conn.Read(p)
	if err != nil {
		kind, _ := ErrorKind(err)
		fact := &observedTLSFailure{kind: kind}
		conn.info.late.Store(fact)
		conn.handshake.latest.Store(fact)
	}
	return n, err
}

// UnaryInterceptor only attaches a typed TLS fact. Classification still
// happens solely in Lookup; established calls use their own connection.
func (e *HandshakeEvidence) UnaryInterceptor(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	before := e.latest.Load()
	err := invoke(ctx, method, req, reply, conn, opts...)
	return e.record(ctx, err, before)
}

func (e *HandshakeEvidence) StreamInterceptor(ctx context.Context, desc *grpc.StreamDesc, conn *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	before := e.latest.Load()
	stream, err := streamer(ctx, desc, conn, method, opts...)
	if err != nil {
		return nil, e.record(ctx, err, before)
	}
	return &observedStream{ClientStream: stream, record: func(err error) error { return e.record(ctx, err, before) }}, nil
}

func (e *HandshakeEvidence) record(ctx context.Context, err error, before *observedTLSFailure) error {
	if err == nil {
		return nil
	}
	rpc, ok := ctx.Value(rpcEvidenceKey{}).(*rpcEvidence)
	if !ok {
		return err
	}
	phase := Unsent
	fact := e.latest.Load()
	if fact == before {
		fact = nil
	}
	if rpc.writeStarted.Load() {
		phase = PossiblyAdmitted
		fact = nil
		if info := rpc.tls.Load(); info != nil {
			fact = info.late.Load()
		}
	}
	if fact != nil && (fact.kind == Certificate || fact.kind == Trust || fact.kind == Name || fact.kind == Credential) {
		return &failure{phase: phase, kind: fact.kind, cause: err}
	}
	return err
}
