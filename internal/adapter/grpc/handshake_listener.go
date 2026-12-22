package grpc

import (
	"net"
	"sync"
	"time"
)

// handshakeTimeout bounds the HTTP/2 (and TLS) server handshake of an accepted
// connection. It is gRPC's default, set explicitly so handshakeListener can
// size its retention window from it.
const handshakeTimeout = 120 * time.Second

// handshakeListener remembers recently accepted connections so a stop can
// close them. grpc.Server.Stop and GracefulStop wait for every accepted
// connection to finish its handshake, and a peer that connected and then went
// silent (partitioned or killed) holds that wait for up to handshakeTimeout.
//
// Connections are returned unwrapped: gRPC sets TCP_USER_TIMEOUT only on a
// *net.TCPConn. A connection older than the retention window has either
// finished its handshake, and is then closed by grpc.Server.Stop itself, or
// been dropped by the handshake deadline, so it is forgotten.
type handshakeListener struct {
	net.Listener

	retention time.Duration
	now       func() time.Time

	mu       sync.Mutex
	accepted []acceptedConn
	closing  bool
}

type acceptedConn struct {
	conn net.Conn
	at   time.Time
}

func newHandshakeListener(lis net.Listener) *handshakeListener {
	// Twice the timeout: gRPC arms its deadline after Accept returns.
	return &handshakeListener{Listener: lis, retention: 2 * handshakeTimeout, now: time.Now}
}

func (l *handshakeListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closing {
		// The server is stopping: hand gRPC a closed connection, whose
		// handshake fails at once instead of joining the wait.
		_ = conn.Close() // Refused either way; a close error leaves nothing to clean up.

		return conn, nil
	}

	now := l.now()
	expired := 0
	for expired < len(l.accepted) && now.Sub(l.accepted[expired].at) >= l.retention {
		expired++
	}
	l.accepted = append(l.accepted[expired:], acceptedConn{conn: conn, at: now})

	return conn, nil
}

// closeAccepted closes every retained connection, and every connection
// accepted from now on, established ones included.
func (l *handshakeListener) closeAccepted() {
	l.mu.Lock()
	l.closing = true
	accepted := l.accepted
	l.accepted = nil
	l.mu.Unlock()

	for _, a := range accepted {
		_ = a.conn.Close() // gRPC may already have closed an established connection.
	}
}
