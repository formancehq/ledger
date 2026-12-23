package grpc

import (
	"crypto/tls"
	"errors"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	internalauth "github.com/formancehq/ledger/v3/internal/adapter/auth"
)

// A peer that connects and never sends the HTTP/2 preface must not hold the
// stop: grpc.Server.Stop otherwise waits out the whole handshake timeout.
func TestStopEndsPendingHandshakes(t *testing.T) {
	t.Parallel()

	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
	newRaft := func(tlsCfg *tls.Config, plaintext bool) func(net.Listener) (grpcStopper, error) {
		return func(lis net.Listener) (grpcStopper, error) {
			return NewRaftServer(0, testLogger(), tlsCfg, plaintext, "", WithListener(lis))
		}
	}
	newService := func(tlsCfg *tls.Config, plaintext bool) func(net.Listener) (grpcStopper, error) {
		return func(lis net.Listener) (grpcStopper, error) {
			return NewServiceServer(ServiceAuthPolicyRestore, internalauth.AuthConfig{}, "", 0, testLogger(), false, time.Second, tlsCfg, plaintext, WithListener(lis))
		}
	}

	for _, tc := range []struct {
		name  string
		build func(net.Listener) (grpcStopper, error)
		// inGRPCHandshake: the connection reaches gRPC directly, whose
		// handshake writes its SETTINGS frame first. In dual mode cmux holds it.
		inGRPCHandshake bool
	}{
		{"raft plaintext", newRaft(nil, true), true},
		{"raft dual", newRaft(tlsCfg, true), false},
		{"service plaintext", newService(nil, true), true},
		{"service dual", newService(tlsCfg, true), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			lis, err := net.Listen("tcp4", "127.0.0.1:0")
			require.NoError(t, err)
			srv, err := tc.build(lis)
			require.NoError(t, err)
			require.NoError(t, srv.Listen())

			served := make(chan error, 1)
			go func() { served <- srv.Serve() }()

			peer, err := net.Dial("tcp4", lis.Addr().String())
			require.NoError(t, err)
			t.Cleanup(func() { _ = peer.Close() })

			handshakes := srv.base().handshakes
			require.Eventually(t, func() bool {
				handshakes.mu.Lock()
				defer handshakes.mu.Unlock()

				return len(handshakes.accepted) == 1
			}, 10*time.Second, 10*time.Millisecond)
			if tc.inGRPCHandshake {
				// gRPC skips the handshake of a connection it picks up after
				// Stop began; wait until this one is really in it.
				require.NoError(t, peer.SetReadDeadline(time.Now().Add(10*time.Second)))
				n, err := peer.Read(make([]byte, 1))
				require.NoError(t, err)
				require.Equal(t, 1, n)
			}

			stopped := make(chan error, 1)
			go func() { stopped <- srv.Stop() }()

			select {
			case err := <-stopped:
				require.NoError(t, err)
			case <-time.After(30 * time.Second):
				t.Fatal("Stop is still waiting for the pending handshake")
			}
			select {
			case err := <-served:
				require.NoError(t, err)
			case <-time.After(30 * time.Second):
				t.Fatal("Serve did not return after Stop")
			}

			// The silent peer's connection was closed, not left half-open.
			require.NoError(t, peer.SetReadDeadline(time.Now().Add(10*time.Second)))
			_, err = io.ReadAll(peer)
			var netErr net.Error
			require.False(t, errors.As(err, &netErr) && netErr.Timeout(), "peer connection still open: %v", err)
		})
	}
}

type grpcStopper interface {
	Listen() error
	Serve() error
	Stop() error
	base() *baseServer
}

func (s *baseServer) base() *baseServer { return s }

func TestHandshakeListenerReturnsTCPConn(t *testing.T) {
	t.Parallel()

	lis, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = lis.Close() })

	peer, err := net.Dial("tcp4", lis.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = peer.Close() })
	conn, err := newHandshakeListener(lis).Accept()
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	_, isTCP := conn.(*net.TCPConn)
	require.True(t, isTCP, "gRPC sets TCP_USER_TIMEOUT only on *net.TCPConn")
}

func TestHandshakeListenerForgetsExpiredConnections(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		handshakes := newHandshakeListener(fakeListener{})
		accept := func() *fakeConn {
			conn, err := handshakes.Accept()
			require.NoError(t, err)

			return conn.(*fakeConn)
		}

		old := accept()
		time.Sleep(handshakes.retention)
		recent := accept()

		require.Len(t, handshakes.accepted, 1)
		require.Same(t, recent, handshakes.accepted[0].conn)

		handshakes.closeAccepted()
		require.True(t, recent.closed)
		require.False(t, old.closed, "a connection past the retention window is left to gRPC")

		require.True(t, accept().closed, "a connection accepted while stopping is closed at once")
	})
}

// fakeListener hands out fakeConns; only Accept is called.
type fakeListener struct{ net.Listener }

func (fakeListener) Accept() (net.Conn, error) { return &fakeConn{}, nil }

type fakeConn struct {
	net.Conn

	closed bool
}

func (c *fakeConn) Close() error {
	c.closed = true

	return nil
}
