package grpc

import (
	"crypto/tls"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	internalauth "github.com/formancehq/ledger/v3/internal/adapter/auth"
)

// A peer that connects and never sends the HTTP/2 preface holds Stop only
// until handshakeTimeout drops its connection.
func TestStopBoundsPendingHandshakes(t *testing.T) {
	t.Parallel()

	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
	newRaft := func(tlsCfg *tls.Config, plaintext bool) func(net.Listener) (grpcServer, error) {
		return func(lis net.Listener) (grpcServer, error) {
			return NewRaftServer(0, testLogger(), tlsCfg, plaintext, "", WithListener(lis))
		}
	}
	newService := func(tlsCfg *tls.Config, plaintext bool) func(net.Listener) (grpcServer, error) {
		return func(lis net.Listener) (grpcServer, error) {
			return NewServiceServer(ServiceAuthPolicyRestore, internalauth.AuthConfig{}, "", 0, testLogger(), false, time.Second, tlsCfg, plaintext, WithListener(lis))
		}
	}

	for _, tc := range []struct {
		name  string
		build func(net.Listener) (grpcServer, error)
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

			tcp, err := net.Listen("tcp4", "127.0.0.1:0")
			require.NoError(t, err)
			lis := &signalingListener{Listener: tcp, accepted: make(chan struct{}, 1)}
			srv, err := tc.build(lis)
			require.NoError(t, err)
			require.NoError(t, srv.Listen())

			served := make(chan error, 1)
			go func() { served <- srv.Serve() }()

			peer, err := net.Dial("tcp4", tcp.Addr().String())
			require.NoError(t, err)
			t.Cleanup(func() { _ = peer.Close() })

			select {
			case <-lis.accepted:
			case <-time.After(10 * time.Second):
				t.Fatal("the server never accepted the peer")
			}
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

			limit := time.After(handshakeTimeout + 5*time.Second)
			select {
			case err := <-stopped:
				require.NoError(t, err)
			case <-limit:
				t.Fatal("Stop outlasted the handshake timeout")
			}
			select {
			case err := <-served:
				require.NoError(t, err)
			case <-limit:
				t.Fatal("Serve outlasted the handshake timeout")
			}

			// The silent peer's connection was closed, not left half-open.
			require.NoError(t, peer.SetReadDeadline(time.Now().Add(10*time.Second)))
			_, err = io.ReadAll(peer)
			var netErr net.Error
			require.False(t, errors.As(err, &netErr) && netErr.Timeout(), "peer connection still open: %v", err)
		})
	}
}

type grpcServer interface {
	Listen() error
	Serve() error
	Stop() error
}

type signalingListener struct {
	net.Listener

	accepted chan struct{}
}

func (l *signalingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err == nil {
		select {
		case l.accepted <- struct{}{}:
		default:
		}
	}

	return conn, err
}
