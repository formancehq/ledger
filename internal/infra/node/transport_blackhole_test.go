package node

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	transportpkg "github.com/formancehq/ledger/v3/internal/infra/transport"
	"github.com/formancehq/ledger/v3/internal/proto/rafttransportpb"
)

type pingServer struct {
	rafttransportpb.UnimplementedRaftTransportServiceServer

	pings        chan struct{}
	raftMessages chan struct{}
	requests     chan *rafttransportpb.SendMessageRequest
}

func (s *pingServer) StreamMessages(stream grpc.BidiStreamingServer[rafttransportpb.SendMessageRequest, rafttransportpb.SendMessageResponse]) error {
	for {
		request, err := stream.Recv()
		if err != nil {
			return err
		}
		select {
		case s.requests <- request:
		default:
		}
		if ping := request.GetPing(); ping != nil {
			select {
			case s.pings <- struct{}{}:
			default:
			}
			if err := stream.Send(&rafttransportpb.SendMessageResponse{Message: &rafttransportpb.SendMessageResponse_Pong{Pong: &rafttransportpb.PongResponse{SeqId: ping.GetSeqId()}}}); err != nil {
				return err
			}
		} else if batch := request.GetRaft(); batch != nil {
			responses := make([]*rafttransportpb.RaftResponseMessage, 0, len(batch.GetMessages()))
			for _, message := range batch.GetMessages() {
				responses = append(responses, &rafttransportpb.RaftResponseMessage{RequestId: message.GetId(), Success: true})
				select {
				case s.raftMessages <- struct{}{}:
				default:
				}
			}
			if err := stream.Send(&rafttransportpb.SendMessageResponse{Message: &rafttransportpb.SendMessageResponse_Raft{Raft: &rafttransportpb.RaftResponseBatch{Messages: responses}}}); err != nil {
				return err
			}
		}
	}
}

// A TCP proxy that silently drops both directions after the first successful
// application ping reproduces an old-IP connection with no FIN or RST.
func TestPeerConnectionDetectsSilentTCPBlackhole(t *testing.T) {
	t.Parallel()

	backend, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	pinged := make(chan struct{}, 1)
	rafttransportpb.RegisterRaftTransportServiceServer(server, &pingServer{pings: pinged})
	go func() { _ = server.Serve(backend) }()
	t.Cleanup(server.Stop)
	replacement, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	replacementServer := grpc.NewServer()
	replacementPinged := make(chan struct{}, 1)
	replacementRaft := make(chan struct{}, 1)
	rafttransportpb.RegisterRaftTransportServiceServer(replacementServer, &pingServer{pings: replacementPinged, raftMessages: replacementRaft})
	go func() { _ = replacementServer.Serve(replacement) }()
	t.Cleanup(replacementServer.Stop)

	front, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var blackhole atomic.Bool
	var connectionsMu sync.Mutex
	var connections []net.Conn
	acceptDone := make(chan struct{})
	t.Cleanup(func() {
		_ = front.Close()
		<-acceptDone
		connectionsMu.Lock()
		defer connectionsMu.Unlock()
		for _, connection := range connections {
			_ = connection.Close()
		}
	})
	go func() {
		defer close(acceptDone)
		for {
			client, err := front.Accept()
			if err != nil {
				return
			}
			stale := !blackhole.Load()
			target := replacement.Addr().String()
			if stale {
				target = backend.Addr().String()
			}
			upstream, err := net.Dial("tcp", target)
			if err != nil {
				_ = client.Close()

				return
			}
			connectionsMu.Lock()
			connections = append(connections, client, upstream)
			connectionsMu.Unlock()
			forward := func(dst, src net.Conn) {
				buf := make([]byte, 32*1024)
				for {
					n, err := src.Read(buf)
					if err != nil {
						return
					}
					if !stale || !blackhole.Load() {
						if _, err := dst.Write(buf[:n]); err != nil {
							return
						}
					}
				}
			}
			go forward(upstream, client)
			go forward(client, upstream)
		}
	}()

	pool := transportpkg.NewConnectionPool(transportpkg.TLSPolicy{}, transportpkg.PoolConfig{})
	t.Cleanup(func() { require.NoError(t, pool.Close()) })
	require.NoError(t, pool.AddPeer(2, front.Addr().String()))
	tr := NewTransport(logging.Testing(), pool, noop.NewMeterProvider(), 1,
		TransportConfig{Reception: []int{4, 4, 4}, Send: []int{4, 4, 4}}, "test", 1, "", "")
	conn := newTestPeerConn(t, 2, func(uint64) bool { return true })
	conn.connectionPool = pool
	conn.stopCtx, conn.stopCancel = context.WithCancel(context.Background())
	conn.nodeID = 1
	conn.clusterID = "test"
	conn.bufferSize = 1024
	conn.loopDone = make(chan struct{})
	conn.logger = tr.logger
	conn.pingLatency, err = tr.meterProvider.Meter("test").Float64Histogram("ping")
	require.NoError(t, err)
	conn.pendingResponseCounter, err = tr.meterProvider.Meter("test").Int64UpDownCounter("pending")
	require.NoError(t, err)
	t.Cleanup(func() { conn.stopCancel(); <-conn.loopDone })
	go conn.loop()
	select {
	case <-pinged:
	case <-time.After(6 * time.Second):
		t.Fatal("initial ping not delivered")
	}
	blackhole.Store(true)
	select {
	case <-replacementPinged:
	case <-time.After(12 * time.Second):
		t.Fatal("silent blackhole prevented reconnecting to the replacement endpoint")
	}
	go func() { conn.highPriorityCh <- []*raftpb.Message{{Type: new(raftpb.MsgHeartbeat), To: new(uint64(2))}} }()
	select {
	case <-replacementRaft:
	case <-time.After(3 * time.Second):
		t.Fatal("new endpoint did not receive a Raft message")
	}
	conn.stopCancel()
	select {
	case <-conn.loopDone:
	case <-time.After(3 * time.Second):
		t.Fatal("peer loop did not stop")
	}
}

func TestConnectionLivenessRejectsStaleAndDuplicatePongs(t *testing.T) {
	t.Parallel()
	liveness := newConnectionLiveness()
	first, ok := liveness.beginProbe()
	require.True(t, ok)
	_, ok = liveness.beginProbe()
	require.False(t, ok, "only one probe may be outstanding")
	_, ok = liveness.acceptPong(first + 1)
	require.False(t, ok)
	require.True(t, liveness.expired(time.Now().Add(transportLivenessTimeout+time.Second)),
		"an unmatched pong cannot renew liveness")
	_, ok = liveness.acceptPong(first)
	require.True(t, ok)
	_, ok = liveness.acceptPong(first)
	require.False(t, ok, "a duplicate pong cannot renew liveness")
	second, ok := liveness.beginProbe()
	require.True(t, ok)
	require.Greater(t, second, first)
	_, ok = liveness.acceptPong(first)
	require.False(t, ok, "a delayed prior pong cannot satisfy the new probe")
	require.True(t, liveness.expired(time.Now().Add(transportLivenessTimeout+time.Second)))
}

func TestConnectionLivenessAllowsNextProbeAfterDelayedPong(t *testing.T) {
	t.Parallel()
	liveness := newConnectionLiveness()
	probeID, ok := liveness.beginProbe()
	require.True(t, ok)
	liveness.mu.Lock()
	liveness.probeAt = time.Now().Add(-transportLivenessTimeout + time.Second)
	liveness.lastProbe = liveness.probeAt
	liveness.mu.Unlock()
	_, ok = liveness.acceptPong(probeID)
	require.True(t, ok)
	require.False(t, liveness.expired(time.Now().Add(transportProbeInterval)),
		"a valid delayed pong must leave time to schedule the next probe")
}

func TestConnectionLivenessDetectsBlockedSendAndProbeStarvation(t *testing.T) {
	t.Parallel()
	liveness := newConnectionLiveness()
	liveness.beginSend()
	require.True(t, liveness.expired(time.Now().Add(transportLivenessTimeout+time.Second)))
	liveness.endSend()
	require.True(t, liveness.expired(time.Now().Add(transportLivenessTimeout+time.Second)),
		"continuous successful sends cannot suppress the probe deadline")
}

func TestConnectionLivenessAllowsInProgressFlushBeforeDueProbe(t *testing.T) {
	t.Parallel()
	liveness := newConnectionLiveness()
	liveness.mu.Lock()
	liveness.lastProbe = time.Now().Add(-transportLivenessTimeout - time.Second)
	liveness.mu.Unlock()
	liveness.beginSend()
	require.False(t, liveness.expired(time.Now()),
		"an active flush has its own deadline before the peer loop can send a due probe")
	liveness.endSend()
	require.True(t, liveness.expired(time.Now()),
		"the stale probe deadline applies again once the flush completes")
}

// A due probe must precede queued Raft traffic. Further probes must keep the
// same stream alive beyond the watchdog deadline while Raft messages flow.
func TestPeerConnectionProbesDuringSustainedTraffic(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		listener := bufconn.Listen(1 << 16)
		server := grpc.NewServer()
		requests := make(chan *rafttransportpb.SendMessageRequest, 1)
		pings := make(chan struct{}, 16)
		delivered := make(chan struct{}, 32)
		rafttransportpb.RegisterRaftTransportServiceServer(server, &pingServer{
			requests: requests, pings: pings, raftMessages: delivered,
		})
		go func() { _ = server.Serve(listener) }()
		t.Cleanup(server.Stop)

		client, err := grpc.NewClient("passthrough:///probe-test",
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
				return listener.DialContext(ctx)
			}),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, client.Close()) })

		conn := newTestPeerConn(t, 2, func(uint64) bool { return true })
		conn.stopCtx, conn.stopCancel = context.WithCancel(t.Context())
		conn.nodeID = 1
		conn.clusterID = "test"
		conn.bufferSize = 1024
		meter := noop.NewMeterProvider().Meter("test")
		conn.pingLatency, err = meter.Float64Histogram("ping")
		require.NoError(t, err)
		conn.pendingResponseCounter, err = meter.Int64UpDownCounter("pending")
		require.NoError(t, err)

		// Prime both inputs before the peer makes its first priority decision.
		// After that, use the normal probe interval and watchdog on fake time.
		probeTicks := make(chan time.Time, 1)
		probeTicks <- time.Now()
		conn.probeTicks = probeTicks
		message := []*raftpb.Message{{Type: new(raftpb.MsgHeartbeat), To: new(uint64(2))}}
		conn.highPriorityCh = make(chan []*raftpb.Message, 8)
		require.True(t, conn.pushMessages(0, message))

		finished := make(chan struct{})
		var sessionErr error
		go func() {
			defer close(finished)
			_, sessionErr = conn.handleConnection(client)
		}()
		t.Cleanup(func() {
			conn.stopCancel()
			<-finished
		})

		select {
		case first := <-requests:
			require.NotNil(t, first.GetPing(), "a due probe must precede queued Raft traffic on the wire")
		case <-finished:
			t.Fatalf("peer stream ended before its first request: %v", sessionErr)
		case <-time.After(transportLivenessTimeout):
			t.Fatal("peer received no request")
		}

		trafficDone := make(chan struct{})
		go func() {
			defer close(trafficDone)
			probes := time.NewTicker(transportProbeInterval)
			defer probes.Stop()
			traffic := time.NewTicker(transportProbeInterval / 2)
			defer traffic.Stop()
			for {
				select {
				case <-conn.stopCtx.Done():
					return
				case tick := <-probes.C:
					select {
					case probeTicks <- tick:
					default:
					}
				case <-traffic.C:
					conn.pushMessages(0, message)
				}
			}
		}()
		t.Cleanup(func() {
			conn.stopCancel()
			<-trafficDone
		})

		time.Sleep(transportLivenessTimeout + 2*transportProbeInterval)
		synctest.Wait()
		select {
		case <-finished:
			t.Fatalf("responsive peer stream ended during repeated probes and traffic: %v", sessionErr)
		default:
		}
		require.GreaterOrEqual(t, len(pings), 1+int(transportLivenessTimeout/transportProbeInterval),
			"peer must keep receiving probes across a full watchdog window")
		require.Greater(t, len(delivered), 1, "same stream must continue to carry Raft traffic")
	})
}
