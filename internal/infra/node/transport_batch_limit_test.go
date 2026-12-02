package node

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	transportpkg "github.com/formancehq/ledger/v3/internal/infra/transport"
	"github.com/formancehq/ledger/v3/internal/proto/rafttransportpb"
)

type raftBatchObservation struct {
	size    int
	indices []uint64
}

func TestRaftRequestWireSizeMatchesProtobuf(t *testing.T) {
	for _, payloadSize := range []int{0, 127, 128, 16383, 16384, 300 << 10} {
		messages := []*rafttransportpb.RaftRequestMessage{
			{Id: 1, Message: make([]byte, payloadSize)},
			{Id: 2, Message: make([]byte, payloadSize)},
		}
		request := &rafttransportpb.SendMessageRequest{Message: &rafttransportpb.SendMessageRequest_Raft{
			Raft: &rafttransportpb.RaftRequestBatch{Messages: messages},
		}}
		size := raftRequestMessageWireSize(messages[0]) + raftRequestMessageWireSize(messages[1])
		require.Equal(t, proto.Size(request), raftRequestWireSize(size))
	}
}

type raftBatchCaptureServer struct {
	rafttransportpb.UnimplementedRaftTransportServiceServer

	batches chan raftBatchObservation
	pings   chan struct{}
	streams atomic.Int32
}

func (s *raftBatchCaptureServer) StreamMessages(stream grpc.BidiStreamingServer[rafttransportpb.SendMessageRequest, rafttransportpb.SendMessageResponse]) error {
	s.streams.Add(1)
	for {
		request, err := stream.Recv()
		if err != nil {
			return err
		}
		if ping := request.GetPing(); ping != nil {
			if s.pings != nil {
				select {
				case s.pings <- struct{}{}:
				default:
				}
			}
			if err := stream.Send(&rafttransportpb.SendMessageResponse{Message: &rafttransportpb.SendMessageResponse_Pong{Pong: &rafttransportpb.PongResponse{SeqId: ping.GetSeqId()}}}); err != nil {
				return err
			}

			continue
		}
		batch := request.GetRaft()
		observation := raftBatchObservation{size: proto.Size(request)}
		responses := make([]*rafttransportpb.RaftResponseMessage, 0, len(batch.GetMessages()))
		for _, message := range batch.GetMessages() {
			var raftMessage raftpb.Message
			if err := proto.Unmarshal(message.GetMessage(), &raftMessage); err != nil {
				return err
			}
			observation.indices = append(observation.indices, raftMessage.GetIndex())
			responses = append(responses, &rafttransportpb.RaftResponseMessage{RequestId: message.GetId(), Success: true})
		}
		s.batches <- observation
		if err := stream.Send(&rafttransportpb.SendMessageResponse{Message: &rafttransportpb.SendMessageResponse_Raft{Raft: &rafttransportpb.RaftResponseBatch{Messages: responses}}}); err != nil {
			return err
		}
	}
}

func TestTransportProbesDuringOneMultiFlushReady(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	probeTicks := make(chan time.Time, 1)
	capture := &raftBatchCaptureServer{
		batches: make(chan raftBatchObservation),
		pings:   make(chan struct{}, 16),
	}
	rafttransportpb.RegisterRaftTransportServiceServer(server, capture)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	pool := transportpkg.NewConnectionPool(transportpkg.TLSPolicy{}, transportpkg.PoolConfig{})
	require.NoError(t, pool.AddPeer(2, listener.Addr().String()))
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })
	tr := NewTransport(logging.Testing(), pool, provider, 1,
		TransportConfig{Reception: []int{8, 8, 8}, Send: []int{8, 8, 8}}, "test", 1024, "", "")
	conn := newTestPeerConn(t, 2, func(uint64) bool { return true })
	conn.connectionPool = pool
	conn.stopCtx, conn.stopCancel = context.WithCancel(context.Background())
	conn.loopDone = make(chan struct{})
	conn.nodeID = 1
	conn.clusterID = "test"
	conn.bufferSize = 1024
	conn.requestMaxBytes = 64 << 10
	conn.probeTicks = probeTicks
	conn.logger = tr.logger
	conn.pingLatency, err = tr.meterProvider.Meter("test").Float64Histogram("ping")
	require.NoError(t, err)
	conn.pendingResponseCounter, err = tr.meterProvider.Meter("test").Int64UpDownCounter("pending")
	require.NoError(t, err)
	t.Cleanup(func() {
		conn.stopCancel()
		<-conn.loopDone
		require.NoError(t, pool.Close())
	})
	go conn.loop()

	const count = 500
	messages := make([]*raftpb.Message, count)
	for i := range messages {
		messages[i] = &raftpb.Message{
			From: proto.Uint64(1), To: proto.Uint64(2), Type: raftpb.MsgApp.Enum(), Index: new(uint64(i + 1)),
			Entries: []*raftpb.Entry{{Data: make([]byte, 48<<10)}},
		}
	}
	conn.lowPriorityCh <- messages // one Ready; the loop cannot return between flushes
	deadline := time.NewTimer(20 * time.Second)
	defer deadline.Stop()
	var observed []uint64
	for len(observed) < count {
		select {
		case batch := <-capture.batches:
			require.LessOrEqual(t, batch.size, conn.requestMaxBytes)
			observed = append(observed, batch.indices...)
			if len(observed) == 1 {
				// The peer has received a flush from this Ready; let the
				// sender handle a due probe while more flushes remain.
				probeTicks <- time.Time{}
			}
		case <-deadline.C:
			t.Fatalf("received %d of %d Raft messages", len(observed), count)
		}
	}
	select {
	case <-capture.pings:
	case <-deadline.C:
		t.Fatal("probe was not sent during the multi-flush Ready")
	}
	require.Eventually(t, func() bool {
		var metrics metricdata.ResourceMetrics
		if err := reader.Collect(t.Context(), &metrics); err != nil {
			return false
		}
		for _, scope := range metrics.ScopeMetrics {
			for _, measurement := range scope.Metrics {
				if measurement.Name == "ping" {
					if histogram, ok := measurement.Data.(metricdata.Histogram[float64]); ok {
						for _, point := range histogram.DataPoints {
							if point.Count > 0 {
								return true
							}
						}
					}
				}
			}
		}

		return false
	}, 5*time.Second, time.Millisecond, "the peer must accept the matching pong")
	require.Equal(t, int32(3), capture.streams.Load(), "healthy streams must not reconnect")
	for i, index := range observed {
		require.Equal(t, uint64(i+1), index)
	}
}

func TestTransportBoundsLaggingFollowerBatchByGRPCBytes(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer(grpc.MaxRecvMsgSize(transportpkg.GRPCMaxMsgSize))
	capture := &raftBatchCaptureServer{batches: make(chan raftBatchObservation, 4)}
	rafttransportpb.RegisterRaftTransportServiceServer(server, capture)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	pool := transportpkg.NewConnectionPool(transportpkg.TLSPolicy{}, transportpkg.PoolConfig{})
	tr := NewTransport(logging.Testing(), pool, noop.NewMeterProvider(), 1,
		TransportConfig{Reception: []int{8, 8, 8}, Send: []int{8, 8, 8}}, "test", 1024, "", "")
	done := make(chan struct{})
	go func() {
		defer close(done)
		tr.Start(context.Background())
	}()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, tr.Stop(ctx))
		<-done
		require.NoError(t, pool.Close())
	})
	tr.AddPeer(2, listener.Addr().String())

	const count = 256
	messages := make([]*raftpb.Message, count)
	for i := range messages {
		messages[i] = &raftpb.Message{
			From: proto.Uint64(1), To: proto.Uint64(2), Type: raftpb.MsgApp.Enum(), Index: new(uint64(i + 1)),
			Entries: []*raftpb.Entry{{Data: make([]byte, 300<<10)}},
		}
	}
	tr.Send(messages)
	var observed []uint64
	batchCount := 0
	for len(observed) < count {
		select {
		case batch := <-capture.batches:
			batchCount++
			require.LessOrEqual(t, batch.size, transportpkg.GRPCMaxMsgSize)
			observed = append(observed, batch.indices...)
		case <-time.After(15 * time.Second):
			t.Fatalf("received %d of %d Raft messages", len(observed), count)
		}
	}
	require.Len(t, observed, count)
	require.Greater(t, batchCount, 1, "the original Ready batch must cross the gRPC limit")
	for i, index := range observed {
		require.Equal(t, uint64(i+1), index)
	}
}
