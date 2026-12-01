package node

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"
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
}

func (s *raftBatchCaptureServer) StreamMessages(stream grpc.BidiStreamingServer[rafttransportpb.SendMessageRequest, rafttransportpb.SendMessageResponse]) error {
	for {
		request, err := stream.Recv()
		if err != nil {
			return err
		}
		if ping := request.GetPing(); ping != nil {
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
			From: proto.Uint64(1), To: proto.Uint64(2), Type: raftpb.MsgApp.Enum(), Index: proto.Uint64(uint64(i + 1)),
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
