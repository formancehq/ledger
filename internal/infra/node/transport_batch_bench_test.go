package node

import (
	"testing"

	"google.golang.org/protobuf/proto"

	transportpkg "github.com/formancehq/ledger/v3/internal/infra/transport"
	"github.com/formancehq/ledger/v3/internal/proto/rafttransportpb"
)

// BenchmarkRaftTransportBatchSizing isolates protobuf size accounting from
// serialization and network I/O. The original path sizes one request; the
// bounded path checks each candidate request before it can be sent.
func BenchmarkRaftTransportBatchSizing(b *testing.B) {
	for _, scenario := range []struct {
		name        string
		messageSize int
	}{
		{name: "256x1KiB", messageSize: 1 << 10},
		{name: "256x300KiB", messageSize: 300 << 10},
	} {
		payload := make([]byte, scenario.messageSize)
		messages := make([]*rafttransportpb.RaftRequestMessage, 256)
		for i := range messages {
			messages[i] = &rafttransportpb.RaftRequestMessage{Id: uint64(i), Message: payload}
		}
		b.Run(scenario.name+"/original", func(b *testing.B) {
			request := &rafttransportpb.SendMessageRequest{Message: &rafttransportpb.SendMessageRequest_Raft{
				Raft: &rafttransportpb.RaftRequestBatch{Messages: messages},
			}}
			b.ReportAllocs()
			b.SetBytes(int64(len(messages) * scenario.messageSize))
			for b.Loop() {
				_ = proto.Size(request)
			}
		})
		b.Run(scenario.name+"/bounded", func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(messages) * scenario.messageSize))
			for b.Loop() {
				batchPayloadSize := 0
				for _, message := range messages {
					messageSize := raftRequestMessageWireSize(message)
					if raftRequestWireSize(batchPayloadSize+messageSize) > transportpkg.GRPCMaxMsgSize {
						batchPayloadSize = 0
					}
					batchPayloadSize += messageSize
				}
			}
		})
	}
}
