package admission

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/protoadapt"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/transport"
	"github.com/formancehq/ledger/v3/internal/proto/rafttransportpb"
)

func TestValidateProposalSize(t *testing.T) {
	t.Parallel()
	require.NoError(t, validateProposalSize(64, 64))
	var tooLarge *domain.ErrProposalTooLarge
	require.ErrorAs(t, validateProposalSize(65, 64), &tooLarge)
	require.Equal(t, 65, tooLarge.Size)
	require.Equal(t, 64, tooLarge.Limit)
	require.NoError(t, validateProposalSize(maxRaftProposalBytes, maxRaftProposalBytes))
	require.ErrorAs(t, validateProposalSize(maxRaftProposalBytes+1, maxRaftProposalBytes), &tooLarge)
	require.Equal(t, maxRaftProposalBytes, tooLarge.Limit)
}

func TestRaftProposalBudgetIncludesEncodedAppendFraming(t *testing.T) {
	t.Parallel()
	// A payload at this size uses four-byte length prefixes, as does a
	// proposal at the limit. Use maximal Raft scalar values to bound the framing.
	const payloadSize = 1 << 21
	message := &raftpb.Message{
		Type: raftpb.MsgApp.Enum(), From: proto.Uint64(math.MaxUint64), To: proto.Uint64(math.MaxUint64),
		Term: proto.Uint64(math.MaxUint64), LogTerm: proto.Uint64(math.MaxUint64),
		Index: proto.Uint64(math.MaxUint64), Commit: proto.Uint64(math.MaxUint64),
		Entries: []*raftpb.Entry{{
			Type: raftpb.EntryNormal.Enum(), Term: proto.Uint64(math.MaxUint64), Index: proto.Uint64(math.MaxUint64),
			Data: make([]byte, payloadSize),
		}},
	}
	request := &rafttransportpb.SendMessageRequest{
		Message: &rafttransportpb.SendMessageRequest_Raft{Raft: &rafttransportpb.RaftRequestBatch{
			Messages: []*rafttransportpb.RaftRequestMessage{{
				Id: math.MaxUint64, Message: make([]byte, proto.Size(protoadapt.MessageV2Of(message))),
			}},
		}},
	}
	// Reserve another 16 bytes for the predicted index appended by the runner.
	framing := proto.Size(request) - payloadSize + 16
	require.LessOrEqual(t, maxRaftProposalBytes+framing, transport.GRPCMaxMsgSize)
}
