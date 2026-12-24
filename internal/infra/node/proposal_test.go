package node

import (
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func TestNewProposalRejectsOversizeJournalAtConstantCoverage(t *testing.T) {
	t.Parallel()

	// Reuse the same entry and order to test the encoded size without allocating
	// a transport-sized buffer. All occurrences have the same coverage.
	entry := make([]byte, 32)
	order := &raftcmdpb.Order{Technical: &raftcmdpb.OrderTechnical{Journal: &raftcmdpb.OperationJournal{AdditionalAccesses: []byte{1}, Preparation: &raftcmdpb.PreparationReadJournal{
		Reads: slices.Repeat([][]byte{entry}, 16<<10),
	}},
	}}
	command := &raftcmdpb.Proposal{Id: 1, Payload: &raftcmdpb.Proposal_Batch{
		Batch: &raftcmdpb.ExecutionBatch{Orders: slices.Repeat([]*raftcmdpb.Order{order}, 128)},
	}}
	proposal, err := NewProposal(1, command)
	require.Nil(t, proposal)
	require.Equal(t, &domain.ErrExecutionPlanTooLarge{
		Size: command.SizeVT(), Limit: maxProposalWireBytes, Unit: "proposal bytes",
	}, err)
}

func TestNewProposalBindsCapabilitiesToSerializedCommand(t *testing.T) {
	command := &raftcmdpb.Proposal{Id: 1}
	proposal, err := NewProposal(1, command)
	require.NoError(t, err)

	command.RequiredCapabilities = []uint32{99}
	require.NotEqual(t, command.GetRequiredCapabilities(), proposal.RequiredCapabilities())

	data := proposal.Data()
	data[0] ^= 0xff
	require.NotEqual(t, data, proposal.Data())
}

func TestProposalSetPredictedIndexPatchesSerializedPayload(t *testing.T) {
	command := &raftcmdpb.Proposal{Id: 1}
	proposal, err := NewProposal(1, command)
	require.NoError(t, err)

	proposal.SetPredictedIndex(42)

	decoded := new(raftcmdpb.Proposal)
	require.NoError(t, decoded.UnmarshalVT(proposal.Data()))
	require.Equal(t, uint64(42), decoded.GetPredictedIndex())
}

func TestProposalSerializesPreparedCapabilityAfterPredictedIndex(t *testing.T) {
	t.Parallel()
	command := &raftcmdpb.Proposal{
		Payload: &raftcmdpb.Proposal_Batch{Batch: &raftcmdpb.ExecutionBatch{Orders: []*raftcmdpb.Order{{
			Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
					Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{CreateTransaction: &raftcmdpb.CreateTransactionOrder{}},
				}},
			}},
		}}}}, Id: 1}
	command.RequiredCapabilities = []uint32{uint32(capabilities.StrictAccountTypes)}
	proposal, err := NewProposal(1, command)
	require.NoError(t, err)
	proposal.SetPredictedIndex(42)
	decoded := new(raftcmdpb.Proposal)
	require.NoError(t, decoded.UnmarshalVT(proposal.Data()))
	require.Equal(t, uint64(42), decoded.GetPredictedIndex())
	require.Equal(t, []uint32{uint32(capabilities.StrictAccountTypes)}, decoded.GetRequiredCapabilities())
	require.Equal(t, []capabilities.CapabilityID{capabilities.StrictAccountTypes}, proposal.RequiredCapabilities())
}

func TestNewProposalDoesNotMarkPolicyControl(t *testing.T) {
	t.Parallel()
	command := &raftcmdpb.Proposal{Id: 1, RequiredCapabilities: []uint32{uint32(capabilities.StrictAccountTypes)},
		Payload: &raftcmdpb.Proposal_SetClusterPolicy{SetClusterPolicy: &raftcmdpb.SetClusterPolicyProposal{
			Policy: &commonpb.ClusterPolicy{Revision: 2, TechnicalConfigPresent: true, RotationThreshold: 500},
		}}}
	proposal, err := NewProposal(1, command)
	require.NoError(t, err)
	want := []uint32{uint32(capabilities.StrictAccountTypes)}
	require.Equal(t, want, command.GetRequiredCapabilities())
	decoded := new(raftcmdpb.Proposal)
	require.NoError(t, decoded.UnmarshalVT(proposal.Data()))
	require.Equal(t, want, decoded.GetRequiredCapabilities())
	require.Equal(t, []capabilities.CapabilityID{capabilities.StrictAccountTypes}, proposal.RequiredCapabilities())
}

func TestNewProposalLeavesPolicyControlWithoutTechnicalFieldsUnmarked(t *testing.T) {
	t.Parallel()
	command := &raftcmdpb.Proposal{Id: 1, Payload: &raftcmdpb.Proposal_SetClusterPolicy{SetClusterPolicy: &raftcmdpb.SetClusterPolicyProposal{
		Policy: &commonpb.ClusterPolicy{Revision: 2},
	}}}
	proposal, err := NewProposal(1, command)
	require.NoError(t, err)
	require.Empty(t, command.GetRequiredCapabilities())
	require.Empty(t, proposal.RequiredCapabilities())
}

func TestNewProposalAppendsPredictedIndexWithoutMutatingPrefix(t *testing.T) {
	command := &raftcmdpb.Proposal{Id: 1}
	proposal, err := NewProposal(1, command)
	require.NoError(t, err)

	before := proposal.Data()
	proposal.SetPredictedIndex(42)
	after := proposal.Data()
	require.Greater(t, len(after), len(before))
	require.Equal(t, before, after[:len(before)])
}

func TestNewProposalReservesPredictedIndexCapacity(t *testing.T) {
	for _, size := range []int{77, 8192, 1048576} {
		t.Run(fmt.Sprintf("size-%d", size), func(t *testing.T) {
			command := &raftcmdpb.Proposal{Id: 1}
			command.ProtoReflect().SetUnknown(protowire.AppendBytes(protowire.AppendTag(nil, 2047, protowire.BytesType), make([]byte, size)))
			proposal, err := NewProposal(1, command)
			require.NoError(t, err)
			before := &proposal.data[0]
			require.GreaterOrEqual(t, cap(proposal.data)-len(proposal.data), protowire.SizeTag(predictedIndexField)+8)
			proposal.SetPredictedIndex(42)
			require.Same(t, before, &proposal.data[0])
		})
	}
}

func TestNewProposalDerivesActiveCapabilitiesFromTransition(t *testing.T) {
	command := &raftcmdpb.Proposal{
		Id:      1,
		Payload: &raftcmdpb.Proposal_CapabilityActivation{CapabilityActivation: &commonpb.CapabilityActivation{Id: 7, Active: true}},
	}

	proposal, err := NewProposal(1, command)
	require.NoError(t, err)
	require.Equal(t, []capabilities.CapabilityID{7}, proposal.ActivePolicyCapabilities())
}
