package bootstrap

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/infra/node"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func TestValidateActiveRejectsIncompleteMembership(t *testing.T) {
	t.Parallel()

	err := capabilities.ValidateActive(
		[]capabilities.CapabilityID{7},
		[]capabilities.CapabilityID{7},
		[]capabilities.Member{{NodeID: 1, Role: capabilities.Voter}},
	)

	require.ErrorIs(t, err, capabilities.ErrCapabilityUnsupported)
}

func TestStrictSigningKeyCreateRollingAdmission(t *testing.T) {
	t.Parallel()
	command := &raftcmdpb.Proposal{Payload: &raftcmdpb.Proposal_Batch{Batch: &raftcmdpb.ExecutionBatch{Orders: []*raftcmdpb.Order{{
		Type: &raftcmdpb.Order_SystemScoped{SystemScoped: &raftcmdpb.SystemScopedOrder{Payload: &raftcmdpb.SystemScopedOrder_RegisterSigningKey{
			RegisterSigningKey: &raftcmdpb.RegisterSigningKeyOrder{KeyId: "k"},
		}}},
	}}}}}
	command.RequiredCapabilities = []uint32{uint32(capabilities.StrictSigningKeyCreate)}
	proposal, err := node.NewProposal(1, command)
	require.NoError(t, err)
	// Model the signing-key rollout before later capabilities are advertised.
	supported := []capabilities.CapabilityID{capabilities.StrictAccountTypes, capabilities.StrictSigningKeyCreate}
	preexisting := &commonpb.ClusterPolicy{CapabilityActivations: []*commonpb.CapabilityActivation{{Id: uint32(capabilities.StrictAccountTypes), Active: true}}}
	members := []capabilities.Member{
		{NodeID: 1, Role: capabilities.Voter, Reachable: true, Capabilities: supported},
		{NodeID: 2, Role: capabilities.Voter, Reachable: true, Capabilities: []capabilities.CapabilityID{capabilities.StrictAccountTypes}},
	}
	require.ErrorIs(t, validateProposalCapabilityAdmissionWithSupported(preexisting, proposal, members, 1, supported), capabilities.ErrCapabilityUnsupported)
	members[1].Capabilities = supported
	require.ErrorIs(t, validateProposalCapabilityAdmissionWithSupported(preexisting, proposal, members, 1, supported), capabilities.ErrActivationPending)
	policy := &commonpb.ClusterPolicy{CapabilityActivations: []*commonpb.CapabilityActivation{{Id: uint32(capabilities.StrictAccountTypes), Active: true}, {Id: uint32(capabilities.StrictSigningKeyCreate), Active: true}, {Id: uint32(capabilities.TransactionUpdatedAt), Active: true}}}
	require.NoError(t, validateProposalCapabilityAdmissionWithSupported(policy, proposal, members, 1, supported))
}

func TestRevertProposalRejectsMixedMemberBeforeRaft(t *testing.T) {
	t.Parallel()
	command := &raftcmdpb.Proposal{Orders: []*raftcmdpb.Order{{Type: &raftcmdpb.Order_LedgerScoped{
		LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: "ledger", Payload: &raftcmdpb.LedgerScopedOrder_Apply{
			Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_RevertTransaction{
				RevertTransaction: &raftcmdpb.RevertTransactionOrder{TransactionId: 1},
			}},
		}},
	}}}}
	command.RequiredCapabilities = []uint32{uint32(capabilities.RevertReversePostingOrder)}
	proposal, err := node.NewProposal(1, command)
	require.NoError(t, err)
	supported := capabilities.SupportedIDs()
	members := []capabilities.Member{
		{NodeID: 1, Role: capabilities.Voter, Reachable: true, Capabilities: supported},
		{NodeID: 2, Role: capabilities.Voter, Reachable: true, Capabilities: []capabilities.CapabilityID{capabilities.StrictAccountTypes}},
	}
	policy := &commonpb.ClusterPolicy{CapabilityActivations: []*commonpb.CapabilityActivation{{Id: uint32(capabilities.StrictAccountTypes), Active: true}}}
	require.ErrorIs(t, validateProposalCapabilityAdmissionWithSupported(policy, proposal, members, 1, supported), capabilities.ErrCapabilityUnsupported)
	require.Equal(t, []capabilities.CapabilityID{capabilities.RevertReversePostingOrder}, proposal.RequiredCapabilities())
}

func TestValidateActiveAcceptsNoActivation(t *testing.T) {
	t.Parallel()

	require.NoError(t, capabilities.ValidateActive(nil, nil, nil))
}

func TestProposalCapabilityAdmissionRecoversActiveWithoutIntent(t *testing.T) {
	t.Parallel()
	policy := &commonpb.ClusterPolicy{CapabilityActivations: []*commonpb.CapabilityActivation{{Id: uint32(capabilities.StrictAccountTypes), Active: true}}}
	command := &raftcmdpb.Proposal{Orders: []*raftcmdpb.Order{capabilityTransactionOrder("l")}}
	command.RequiredCapabilities = []uint32{uint32(capabilities.StrictAccountTypes)}
	proposal, err := node.NewProposal(1, command)
	require.NoError(t, err)
	supported := []capabilities.CapabilityID{capabilities.StrictAccountTypes}
	members := []capabilities.Member{{NodeID: 1, Role: capabilities.Voter, Reachable: true, Capabilities: supported}}
	require.NoError(t, validateProposalCapabilityAdmissionWithSupported(policy, proposal, members, 1, supported))
}

func TestValidateActiveAcceptsConvergedMembership(t *testing.T) {
	t.Parallel()

	require.NoError(t, capabilities.ValidateActive(
		[]capabilities.CapabilityID{7},
		[]capabilities.CapabilityID{7},
		[]capabilities.Member{{NodeID: 1, Role: capabilities.Voter, Capabilities: []capabilities.CapabilityID{7}}},
	))
}

func TestProposalCapabilityAdmissionRejectsActivationBeforeRaft(t *testing.T) {
	t.Parallel()

	proposal, err := node.NewProposal(1, &raftcmdpb.Proposal{
		Id: 1,
		Orders: []*raftcmdpb.Order{{
			Type: &raftcmdpb.Order_SystemScoped{SystemScoped: &raftcmdpb.SystemScopedOrder{
				Payload: &raftcmdpb.SystemScopedOrder_SetClusterPolicy{SetClusterPolicy: &raftcmdpb.SetClusterPolicyOrder{
					Policy: &commonpb.ClusterPolicy{CapabilityActivations: []*commonpb.CapabilityActivation{{Id: 7, Active: true}}},
				}},
			}},
		}},
	})
	require.NoError(t, err)

	err = validateProposalCapabilityAdmission(
		&commonpb.ClusterPolicy{},
		proposal,
		[]capabilities.Member{{NodeID: 1, Role: capabilities.Voter}},
		1,
	)

	require.ErrorIs(t, err, capabilities.ErrCapabilityUnsupported)
}

func TestCapabilityActivationBarrierUntilCommitAfterDrain(t *testing.T) {
	t.Parallel()
	command := &raftcmdpb.Proposal{Payload: &raftcmdpb.Proposal_Batch{Batch: &raftcmdpb.ExecutionBatch{
		Orders: []*raftcmdpb.Order{capabilityTransactionOrder("ledger")},
	}}}
	supported := []capabilities.CapabilityID{capabilities.StrictAccountTypes}
	for _, role := range []capabilities.MemberRole{capabilities.Voter, capabilities.Learner} {
		proposal, err := node.NewProposal(1, command)
		require.NoError(t, err)
		members := []capabilities.Member{{NodeID: 1, Role: capabilities.Voter, Reachable: true, Capabilities: supported}, {NodeID: 2, Role: role, Reachable: true}}
		require.NoError(t, validateProposalCapabilityAdmissionWithSupported(&commonpb.ClusterPolicy{}, proposal, members, 1, supported), "unmarked writes remain available during the rolling upgrade")
		require.Empty(t, proposal.RequiredCapabilities())
		decoded := new(raftcmdpb.Proposal)
		require.NoError(t, decoded.UnmarshalVT(proposal.Data()))
		require.Empty(t, decoded.GetRequiredCapabilities())
		members[1].Capabilities = supported
		require.ErrorIs(t, validateProposalCapabilityAdmissionWithSupported(&commonpb.ClusterPolicy{}, proposal, members, 1, supported), capabilities.ErrActivationPending)
		inactive := &commonpb.ClusterPolicy{CapabilityActivations: []*commonpb.CapabilityActivation{{Id: uint32(capabilities.StrictAccountTypes)}}}
		require.ErrorIs(t, validateProposalCapabilityAdmissionWithSupported(inactive, proposal, members, 1, supported), capabilities.ErrActivationPending)
		configuration, err := node.NewProposal(2, &raftcmdpb.Proposal{Payload: &raftcmdpb.Proposal_SetClusterPolicy{
			SetClusterPolicy: &raftcmdpb.SetClusterPolicyProposal{Policy: &commonpb.ClusterPolicy{Revision: 2}, ConfigurationOnly: true},
		}})
		require.NoError(t, err)
		require.NoError(t, validateProposalCapabilityAdmissionWithSupported(inactive, configuration, members, 1, supported))
		activation, err := node.NewProposal(3, &raftcmdpb.Proposal{Payload: &raftcmdpb.Proposal_CapabilityActivation{
			CapabilityActivation: &commonpb.CapabilityActivation{Id: uint32(capabilities.StrictAccountTypes), Active: true},
		}})
		require.NoError(t, err)
		members[1].Capabilities = nil
		require.ErrorIs(t, validateProposalCapabilityAdmissionWithSupported(inactive, activation, members, 1, supported), capabilities.ErrCapabilityUnsupported)
		require.NoError(t, validateProposalCapabilityAdmissionWithSupported(inactive, proposal, members, 1, supported), "unmarked writes remain available while an old member is present")
		members[1].Capabilities = supported
		require.NoError(t, validateProposalCapabilityAdmissionWithSupported(inactive, activation, members, 1, supported))
		require.ErrorIs(t, validateProposalCapabilityAdmissionWithSupported(inactive, proposal, members, 1, supported), capabilities.ErrActivationPending, "submission does not release the barrier before commit")
		inactive.CapabilityActivations[0].Active = true
		require.NoError(t, validateProposalCapabilityAdmissionWithSupported(inactive, proposal, members, 1, supported), "a prepared unmarked proposal retains its selected semantics")
		marked := &raftcmdpb.Proposal{Orders: []*raftcmdpb.Order{capabilityTransactionOrder("ledger")}}
		marked.RequiredCapabilities = []uint32{uint32(capabilities.StrictAccountTypes)}
		activeProposal, err := node.NewProposal(4, marked)
		require.NoError(t, err)
		require.NoError(t, validateProposalCapabilityAdmissionWithSupported(inactive, activeProposal, members, 1, supported))
		members[1].Capabilities = nil
		require.ErrorIs(t, validateProposalCapabilityAdmissionWithSupported(inactive, activeProposal, members, 1, supported), capabilities.ErrCapabilityUnsupported)
	}
}

func capabilityTransactionOrder(ledger string) *raftcmdpb.Order {
	return &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Ledger: ledger,
		Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
			Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{CreateTransaction: &raftcmdpb.CreateTransactionOrder{}},
		}},
	}}}
}

// A restored leader has no committed evidence until its reconciler refreshes
// it; marked writes wait for that refresh instead of failing.
func TestProposalCapabilityAdmissionWaitsForSelfEvidence(t *testing.T) {
	t.Parallel()
	supported := []capabilities.CapabilityID{capabilities.StrictAccountTypes}
	policy := &commonpb.ClusterPolicy{CapabilityActivations: []*commonpb.CapabilityActivation{{Id: uint32(capabilities.StrictAccountTypes), Active: true}}}
	command := &raftcmdpb.Proposal{
		Orders:               []*raftcmdpb.Order{capabilityTransactionOrder("l")},
		RequiredCapabilities: []uint32{uint32(capabilities.StrictAccountTypes)},
	}
	proposal, err := node.NewProposal(1, command)
	require.NoError(t, err)

	restored := []capabilities.Member{{NodeID: 1, Role: capabilities.Voter}}
	require.ErrorIs(t, validateProposalCapabilityAdmissionWithSupported(policy, proposal, restored, 1, supported), capabilities.ErrActivationPending)
	require.ErrorIs(t, validateProposalCapabilityAdmissionWithSupported(policy, proposal, restored, 1, nil), capabilities.ErrCapabilityUnsupported, "a binary without the capability cannot wait for its own evidence")

	remote := []capabilities.Member{{NodeID: 1, Role: capabilities.Voter, Reachable: true, Capabilities: supported}, {NodeID: 2, Role: capabilities.Voter}}
	require.ErrorIs(t, validateProposalCapabilityAdmissionWithSupported(policy, proposal, remote, 1, supported), capabilities.ErrCapabilityUnsupported, "another member's missing evidence is not refreshed by this node")

	remote[0] = capabilities.Member{NodeID: 1, Role: capabilities.Voter}
	require.ErrorIs(t, validateProposalCapabilityAdmissionWithSupported(policy, proposal, remote, 1, supported), capabilities.ErrCapabilityUnsupported, "waiting for this node's evidence does not admit another member's gap")
}
