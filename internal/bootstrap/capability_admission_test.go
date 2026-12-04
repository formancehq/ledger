package bootstrap

import (
	"testing"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/infra/incarnationmigration"
	"github.com/formancehq/ledger/v3/internal/infra/node"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestDormantRestoredCheckpointKeepsBusinessAdmissionOpen(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	batch := store.OpenWriteSession()
	key := dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, dal.SubHistoryAudit).PutUint64(1).Build()
	require.NoError(t, batch.SetProto(key, &auditpb.AuditEntry{Sequence: 1}))
	require.NoError(t, batch.Commit())
	checkpoint, err := store.CreateTemporaryCheckpoint("legacy")
	require.NoError(t, err)
	restored, err := dal.OpenDirect(checkpoint, logging.Testing())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, restored.Close()) })
	require.NoError(t, incarnationmigration.MigrateBeforeRaft(t.Context(), restored))
	marker, err := incarnationmigration.ReadMarker(restored)
	require.NoError(t, err)
	require.False(t, marker.Complete)
	ids, err := incarnationmigration.AdvertisedIDs(restored)
	require.NoError(t, err)
	require.Equal(t, []uint32{uint32(capabilities.StrictAccountTypes), uint32(capabilities.StrictSigningKeyCreate), uint32(capabilities.RevertReversePostingOrder), uint32(capabilities.AccountIncarnationWritesV1)}, ids)
	member := capabilities.Member{NodeID: 1, Role: capabilities.Voter, Capabilities: []capabilities.CapabilityID{capabilities.StrictAccountTypes, capabilities.StrictSigningKeyCreate, capabilities.RevertReversePostingOrder, capabilities.AccountIncarnationWritesV1}}
	proposal, err := node.NewProposal(2, &raftcmdpb.Proposal{Orders: []*raftcmdpb.Order{{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Ledger: "restored", Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{CreateLedger: &raftcmdpb.CreateLedgerOrder{}},
	}}}}})
	require.NoError(t, err)
	policy := &commonpb.ClusterPolicy{CapabilityActivations: []*commonpb.CapabilityActivation{
		{Id: uint32(capabilities.StrictAccountTypes), Active: true},
		{Id: uint32(capabilities.StrictSigningKeyCreate), Active: true},
		{Id: uint32(capabilities.RevertReversePostingOrder), Active: true},
	}}
	require.NoError(t, validateProposalCapabilityAdmission(policy, proposal, []capabilities.Member{member}))
	require.Equal(t, []capabilities.CapabilityID{capabilities.StrictAccountTypes, capabilities.StrictSigningKeyCreate, capabilities.RevertReversePostingOrder}, mustReadyForAutomaticActivation(t, []capabilities.Member{member}))

	member.Capabilities = capabilities.SupportedIDs()
	require.ErrorIs(t, validateProposalCapabilityAdmission(policy, proposal, []capabilities.Member{member}), capabilities.ErrActivationPending)
}

func mustReadyForAutomaticActivation(t *testing.T, members []capabilities.Member) []capabilities.CapabilityID {
	t.Helper()
	ready, err := readyForAutomaticActivation(capabilities.AutomaticallyActivatedIDs(), members)
	require.NoError(t, err)

	return ready
}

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
	_, err := capabilities.PrepareProposal(command)
	require.NoError(t, err)
	proposal, err := node.NewProposal(1, command)
	require.NoError(t, err)
	supported := []capabilities.CapabilityID{capabilities.StrictAccountTypes, capabilities.StrictSigningKeyCreate}
	preexisting := &commonpb.ClusterPolicy{CapabilityActivations: []*commonpb.CapabilityActivation{{Id: uint32(capabilities.StrictAccountTypes), Active: true}}}
	members := []capabilities.Member{
		{NodeID: 1, Role: capabilities.Voter, Reachable: true, Capabilities: supported},
		{NodeID: 2, Role: capabilities.Voter, Reachable: true, Capabilities: []capabilities.CapabilityID{capabilities.StrictAccountTypes}},
	}
	require.ErrorIs(t, validateProposalCapabilityAdmissionWithSupported(preexisting, proposal, members, supported), capabilities.ErrCapabilityUnsupported)
	members[1].Capabilities = supported
	require.ErrorIs(t, validateProposalCapabilityAdmissionWithSupported(preexisting, proposal, members, supported), capabilities.ErrActivationPending)
	policy := &commonpb.ClusterPolicy{CapabilityActivations: []*commonpb.CapabilityActivation{{Id: uint32(capabilities.StrictAccountTypes), Active: true}, {Id: uint32(capabilities.StrictSigningKeyCreate), Active: true}}}
	require.NoError(t, validateProposalCapabilityAdmissionWithSupported(policy, proposal, members, supported))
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
	require.ErrorIs(t, validateProposalCapabilityAdmissionWithSupported(policy, proposal, members, supported), capabilities.ErrCapabilityUnsupported)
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
	_, err := capabilities.PrepareProposal(command)
	require.NoError(t, err)
	proposal, err := node.NewProposal(1, command)
	require.NoError(t, err)
	supported := []capabilities.CapabilityID{capabilities.StrictAccountTypes}
	members := []capabilities.Member{{NodeID: 1, Role: capabilities.Voter, Reachable: true, Capabilities: supported}}
	require.NoError(t, validateProposalCapabilityAdmissionWithSupported(policy, proposal, members, supported))
}

func TestHistoryActivationBlocksBusinessWritesUntilCommit(t *testing.T) {
	proposal, err := node.NewProposal(1, &raftcmdpb.Proposal{Payload: &raftcmdpb.Proposal_Batch{Batch: &raftcmdpb.ExecutionBatch{
		Orders: []*raftcmdpb.Order{{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger: "ledger", Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{CreateLedger: &raftcmdpb.CreateLedgerOrder{}},
		}}}},
	}}})
	require.NoError(t, err)
	policy := &commonpb.ClusterPolicy{CapabilityActivations: []*commonpb.CapabilityActivation{
		{Id: uint32(capabilities.StrictAccountTypes), Active: true},
		{Id: uint32(capabilities.StrictSigningKeyCreate), Active: true},
		{Id: uint32(capabilities.RevertReversePostingOrder), Active: true},
		{Id: uint32(capabilities.AccountIncarnationWritesV1), Active: true},
	}}
	members := []capabilities.Member{{NodeID: 1, Role: capabilities.Voter, Capabilities: capabilities.SupportedIDs()}}
	require.ErrorIs(t, validateProposalCapabilityAdmission(policy, proposal, members), capabilities.ErrActivationPending)
	policy.CapabilityActivations = append(policy.CapabilityActivations, &commonpb.CapabilityActivation{Id: uint32(capabilities.AccountIncarnationHistoryCompleteV1), Active: true})
	require.NoError(t, validateProposalCapabilityAdmission(policy, proposal, members))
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
		require.NoError(t, validateProposalCapabilityAdmissionWithSupported(&commonpb.ClusterPolicy{}, proposal, members, supported), "unmarked writes remain available during the rolling upgrade")
		require.Empty(t, proposal.RequiredCapabilities())
		decoded := new(raftcmdpb.Proposal)
		require.NoError(t, decoded.UnmarshalVT(proposal.Data()))
		require.Empty(t, decoded.GetRequiredCapabilities())
		members[1].Capabilities = supported
		require.ErrorIs(t, validateProposalCapabilityAdmissionWithSupported(&commonpb.ClusterPolicy{}, proposal, members, supported), capabilities.ErrActivationPending)
		inactive := &commonpb.ClusterPolicy{CapabilityActivations: []*commonpb.CapabilityActivation{{Id: uint32(capabilities.StrictAccountTypes)}}}
		require.ErrorIs(t, validateProposalCapabilityAdmissionWithSupported(inactive, proposal, members, supported), capabilities.ErrActivationPending)
		configuration, err := node.NewProposal(2, &raftcmdpb.Proposal{Payload: &raftcmdpb.Proposal_SetClusterPolicy{
			SetClusterPolicy: &raftcmdpb.SetClusterPolicyProposal{Policy: &commonpb.ClusterPolicy{Revision: 2}, ConfigurationOnly: true},
		}})
		require.NoError(t, err)
		require.NoError(t, validateProposalCapabilityAdmissionWithSupported(inactive, configuration, members, supported))
		activation, err := node.NewProposal(3, &raftcmdpb.Proposal{Payload: &raftcmdpb.Proposal_CapabilityActivation{
			CapabilityActivation: &commonpb.CapabilityActivation{Id: uint32(capabilities.StrictAccountTypes), Active: true},
		}})
		require.NoError(t, err)
		members[1].Capabilities = nil
		require.ErrorIs(t, validateProposalCapabilityAdmissionWithSupported(inactive, activation, members, supported), capabilities.ErrCapabilityUnsupported)
		require.NoError(t, validateProposalCapabilityAdmissionWithSupported(inactive, proposal, members, supported), "unmarked writes remain available while an old member is present")
		members[1].Capabilities = supported
		require.NoError(t, validateProposalCapabilityAdmissionWithSupported(inactive, activation, members, supported))
		require.ErrorIs(t, validateProposalCapabilityAdmissionWithSupported(inactive, proposal, members, supported), capabilities.ErrActivationPending, "submission does not release the barrier before commit")
		inactive.CapabilityActivations[0].Active = true
		require.NoError(t, validateProposalCapabilityAdmissionWithSupported(inactive, proposal, members, supported), "a prepared unmarked proposal retains its selected semantics")
		marked := &raftcmdpb.Proposal{Orders: []*raftcmdpb.Order{capabilityTransactionOrder("ledger")}}
		_, err = capabilities.PrepareProposal(marked)
		require.NoError(t, err)
		activeProposal, err := node.NewProposal(4, marked)
		require.NoError(t, err)
		require.NoError(t, validateProposalCapabilityAdmissionWithSupported(inactive, activeProposal, members, supported))
		members[1].Capabilities = nil
		require.ErrorIs(t, validateProposalCapabilityAdmissionWithSupported(inactive, activeProposal, members, supported), capabilities.ErrCapabilityUnsupported)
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

func TestProposalCapabilityAdmissionRejectsLegacyAccountWriteAfterActivation(t *testing.T) {
	command := &raftcmdpb.Proposal{Id: 2, ExecutionPlan: &raftcmdpb.ExecutionPlan{Attributes: []*raftcmdpb.AttributeCoverage{{AttrCode: uint32(dal.SubAttrVolume)}}}}
	proposal, err := node.NewProposal(2, command)
	require.NoError(t, err)
	err = validateProposalCapabilityAdmission(
		&commonpb.ClusterPolicy{CapabilityActivations: []*commonpb.CapabilityActivation{{Id: uint32(capabilities.AccountIncarnationWritesV1), Active: true}}},
		proposal,
		[]capabilities.Member{{NodeID: 1, Role: capabilities.Voter, Capabilities: []capabilities.CapabilityID{capabilities.AccountIncarnationWritesV1}}},
	)
	require.ErrorContains(t, err, "missing incarnation coverage")
}
