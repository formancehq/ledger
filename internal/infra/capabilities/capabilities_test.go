package capabilities

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func capabilityState() State {
	return State{Activations: map[CapabilityID]bool{}}
}

func TestStrictSigningKeyCreateWaitsForEveryMember(t *testing.T) {
	t.Parallel()
	members := []Member{
		{NodeID: 1, Role: Voter, Reachable: true, Capabilities: []CapabilityID{StrictSigningKeyCreate}},
		{NodeID: 2, Role: Voter, Reachable: true}, // old binary during rolling upgrade
		{NodeID: 3, Role: Learner, Reachable: true, Capabilities: []CapabilityID{StrictSigningKeyCreate}},
	}
	ready, err := Ready(SupportedIDs(), members)
	require.NoError(t, err)
	require.Empty(t, ready)
	state := State{Activations: map[CapabilityID]bool{}}
	require.False(t, Evaluate(state, []CapabilityID{StrictSigningKeyCreate}, true, members).Allowed)
	// Old unmarked proposals remain admissible and keep their replay semantics.
	require.True(t, Evaluate(state, nil, true, members).Allowed)
	members[1].Capabilities = []CapabilityID{StrictSigningKeyCreate}
	ready, err = Ready(SupportedIDs(), members)
	require.NoError(t, err)
	require.Equal(t, []CapabilityID{StrictSigningKeyCreate}, ready)
	state.Activations[StrictSigningKeyCreate] = true
	require.True(t, Evaluate(state, []CapabilityID{StrictSigningKeyCreate}, true, members).Allowed)
}

func TestMembershipRequiredIDsIncludesOnlyActive(t *testing.T) {
	t.Parallel()
	policy := &commonpb.ClusterPolicy{CapabilityActivations: []*commonpb.CapabilityActivation{
		{Id: 9, Active: true}, {Id: 4, Active: true}, {Id: 7},
	}}
	require.Equal(t, []uint32{4, 9}, MembershipRequiredIDs(policy))
	require.Equal(t, []uint32{4, 9}, ActiveIDs(policy))
}

func TestUnifiedClusterConfigProposalDeclaresCapability(t *testing.T) {
	t.Parallel()
	proposal := &raftcmdpb.Proposal{Payload: &raftcmdpb.Proposal_SetClusterPolicy{
		SetClusterPolicy: &raftcmdpb.SetClusterPolicyProposal{Policy: &commonpb.ClusterPolicy{
			Revision: 2, TechnicalConfigPresent: true, RotationThreshold: 500,
		}},
	}}
	prepared, err := PrepareProposal(proposal)
	require.NoError(t, err)
	require.Equal(t, []CapabilityID{UnifiedClusterConfig}, prepared.RequiredCapabilities())
	require.Equal(t, []uint32{uint32(UnifiedClusterConfig)}, proposal.GetRequiredCapabilities())
	proposal.GetSetClusterPolicy().GetPolicy().SetTechnicalConfig(nil)
	prepared, err = PrepareProposal(proposal)
	require.NoError(t, err)
	require.Empty(t, prepared.RequiredCapabilities(), "released policy proposals remain valid before activation")
	require.Empty(t, proposal.GetRequiredCapabilities())
}

func TestSigningAndUnifiedConfigCapabilitiesCoexistDuringRollout(t *testing.T) {
	t.Parallel()
	require.Equal(t, []CapabilityID{StrictAccountTypes, StrictSigningKeyCreate, RevertReversePostingOrder, UnifiedClusterConfig, TransactionUpdatedAt}, SupportedIDs())
	members := []Member{
		{NodeID: 1, Role: Voter, Reachable: true, Capabilities: SupportedIDs()},
		{NodeID: 2, Role: Voter, Reachable: true, Capabilities: []CapabilityID{StrictAccountTypes, StrictSigningKeyCreate}},
		{NodeID: 3, Role: Learner, Reachable: true, Capabilities: SupportedIDs()},
	}
	ready, err := Ready(SupportedIDs(), members)
	require.NoError(t, err)
	require.Equal(t, []CapabilityID{StrictAccountTypes, StrictSigningKeyCreate}, ready)
	require.False(t, Evaluate(capabilityState(), []CapabilityID{UnifiedClusterConfig}, true, members).Allowed)
	members[1].Capabilities = SupportedIDs()
	ready, err = Ready(SupportedIDs(), members)
	require.NoError(t, err)
	require.Equal(t, SupportedIDs(), ready)

	policy := &commonpb.ClusterPolicy{CapabilityActivations: []*commonpb.CapabilityActivation{
		{Id: uint32(StrictSigningKeyCreate), Active: true},
		{Id: uint32(UnifiedClusterConfig), Active: true},
	}}
	require.NoError(t, ValidateSupportedActive(policy, SupportedIDs()))
	require.Equal(t, []uint32{uint32(StrictSigningKeyCreate), uint32(UnifiedClusterConfig)}, MembershipRequiredIDs(policy))
	require.True(t, Evaluate(FromPolicy(policy), []CapabilityID{StrictSigningKeyCreate, UnifiedClusterConfig}, true, members).Allowed)
}

func TestValidateSupportedActiveRefusesDowngrade(t *testing.T) {
	policy := &commonpb.ClusterPolicy{CapabilityActivations: []*commonpb.CapabilityActivation{
		{Id: 7, Active: true},
		{Id: 8, Active: false},
	}}
	require.NoError(t, ValidateSupportedActive(policy, []CapabilityID{7}))
	require.ErrorContains(t, ValidateSupportedActive(policy, nil), "active capability 7")
}

func TestValidateSupportedActiveAllowsUnsupportedInactiveCapability(t *testing.T) {
	t.Parallel()
	policy := &commonpb.ClusterPolicy{CapabilityActivations: []*commonpb.CapabilityActivation{{Id: 7}}}
	require.NoError(t, ValidateSupportedActive(policy, nil))
	require.NoError(t, ValidateSupportedActive(policy, []CapabilityID{7}))
}

func TestEvaluateIncludesVotersAndLearners(t *testing.T) {
	state := capabilityState()
	state.Activations[99] = true
	decision := Evaluate(state, []CapabilityID{99}, true, []Member{
		{NodeID: 1, Role: Voter, Reachable: true, Capabilities: []CapabilityID{99}},
		{NodeID: 2, Role: Learner, Reachable: true},
	})
	require.False(t, decision.Allowed)
	require.Equal(t, uint64(2), decision.Blockers[0].NodeID)
}

func TestEvaluateAllowsUnrelatedWriteWhenNoFeatureIsDeclared(t *testing.T) {
	decision := Evaluate(capabilityState(), nil, true, []Member{{NodeID: 1, Role: Voter, Reachable: true}})
	require.True(t, decision.Allowed)
}

func TestEvaluateRejectsInactiveCapabilityBeforeInspectingMembers(t *testing.T) {
	decision := Evaluate(capabilityState(), []CapabilityID{7}, true, []Member{{
		NodeID:       1,
		Role:         Voter,
		Reachable:    true,
		Capabilities: []CapabilityID{7},
	}})

	require.False(t, decision.Allowed)
	require.Contains(t, decision.Reason, "unsupported")
	require.Empty(t, decision.Blockers[0].NodeID, "policy blockers do not identify a member")
}

func TestEvaluateRejectsUnreachableMemberEvenWhenCapabilityIsAdvertised(t *testing.T) {
	state := capabilityState()
	state.Activations[7] = true
	decision := Evaluate(state, []CapabilityID{7}, true, []Member{{
		NodeID:       1,
		Role:         Voter,
		Reachable:    false,
		Capabilities: []CapabilityID{7},
	}})

	require.False(t, decision.Allowed)
	require.Len(t, decision.Blockers, 1)
	require.Equal(t, uint64(1), decision.Blockers[0].NodeID)
}

func TestEvaluateAllowsActiveCapabilityWhenAllMembersAdvertiseAndReachIt(t *testing.T) {
	state := capabilityState()
	state.Activations[7] = true
	decision := Evaluate(state, []CapabilityID{7}, true, []Member{
		{NodeID: 1, Role: Voter, Reachable: true, Capabilities: []CapabilityID{7}},
		{NodeID: 2, Role: Learner, Reachable: true, Capabilities: []CapabilityID{7}},
	})

	require.True(t, decision.Allowed)
	require.Empty(t, decision.Blockers)
}

func TestPrepareProposalClearsFutureDeclarations(t *testing.T) {
	proposal := &raftcmdpb.Proposal{RequiredCapabilities: []uint32{99}}
	prepared, err := PrepareProposal(proposal)
	require.NoError(t, err)
	require.Empty(t, prepared.RequiredCapabilities())
	require.Empty(t, proposal.GetRequiredCapabilities())
}

func TestPrepareProposalMarksTransactionSemantics(t *testing.T) {
	t.Parallel()
	order := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
			Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{CreateTransaction: &raftcmdpb.CreateTransactionOrder{}},
		}},
	}}}
	proposal := &raftcmdpb.Proposal{Payload: &raftcmdpb.Proposal_Batch{Batch: &raftcmdpb.ExecutionBatch{Orders: []*raftcmdpb.Order{order}}}}
	prepared, err := PrepareProposal(proposal)
	require.NoError(t, err)
	require.Equal(t, []CapabilityID{StrictAccountTypes}, prepared.RequiredCapabilities())
	require.Equal(t, []uint32{uint32(StrictAccountTypes)}, proposal.GetRequiredCapabilities())
	order.GetLedgerScoped().GetApply().Data = &raftcmdpb.LedgerApplyOrder_ExecuteNumscript{ExecuteNumscript: &raftcmdpb.ExecuteNumscriptOrder{}}
	prepared, err = PrepareProposal(proposal)
	require.NoError(t, err)
	require.Equal(t, []CapabilityID{StrictAccountTypes}, prepared.RequiredCapabilities())
}

func TestPrepareProposalMarksOnlyTransactionInMixedBatch(t *testing.T) {
	t.Parallel()
	create := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{CreateLedger: &raftcmdpb.CreateLedgerOrder{}},
	}}}
	transaction := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
			Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{CreateTransaction: &raftcmdpb.CreateTransactionOrder{}},
		}},
	}}}
	proposal := &raftcmdpb.Proposal{Payload: &raftcmdpb.Proposal_Batch{Batch: &raftcmdpb.ExecutionBatch{Orders: []*raftcmdpb.Order{create, transaction}}}}
	prepared, err := PrepareProposal(proposal)
	require.NoError(t, err)
	require.Equal(t, []CapabilityID{StrictAccountTypes}, prepared.RequiredCapabilities())
	require.Equal(t, []uint32{1}, proposal.GetRequiredCapabilities())
	proposal.GetBatch().Orders = []*raftcmdpb.Order{create}
	prepared, err = PrepareProposal(proposal)
	require.NoError(t, err)
	require.Empty(t, prepared.RequiredCapabilities())
	require.Empty(t, proposal.GetRequiredCapabilities())
}

func TestStrictAccountTypesActivation(t *testing.T) {
	t.Parallel()
	member := Member{NodeID: 1, Role: Voter, Reachable: true, Capabilities: SupportedIDs()}
	state := capabilityState()
	require.False(t, Evaluate(state, []CapabilityID{StrictAccountTypes}, true, []Member{member}).Allowed)
	state.Activations[StrictAccountTypes] = true
	require.True(t, Evaluate(state, []CapabilityID{StrictAccountTypes}, true, []Member{member}).Allowed)
	member.Capabilities = nil
	require.False(t, Evaluate(state, []CapabilityID{StrictAccountTypes}, true, []Member{member}).Allowed)
}

func TestRevertCapabilityUsesDistinctIDAndPreservesStrictDeclaration(t *testing.T) {
	t.Parallel()
	revert := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
			Data: &raftcmdpb.LedgerApplyOrder_RevertTransaction{RevertTransaction: &raftcmdpb.RevertTransactionOrder{}},
		}},
	}}}
	transaction := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
			Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{CreateTransaction: &raftcmdpb.CreateTransactionOrder{}},
		}},
	}}}
	proposal := &raftcmdpb.Proposal{Payload: &raftcmdpb.Proposal_Batch{Batch: &raftcmdpb.ExecutionBatch{Orders: []*raftcmdpb.Order{revert, transaction}}}}
	prepared, err := PrepareProposal(proposal)
	require.NoError(t, err)
	require.Equal(t, []CapabilityID{StrictAccountTypes, RevertReversePostingOrder, TransactionUpdatedAt}, prepared.RequiredCapabilities())
	require.Equal(t, []uint32{1, 3, 6}, proposal.GetRequiredCapabilities())
	require.Equal(t, []CapabilityID{StrictAccountTypes, StrictSigningKeyCreate, RevertReversePostingOrder, UnifiedClusterConfig, TransactionUpdatedAt}, SupportedIDs())
}

func TestFromPolicyRoundTrip(t *testing.T) {
	state := FromPolicy(&commonpb.ClusterPolicy{
		CapabilityActivations: []*commonpb.CapabilityActivation{{Id: 99, Active: true}},
	})
	require.True(t, state.Activations[99])
	require.NoError(t, state.Validate())
}

func TestActiveIDsReturnsSortedActiveIDs(t *testing.T) {
	t.Parallel()

	policy := &commonpb.ClusterPolicy{
		CapabilityActivations: []*commonpb.CapabilityActivation{
			{Id: 9, Active: true},
			nil,
			{Id: 3, Active: false},
			{Id: 4, Active: true},
		},
	}

	require.Equal(t, []uint32{4, 9}, ActiveIDs(policy))
	require.Nil(t, ActiveIDs(nil))
}

func TestReadyReturnsIntersectionAcrossMembers(t *testing.T) {
	members := []Member{
		{NodeID: 1, Role: Voter, Capabilities: []CapabilityID{1, 2}},
		{NodeID: 2, Role: Learner, Capabilities: []CapabilityID{1}},
	}

	ready, err := Ready([]CapabilityID{2, 1}, members)
	require.NoError(t, err)
	require.Equal(t, []CapabilityID{1}, ready)
}

func TestReadyDoesNotActivateAnEmptyCluster(t *testing.T) {
	ready, err := Ready([]CapabilityID{1}, nil)
	require.NoError(t, err)
	require.Empty(t, ready)
}

func TestReadyRejectsMalformedMemberEvidence(t *testing.T) {
	_, err := Ready([]CapabilityID{1}, []Member{{
		NodeID:       1,
		Role:         Voter,
		Capabilities: []CapabilityID{1, 1},
	}})
	require.ErrorContains(t, err, "invalid capability evidence")
}

func TestReadyIgnoresUnsupportedAdvertisedIDs(t *testing.T) {
	ready, err := Ready([]CapabilityID{1}, []Member{{
		NodeID:       1,
		Role:         Voter,
		Capabilities: []CapabilityID{1, 99},
	}})
	require.NoError(t, err)
	require.Equal(t, []CapabilityID{1}, ready)
}

func ledgerScopedOrder(payload *raftcmdpb.LedgerScopedOrder) *raftcmdpb.Order {
	return &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: payload}}
}

func applyOrder(apply *raftcmdpb.LedgerApplyOrder) *raftcmdpb.Order {
	return ledgerScopedOrder(&raftcmdpb.LedgerScopedOrder{Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: apply}})
}

func mirrorOrder(entry *raftcmdpb.MirrorLogEntry) *raftcmdpb.Order {
	return ledgerScopedOrder(&raftcmdpb.LedgerScopedOrder{Payload: &raftcmdpb.LedgerScopedOrder_MirrorIngest{MirrorIngest: &raftcmdpb.MirrorIngestOrder{Entry: entry}}})
}

func TestRequiresMarksTransactionUpdates(t *testing.T) {
	t.Parallel()
	txTarget := &commonpb.Target{Target: &commonpb.Target_TransactionId{TransactionId: 1}}
	accountTarget := &commonpb.Target{Target: &commonpb.Target_Account{Account: &commonpb.TargetAccount{Addr: "alice"}}}
	create := applyOrder(&raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{CreateTransaction: &raftcmdpb.CreateTransactionOrder{}}})
	saveTx := applyOrder(&raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_AddMetadata{AddMetadata: &raftcmdpb.SaveMetadataOrder{Target: txTarget}}})

	for _, tc := range []struct {
		name   string
		orders []*raftcmdpb.Order
		want   []uint32
	}{
		{name: "transaction metadata save", orders: []*raftcmdpb.Order{saveTx}, want: []uint32{uint32(TransactionUpdatedAt)}},
		{name: "transaction metadata delete", orders: []*raftcmdpb.Order{applyOrder(&raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_DeleteMetadata{DeleteMetadata: &raftcmdpb.DeleteMetadataOrder{Target: txTarget}}})}, want: []uint32{uint32(TransactionUpdatedAt)}},
		{name: "revert", orders: []*raftcmdpb.Order{applyOrder(&raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_RevertTransaction{RevertTransaction: &raftcmdpb.RevertTransactionOrder{}}})}, want: []uint32{uint32(RevertReversePostingOrder), uint32(TransactionUpdatedAt)}},
		{name: "account metadata", orders: []*raftcmdpb.Order{applyOrder(&raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_AddMetadata{AddMetadata: &raftcmdpb.SaveMetadataOrder{Target: accountTarget}}})}},
		{name: "mirror transaction metadata save", orders: []*raftcmdpb.Order{mirrorOrder(&raftcmdpb.MirrorLogEntry{Data: &raftcmdpb.MirrorLogEntry_SavedMetadata{SavedMetadata: &raftcmdpb.MirrorSavedMetadata{Target: txTarget}}})}, want: []uint32{uint32(TransactionUpdatedAt)}},
		{name: "mirror transaction metadata delete", orders: []*raftcmdpb.Order{mirrorOrder(&raftcmdpb.MirrorLogEntry{Data: &raftcmdpb.MirrorLogEntry_DeletedMetadata{DeletedMetadata: &raftcmdpb.MirrorDeletedMetadata{Target: txTarget}}})}, want: []uint32{uint32(TransactionUpdatedAt)}},
		{name: "mirror revert", orders: []*raftcmdpb.Order{mirrorOrder(&raftcmdpb.MirrorLogEntry{Data: &raftcmdpb.MirrorLogEntry_RevertedTransaction{RevertedTransaction: &raftcmdpb.MirrorRevertedTransaction{}}})}, want: []uint32{uint32(TransactionUpdatedAt)}},
		{name: "mirror account metadata", orders: []*raftcmdpb.Order{mirrorOrder(&raftcmdpb.MirrorLogEntry{Data: &raftcmdpb.MirrorLogEntry_SavedMetadata{SavedMetadata: &raftcmdpb.MirrorSavedMetadata{Target: accountTarget}}})}},
		{name: "mirror created transaction", orders: []*raftcmdpb.Order{mirrorOrder(&raftcmdpb.MirrorLogEntry{Data: &raftcmdpb.MirrorLogEntry_CreatedTransaction{CreatedTransaction: &raftcmdpb.MirrorCreatedTransaction{}}})}},
		{name: "mixed batch", orders: []*raftcmdpb.Order{saveTx, create}, want: []uint32{uint32(StrictAccountTypes), uint32(TransactionUpdatedAt)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var got []uint32
			for _, id := range SupportedIDs() {
				if slices.ContainsFunc(tc.orders, func(order *raftcmdpb.Order) bool { return Requires(id, order) }) {
					got = append(got, uint32(id))
				}
			}
			require.Equal(t, tc.want, got)
		})
	}
}

func TestTransactionUpdatedAtActivation(t *testing.T) {
	t.Parallel()
	member := Member{NodeID: 1, Role: Voter, Reachable: true, Capabilities: SupportedIDs()}
	state := capabilityState()
	require.False(t, Evaluate(state, []CapabilityID{TransactionUpdatedAt}, true, []Member{member}).Allowed)
	state.Activations[TransactionUpdatedAt] = true
	require.True(t, Evaluate(state, []CapabilityID{TransactionUpdatedAt}, true, []Member{member}).Allowed)
	member.Capabilities = []CapabilityID{StrictAccountTypes}
	require.False(t, Evaluate(state, []CapabilityID{TransactionUpdatedAt}, true, []Member{member}).Allowed)
}
