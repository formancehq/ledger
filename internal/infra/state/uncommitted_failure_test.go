package state

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func clusterPolicyProposal(id uint64, policy *commonpb.ClusterPolicy) *raftcmdpb.Proposal {
	return &raftcmdpb.Proposal{Id: id, Payload: &raftcmdpb.Proposal_SetClusterPolicy{
		SetClusterPolicy: &raftcmdpb.SetClusterPolicyProposal{Policy: policy},
	}}
}

func TestApplyProposal_InvalidClusterPolicyIsUncommittedAndRetryable(t *testing.T) {
	t.Parallel()
	fsm, store, _ := newTestMachine(t)
	before := fsm.State.NextAuditSequenceID
	beforeTimestamp := fsm.State.LastAppliedTimestamp

	proposal := clusterPolicyProposal(1, nil)
	proposal.Idempotency = &commonpb.Idempotency{Key: "policy-retry"}
	result, err := fsm.ApplyEntries(context.Background(), store, makeEntry(t, 1, proposal))
	require.NoError(t, err)
	var invalid *domain.ErrClusterPolicyInvalid
	require.ErrorAs(t, result.Results[0].Error, &invalid)
	require.False(t, result.Results[0].AuditEntryWritten)
	require.Equal(t, before, fsm.State.NextAuditSequenceID)
	require.Equal(t, beforeTimestamp, fsm.State.LastAppliedTimestamp)
	_, frozen := fsm.Registry.Idempotency.Get("policy-retry")
	require.False(t, frozen)

	proposal = clusterPolicyProposal(2, idempotencyTestPolicy(2, 1000))
	proposal.Idempotency = &commonpb.Idempotency{Key: "policy-retry"}
	result, err = fsm.ApplyEntries(context.Background(), store, makeEntry(t, 2, proposal))
	require.NoError(t, err)
	require.NoError(t, result.Results[0].Error)
	require.True(t, result.Results[0].AuditEntryWritten)
	require.Equal(t, before+1, fsm.State.NextAuditSequenceID)
	entries := listAuditEntries(t, store, 0)
	require.Len(t, entries, 1)
	require.Nil(t, entries[0].GetIdempotency(), "a policy control freezes no idempotency outcome")
	_, frozen = fsm.Registry.Idempotency.Get("policy-retry")
	require.False(t, frozen)
}

func TestApplyProposal_ClusterPolicyRevisionConflictIsUncommitted(t *testing.T) {
	t.Parallel()
	fsm, store, _ := newTestMachine(t)
	ctx := context.Background()
	policy := idempotencyTestPolicy(2, 1000)
	result, err := fsm.ApplyEntries(ctx, store, makeEntry(t, 1, clusterPolicyProposal(1, policy)))
	require.NoError(t, err)
	require.NoError(t, result.Results[0].Error)
	before := fsm.State.NextAuditSequenceID
	beforeTimestamp := fsm.State.LastAppliedTimestamp

	conflicting := idempotencyTestPolicy(2, 2000)
	proposal := clusterPolicyProposal(2, conflicting)
	proposal.Idempotency = &commonpb.Idempotency{Key: "policy-conflict"}
	result, err = fsm.ApplyEntries(ctx, store, makeEntry(t, 2, proposal))
	require.NoError(t, err)
	var conflict *domain.ErrClusterPolicyRevisionConflict
	require.ErrorAs(t, result.Results[0].Error, &conflict)
	require.False(t, result.Results[0].AuditEntryWritten)
	require.Equal(t, before, fsm.State.NextAuditSequenceID)
	require.Equal(t, beforeTimestamp, fsm.State.LastAppliedTimestamp)
	_, frozen := fsm.Registry.Idempotency.Get("policy-conflict")
	require.False(t, frozen)
}
