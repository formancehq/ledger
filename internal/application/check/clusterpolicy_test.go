package check

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/commands"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func writeClusterPolicyRow(t *testing.T, store *dal.Store, policy *commonpb.ClusterPolicy) {
	t.Helper()

	batch := store.OpenWriteSession()
	require.NoError(t, batch.SetProto([]byte{dal.ZoneClusterRetained, dal.SubGlobClusterPolicy}, policy))
	require.NoError(t, batch.Commit())
}

// applyFSMClusterPolicy commits policy through the native control payload.
func applyFSMClusterPolicy(t *testing.T, machine *state.Machine, store *dal.Store, index uint64, policy *commonpb.ClusterPolicy) {
	t.Helper()

	proposal := &raftcmdpb.Proposal{
		Id:             index,
		Date:           &commonpb.Timestamp{Data: 1700000000 + index},
		CallerSnapshot: commands.SystemCallerSnapshot(commands.ComponentClusterPolicy),
		ExecutionPlan:  &raftcmdpb.ExecutionPlan{},
		Payload: &raftcmdpb.Proposal_SetClusterPolicy{
			SetClusterPolicy: &raftcmdpb.SetClusterPolicyProposal{Policy: policy},
		},
	}
	data, err := proto.Marshal(proposal)
	require.NoError(t, err)
	result, err := machine.ApplyEntries(context.Background(), store, &raftpb.Entry{
		Index: new(index),
		Term:  proto.Uint64(1),
		Type:  new(raftpb.EntryNormal),
		Data:  data,
	})
	require.NoError(t, err)
	require.NoError(t, result.Results[0].Error)
	require.True(t, result.Results[0].AuditEntryWritten)
}

func nextFSMPolicy(machine *state.Machine) *commonpb.ClusterPolicy {
	policy := machine.State.ClusterPolicy.CloneVT()
	policy.Revision++

	return policy
}

func clusterPolicyFindings(findings []*servicepb.CheckStoreError) []*servicepb.CheckStoreError {
	var out []*servicepb.CheckStoreError
	for _, finding := range findings {
		switch finding.GetErrorType() {
		case servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_CLUSTER_POLICY_MISMATCH,
			servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_CLUSTER_POLICY_VERIFICATION_INCOMPLETE:
			out = append(out, finding)
		}
	}

	return out
}

func TestCheckClusterPolicyRowMatchesAudit(t *testing.T) {
	t.Parallel()
	machine, store, attrs := newFSMMachine(t)
	first := nextFSMPolicy(machine)
	applyFSMClusterPolicy(t, machine, store, machine.State.LastAppliedIndex+1, first)
	applyFSMProposal(t, machine, store, attrs, machine.State.LastAppliedIndex+1, fsmCreateLedgerOrder())
	second := nextFSMPolicy(machine)
	second.QueryCheckpointLimit++
	applyFSMClusterPolicy(t, machine, store, machine.State.LastAppliedIndex+1, second)
	require.NoError(t, store.Flush())
	require.Empty(t, runFSMCheck(t, store, attrs))

	// The row must be the last audited policy, not an earlier one.
	writeClusterPolicyRow(t, store, first)
	findings := clusterPolicyFindings(runFSMCheck(t, store, attrs))
	require.Len(t, findings, 1)
	require.Contains(t, findings[0].GetMessage(), "differs from audited revision")

	batch := store.OpenWriteSession()
	require.NoError(t, batch.DeleteKey([]byte{dal.ZoneClusterRetained, dal.SubGlobClusterPolicy}))
	require.NoError(t, batch.Commit())
	findings = clusterPolicyFindings(runFSMCheck(t, store, attrs))
	require.Len(t, findings, 1)
	require.Contains(t, findings[0].GetMessage(), "stored cluster policy is missing")
}

func TestCheckClusterPolicyRowWithoutAudit(t *testing.T) {
	t.Parallel()
	store := createTestStore(t)
	writeClusterPolicyRow(t, store, &commonpb.ClusterPolicy{Revision: 3, QueryCheckpointLimit: 5})
	_, _, attrs := newFSMMachine(t)
	findings := runFSMCheck(t, store, attrs)
	require.Len(t, findings, 1)
	require.Equal(t, servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_CLUSTER_POLICY_MISMATCH, findings[0].GetErrorType())
	require.Contains(t, findings[0].GetMessage(), "has no audit entry")
}

// The FSM freezes expires_at from its in-memory policy. A policy the chain
// never recorded yields an expiry the checker cannot derive.
func TestCheckClusterPolicyIdempotencyTTL(t *testing.T) {
	t.Parallel()
	machine, store, attrs := newFSMMachine(t)
	policy := nextFSMPolicy(machine)
	policy.IdempotencyTtlMicros = 1000
	applyFSMClusterPolicy(t, machine, store, machine.State.LastAppliedIndex+1, policy)
	keyed := func(key string) func(*raftcmdpb.Proposal) {
		return func(p *raftcmdpb.Proposal) { p.Idempotency = &commonpb.Idempotency{Key: key} }
	}
	applyFSMProposalWith(t, machine, store, attrs, machine.State.LastAppliedIndex+1, keyed("create"), fsmCreateLedgerOrder())
	require.NoError(t, store.Flush())
	require.Empty(t, runFSMCheck(t, store, attrs))

	unaudited := machine.State.ClusterPolicy.CloneVT()
	unaudited.IdempotencyTtlMicros = 2000
	machine.State.UpdateClusterPolicy(unaudited)
	applyFSMProposalWith(t, machine, store, attrs, machine.State.LastAppliedIndex+1, keyed("metadata"),
		fsmSaveMetadataOrder("t-13:001", "k", "v"))
	require.NoError(t, store.Flush())
	findings := clusterPolicyFindings(runFSMCheck(t, store, attrs))
	require.Len(t, findings, 1)
	require.Contains(t, findings[0].GetMessage(), "policy TTL 1000µs")
}

func TestCheckClusterPolicyCitedMetadataLimit(t *testing.T) {
	t.Parallel()
	machine, store, attrs := newFSMMachine(t)
	applyFSMClusterPolicy(t, machine, store, machine.State.LastAppliedIndex+1, nextFSMPolicy(machine))
	applyFSMProposal(t, machine, store, attrs, machine.State.LastAppliedIndex+1, fsmCreateLedgerOrder())
	oversized := strings.Repeat("x", int(domain.DefaultMetadataMaxValueBytes)+1)
	result := applyFSMProposalResult(t, machine, store, attrs, machine.State.LastAppliedIndex+1,
		fsmSaveMetadataOrder("t-13:001", "large", oversized))
	require.Error(t, result.Results[0].Error)
	require.True(t, result.Results[0].AuditEntryWritten)
	require.NoError(t, store.Flush())
	require.Empty(t, runFSMCheck(t, store, attrs))

	unaudited := machine.State.ClusterPolicy.CloneVT()
	unaudited.MetadataMaxValueBytes = domain.DefaultMetadataMaxValueBytes / 2
	machine.State.UpdateClusterPolicy(unaudited)
	result = applyFSMProposalResult(t, machine, store, attrs, machine.State.LastAppliedIndex+1,
		fsmSaveMetadataOrder("t-13:002", "large", oversized))
	require.True(t, result.Results[0].AuditEntryWritten)
	require.NoError(t, store.Flush())
	findings := clusterPolicyFindings(runFSMCheck(t, store, attrs))
	require.Len(t, findings, 1)
	require.Contains(t, findings[0].GetMessage(), "rejection cites value limit")
}
