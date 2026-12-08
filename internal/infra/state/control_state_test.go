package state

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
)

func TestControlStateRevisionAndRecovery(t *testing.T) {
	t.Parallel()
	machine, store, _ := newTestMachine(t)
	index := uint64(0)
	apply := func(policy *commonpb.ClusterPolicy) error {
		t.Helper()
		index++
		proposal := &raftcmdpb.Proposal{Id: index, Payload: &raftcmdpb.Proposal_SetClusterPolicy{
			SetClusterPolicy: &raftcmdpb.SetClusterPolicyProposal{Policy: policy, ConfigurationOnly: true},
		}}
		result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, index, proposal))
		require.NoError(t, err)
		require.False(t, result.Results[0].AuditEntryWritten)

		return result.Results[0].Error
	}
	configuration := machine.State.ClusterPolicy.CloneVT()
	configuration.Revision++
	configuration.QueryCheckpointLimit = 42
	require.NoError(t, apply(configuration))
	require.NoError(t, apply(configuration.CloneVT()))
	conflict := configuration.CloneVT()
	conflict.QueryCheckpointLimit++
	var revisionConflict *domain.ErrClusterPolicyRevisionConflict
	require.ErrorAs(t, apply(conflict), &revisionConflict)
	configuration.Revision++
	configuration.QueryCheckpointLimit++
	require.NoError(t, apply(configuration))
	stored, err := query.ReadClusterPolicy(store)
	require.NoError(t, err)
	require.True(t, configuration.EqualVT(stored))
	machine = recoverMachineOnStore(t, store)
	require.True(t, stored.EqualVT(machine.State.ClusterPolicy))
}
