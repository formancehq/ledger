package state

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
)

func TestUnifiedClusterConfigActivationFencesLegacyAndSurvivesRestart(t *testing.T) {
	t.Parallel()
	machine, store, _ := newTestMachine(t)
	batch := store.OpenWriteSession()
	require.NoError(t, SaveClusterPolicy(batch, machine.State.ClusterPolicy))
	require.NoError(t, batch.Commit())

	index := uint64(0)
	apply := func(p *raftcmdpb.Proposal) error {
		t.Helper()
		index++
		p.Id = index
		result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, index, p))
		require.NoError(t, err)
		require.False(t, result.Results[0].AuditEntryWritten)

		return result.Results[0].Error
	}
	legacy := func(threshold uint64) *raftcmdpb.Proposal {
		return &raftcmdpb.Proposal{Payload: &raftcmdpb.Proposal_Batch{Batch: &raftcmdpb.ExecutionBatch{
			TechnicalUpdates: []*raftcmdpb.TechnicalUpdate{{Kind: &raftcmdpb.TechnicalUpdate_ClusterConfig{
				ClusterConfig: &commonpb.ClusterConfig{RotationThreshold: threshold},
			}}},
		}}}
	}
	activate := func() *raftcmdpb.Proposal {
		return &raftcmdpb.Proposal{Payload: &raftcmdpb.Proposal_CapabilityActivation{
			CapabilityActivation: &commonpb.CapabilityActivation{Id: uint32(capabilities.UnifiedClusterConfig), Active: true},
		}}
	}
	require.ErrorContains(t, apply(activate()), "requires a committed legacy config")
	require.Empty(t, machine.State.ClusterPolicy.GetCapabilityActivations())
	require.NoError(t, apply(legacy(1000)))
	require.NoError(t, apply(activate()))
	require.Equal(t, uint64(1), machine.State.ClusterPolicy.GetRevision(), "activation must not consume a configuration revision")
	require.Equal(t, uint64(1000), machine.State.ClusterPolicy.GetRotationThreshold())

	// A legacy proposal admitted before activation can be ordered after it.
	require.NoError(t, apply(legacy(2000)))
	require.Equal(t, uint64(1000), machine.State.LastClusterConfig.GetRotationThreshold())

	desired := machine.State.ClusterPolicy.CloneVT()
	desired.Revision++
	desired.RotationThreshold = 500
	desired.CapabilityActivations = nil
	control := func(policy *commonpb.ClusterPolicy) *raftcmdpb.Proposal {
		return &raftcmdpb.Proposal{Payload: &raftcmdpb.Proposal_SetClusterPolicy{
			SetClusterPolicy: &raftcmdpb.SetClusterPolicyProposal{Policy: policy, ConfigurationOnly: true},
		}, RequiredCapabilities: []uint32{uint32(capabilities.UnifiedClusterConfig)}}
	}
	require.NoError(t, apply(control(desired)))
	require.Equal(t, uint64(500), machine.State.LastClusterConfig.GetRotationThreshold())
	require.Equal(t, uint64(500), machine.Registry.Cache.GenerationThreshold())

	stale := desired.CloneVT()
	stale.Revision = 1
	stale.RotationThreshold = 1000
	require.ErrorContains(t, apply(control(stale)), "stale")
	missing := desired.CloneVT()
	missing.Revision++
	missing.SetTechnicalConfig(nil)
	require.ErrorContains(t, apply(control(missing)), "unified cluster configuration is required")
	machine = recoverMachineOnStore(t, store)
	require.Equal(t, uint64(2), machine.State.ClusterPolicy.GetRevision())
	require.Equal(t, uint64(500), machine.State.ClusterPolicy.GetRotationThreshold())
	require.Equal(t, uint64(500), machine.State.LastClusterConfig.GetRotationThreshold())
	stored, err := query.ReadClusterPolicy(store)
	require.NoError(t, err)
	require.True(t, stored.EqualVT(machine.State.ClusterPolicy))
	checkpoint, err := store.CreateSnapshot()
	require.NoError(t, err)
	require.NoError(t, store.RestoreCheckpoint(checkpoint))
	machine = recoverMachineOnStore(t, store)
	require.Equal(t, uint64(500), machine.State.ClusterPolicy.GetRotationThreshold())
	require.Equal(t, uint64(500), machine.State.LastClusterConfig.GetRotationThreshold())

	// A damaged derived row must not replace the healthy in-memory authority
	// during boot or follower checkpoint recovery.
	batch = store.OpenWriteSession()
	require.NoError(t, saveClusterState(batch, &commonpb.PersistedClusterState{
		Config: &commonpb.ClusterConfig{RotationThreshold: 1000}, CacheEpoch: machine.Registry.Cache.Epoch(),
	}))
	require.NoError(t, batch.Commit())
	require.ErrorContains(t, NewRecovery(machine, store).RecoverState(), "policy and derived cluster state disagree")
	require.Equal(t, uint64(500), machine.State.ClusterPolicy.GetRotationThreshold())
}
