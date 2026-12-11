package state

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// A fresh store has no committed policy, so recovery leaves the revision-0
// default; a persisted policy is recovered verbatim into FSMState.
func TestRecoverState_ClusterPolicyRoundtrip(t *testing.T) {
	t.Parallel()

	// Deliberately the un-seeded harness: this test is about what recovery
	// itself produces, so the machine must be genuinely fresh.
	machine, store, _ := newTestMachineWithThreshold(t, 1000)

	require.NotNil(t, machine.State.ClusterPolicy)
	require.Equal(t, uint64(0), machine.State.ClusterPolicy.GetRevision(),
		"a fresh store recovers the revision-0 default (no policy committed)")

	policy := &commonpb.ClusterPolicy{Revision: 4, IdempotencyTtlMicros: 5000, QueryCheckpointLimit: 12}
	batch := store.OpenWriteSession()
	require.NoError(t, SaveClusterPolicy(batch, policy))
	require.NoError(t, batch.Commit())

	require.NoError(t, NewRecovery(machine, store).RecoverState())

	require.True(t, policy.EqualVT(machine.State.ClusterPolicy),
		"the persisted policy must be recovered verbatim into FSMState")
}

func TestCommittedCapabilityStatePublishedAfterBatchCommit(t *testing.T) {
	t.Parallel()
	machine, store, _ := newTestMachineWithThreshold(t, 1000)
	require.NoError(t, NewRecovery(machine, store).RecoverState())
	require.Empty(t, machine.CommittedCapabilityState().GetActivations())

	activation := &commonpb.CapabilityActivation{Id: 7, Active: true}
	proposal := &raftcmdpb.Proposal{Id: 1, Payload: &raftcmdpb.Proposal_CapabilityActivation{
		CapabilityActivation: activation,
	}}
	prepared, err := machine.PrepareEntries(t.Context(), store, makeEntry(t, 1, proposal))
	require.NoError(t, err)
	defer prepared.Close()
	require.NoError(t, prepared.Result.Results[0].Error)
	require.Equal(t, activation.GetId(), machine.State.CapabilityState.GetActivations()[0].GetId())
	require.Empty(t, machine.CommittedCapabilityState().GetActivations(),
		"admission must not see an activation staged by PrepareEntries")

	require.NoError(t, machine.CommitPreparedBatch(t.Context(), prepared))
	clone := machine.CommittedCapabilityState()
	require.True(t, activation.EqualVT(clone.GetActivations()[0]))
	clone.Activations[0].Id = 99
	require.True(t, activation.EqualVT(machine.CommittedCapabilityState().GetActivations()[0]),
		"mutating a copy must not change the published capability state")
}

func TestRecoverStatePublishesRecoveredState(t *testing.T) {
	t.Parallel()

	machine, store, _ := newTestMachineWithThreshold(t, 1000)
	policy := &commonpb.ClusterPolicy{
		Revision: 4,
	}
	capabilityState := &commonpb.CapabilityState{Activations: []*commonpb.CapabilityActivation{{Id: 17, Active: true}}}
	batch := store.OpenWriteSession()
	require.NoError(t, SaveClusterPolicy(batch, policy))
	require.NoError(t, SaveCapabilityState(batch, capabilityState))
	require.NoError(t, batch.Commit())

	var recovered *FSMState
	recovery := NewRecovery(machine, store, WithStateRecovered(func(state *FSMState) error {
		recovered = state

		return nil
	}))
	require.NoError(t, recovery.RecoverState())
	require.NotNil(t, recovered)
	require.True(t, policy.EqualVT(recovered.ClusterPolicy))
	require.True(t, capabilityState.EqualVT(recovered.CapabilityState))
	require.True(t, capabilityState.EqualVT(machine.CommittedCapabilityState()))
}

// NewFSMState seeds a non-nil revision-0 default so the apply path and the
// readiness gate can read the policy before any is committed.
func TestNewFSMState_ClusterPolicyDefault(t *testing.T) {
	t.Parallel()

	s := NewFSMState("test-cluster")
	require.NotNil(t, s.ClusterPolicy)
	require.Equal(t, uint64(0), s.ClusterPolicy.GetRevision())
}
