package query_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestReadSeparateControlStateIntegrity(t *testing.T) {
	t.Parallel()
	for _, testCase := range []struct {
		name         string
		policy       *commonpb.ClusterPolicy
		capabilities *commonpb.CapabilityState
		wantError    string
	}{
		{name: "valid", policy: &commonpb.ClusterPolicy{Revision: 7}, capabilities: &commonpb.CapabilityState{Activations: []*commonpb.CapabilityActivation{{Id: 1, Active: true}}}},
		{name: "missing capabilities", policy: &commonpb.ClusterPolicy{Revision: 7}, wantError: "missing capability state"},
		{name: "duplicate activation", policy: &commonpb.ClusterPolicy{Revision: 7}, capabilities: &commonpb.CapabilityState{Activations: []*commonpb.CapabilityActivation{{Id: 1}, {Id: 1}}}, wantError: "invalid persisted capability identity"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			store := newTestStore(t)
			batch := store.OpenWriteSession()
			require.NoError(t, batch.SetProto([]byte{dal.ZoneClusterPersistent, dal.SubGlobPersistedConfig}, &commonpb.PersistedConfig{StorageSchemaVersion: dal.CurrentStorageSchemaVersion}))
			if testCase.policy != nil {
				require.NoError(t, batch.SetProto([]byte{dal.ZoneClusterRetained, dal.SubGlobClusterPolicy}, testCase.policy))
			}
			if testCase.capabilities != nil {
				require.NoError(t, batch.SetProto([]byte{dal.ZoneClusterRetained, dal.SubGlobCapabilityState}, testCase.capabilities))
			}
			require.NoError(t, batch.Commit())
			policy, err := query.ReadClusterPolicy(store)
			require.NoError(t, err)
			require.True(t, testCase.policy.EqualVT(policy))
			capabilityState, err := query.ReadCapabilityState(store)
			if testCase.wantError != "" {
				require.ErrorContains(t, err, testCase.wantError)

				return
			}
			require.NoError(t, err)
			require.True(t, testCase.capabilities.EqualVT(capabilityState))
		})
	}
}

func TestReadLastAppliedIndex(t *testing.T) {
	t.Parallel()
	s := newTestStore(t)

	// Initial value should be 0
	lastIndex, err := query.ReadLastAppliedIndex(s)
	require.NoError(t, err)
	require.Equal(t, uint64(0), lastIndex)

	// Create batch with index 5
	batch := s.OpenWriteSession()
	require.NoError(t, state.SaveLedger(batch, "test", &commonpb.LedgerInfo{
		Name: "test",
	}))
	require.NoError(t, state.SetAppliedIndex(batch, 5))
	require.NoError(t, batch.Commit())

	// Verify last applied index updated
	lastIndex, err = query.ReadLastAppliedIndex(s)
	require.NoError(t, err)
	require.Equal(t, uint64(5), lastIndex)

	// Create another batch with index 10
	batch = s.OpenWriteSession()
	require.NoError(t, state.SaveLedger(batch, "test2", &commonpb.LedgerInfo{
		Name: "test2",
	}))
	require.NoError(t, state.SetAppliedIndex(batch, 10))
	require.NoError(t, batch.Commit())

	lastIndex, err = query.ReadLastAppliedIndex(s)
	require.NoError(t, err)
	require.Equal(t, uint64(10), lastIndex)
}
