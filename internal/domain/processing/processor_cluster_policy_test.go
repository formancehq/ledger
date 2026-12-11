package processing

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func TestProcessSetClusterPolicy_HigherRevisionApplies(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mockStore := NewMockScope(ctrl)
	processor, err := NewRequestProcessor(nil, 0)
	require.NoError(t, err)

	newPolicy := withMetadataLimits(&commonpb.ClusterPolicy{Revision: 3, IdempotencyTtlMicros: 1000, QueryCheckpointLimit: 5})
	mockStore.EXPECT().GetClusterPolicy().Return(&commonpb.ClusterPolicy{Revision: 2, QueryCheckpointLimit: 1})
	mockStore.EXPECT().SetClusterPolicy(newPolicy)

	require.NoError(t, processor.ProcessClusterPolicy(&raftcmdpb.SetClusterPolicyProposal{Policy: newPolicy}, mockFactory(mockStore)))
}

// Same revision + identical payload is an idempotent no-op: no log, no write.
func TestProcessSetClusterPolicy_SameRevisionSamePayloadNoOp(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mockStore := NewMockScope(ctrl)
	processor, err := NewRequestProcessor(nil, 0)
	require.NoError(t, err)

	applied := withMetadataLimits(&commonpb.ClusterPolicy{Revision: 4, IdempotencyTtlMicros: 2000, QueryCheckpointLimit: 7})
	mockStore.EXPECT().GetClusterPolicy().Return(applied)

	require.NoError(t, processor.ProcessClusterPolicy(&raftcmdpb.SetClusterPolicyProposal{Policy: applied.CloneVT()}, mockFactory(mockStore)))
}

// Same revision + different payload is a contract violation, rejected loudly.
func TestProcessSetClusterPolicy_SameRevisionDifferentPayloadConflict(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mockStore := NewMockScope(ctrl)
	processor, err := NewRequestProcessor(nil, 0)
	require.NoError(t, err)

	mockStore.EXPECT().GetClusterPolicy().Return(&commonpb.ClusterPolicy{Revision: 4, QueryCheckpointLimit: 1})

	procErr := processor.ProcessClusterPolicy(&raftcmdpb.SetClusterPolicyProposal{Policy: withMetadataLimits(&commonpb.ClusterPolicy{Revision: 4, QueryCheckpointLimit: 2})}, mockFactory(mockStore))

	var conflict *domain.ErrClusterPolicyRevisionConflict
	require.ErrorAs(t, procErr, &conflict)
	require.Equal(t, uint64(4), conflict.Revision)
}

// A lower revision is stale: a newer policy already won.
func TestProcessSetClusterPolicy_LowerRevisionStale(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mockStore := NewMockScope(ctrl)
	processor, err := NewRequestProcessor(nil, 0)
	require.NoError(t, err)

	mockStore.EXPECT().GetClusterPolicy().Return(&commonpb.ClusterPolicy{Revision: 5, QueryCheckpointLimit: 1})

	procErr := processor.ProcessClusterPolicy(&raftcmdpb.SetClusterPolicyProposal{Policy: withMetadataLimits(&commonpb.ClusterPolicy{Revision: 3, QueryCheckpointLimit: 1})}, mockFactory(mockStore))

	var stale *domain.ErrStaleClusterPolicy
	require.ErrorAs(t, procErr, &stale)
	require.Equal(t, uint64(3), stale.ProposedRevision)
	require.Equal(t, uint64(5), stale.AppliedRevision)
}

// Structural validation runs before the revision check, so it needs no applied
// policy: a missing policy, a zero revision, and a zero limit each reject.
func TestProcessSetClusterPolicy_StructuralValidation(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		policy *commonpb.ClusterPolicy
	}{
		{"missing policy", nil},
		{"zero revision", &commonpb.ClusterPolicy{Revision: 0, QueryCheckpointLimit: 1}},
		{"zero limit", &commonpb.ClusterPolicy{Revision: 1, QueryCheckpointLimit: 0}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctrl := gomock.NewController(t)
			mockStore := NewMockScope(ctrl)
			processor, err := NewRequestProcessor(nil, 0)
			require.NoError(t, err)

			procErr := processor.ProcessClusterPolicy(&raftcmdpb.SetClusterPolicyProposal{Policy: tc.policy}, mockFactory(mockStore))

			var invalid *domain.ErrClusterPolicyInvalid
			require.ErrorAs(t, procErr, &invalid)
		})
	}
}
