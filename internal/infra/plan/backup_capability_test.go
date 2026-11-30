package plan

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func TestBuilderPreservesPreparedBackupStartCapability(t *testing.T) {
	t.Parallel()
	builder := newSubmitTestBuilder(t, nil)
	start := func() *raftcmdpb.Proposal {
		return &raftcmdpb.Proposal{Id: 1, TechnicalUpdates: []*raftcmdpb.TechnicalUpdate{{
			Kind: &raftcmdpb.TechnicalUpdate_BackupOrder{BackupOrder: &raftcmdpb.BackupOrder{
				Op: &raftcmdpb.BackupOrder_Start{Start: &raftcmdpb.BackupOrderStart{JobId: 1}},
			}},
		}}}
	}
	command := start()
	require.NoError(t, capabilities.SelectForPolicy(command, &commonpb.ClusterPolicy{}))
	before, err := builder.prepareProposal(command)
	require.NoError(t, err)
	require.Empty(t, before.RequiredCapabilities())

	policy := &commonpb.ClusterPolicy{
		CapabilityActivations: []*commonpb.CapabilityActivation{{Id: uint32(capabilities.BackupDestinationAlias), Active: true}},
	}
	require.NoError(t, capabilities.SelectForPolicy(command, policy))

	after, err := builder.prepareProposal(command)
	require.NoError(t, err)
	require.Empty(t, before.RequiredCapabilities(), "an already serialized proposal retains its pre-activation marker")
	require.Equal(t, []capabilities.CapabilityID{capabilities.BackupDestinationAlias}, after.RequiredCapabilities())
}
