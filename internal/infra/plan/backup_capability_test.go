package plan

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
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
	before, err := builder.prepareProposal(command)
	require.NoError(t, err)
	require.Empty(t, before.RequiredCapabilities())

	command.RequiredCapabilities = []uint32{uint32(capabilities.BackupDestinationAlias)}

	after, err := builder.prepareProposal(command)
	require.NoError(t, err)
	require.Empty(t, before.RequiredCapabilities(), "an already serialized proposal retains its pre-activation marker")
	require.Equal(t, []capabilities.CapabilityID{capabilities.BackupDestinationAlias}, after.RequiredCapabilities())
}
