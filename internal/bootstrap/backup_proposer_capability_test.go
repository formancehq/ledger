package bootstrap

import (
	"context"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/infra/node"
	"github.com/formancehq/ledger/v3/internal/infra/plan"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/commands"
	"github.com/formancehq/ledger/v3/internal/pkg/futures"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

type backupCapabilityCapture struct {
	declarations [][]uint32
}

func (c *backupCapabilityCapture) Propose(_ context.Context, proposal *node.Proposal) (*futures.Future[state.ApplyResult], error) {
	wire := new(raftcmdpb.Proposal)
	if err := wire.UnmarshalVT(proposal.Data()); err != nil {
		return nil, err
	}
	c.declarations = append(c.declarations, slices.Clone(wire.GetRequiredCapabilities()))
	proposal.Resolve(nil, nil)
	future := futures.New[state.ApplyResult]()
	future.Resolve(state.ApplyResult{}, nil)

	return future, nil
}

func TestBackupProposerSelectsCapabilityFromCommittedPolicy(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	c, err := cache.New(1000, noop.Meter{})
	require.NoError(t, err)
	builder := plan.NewBuilder(node.NewIndexTracker(1), c, attributes.New(), store, nil, logging.Testing(), 0)
	capture := &backupCapabilityCapture{}
	producer := newBackupProposer(builder, capture, store)
	start := func() *raftcmdpb.Proposal {
		cmd := commands.NewTechnicalCommand()
		cmd.RequiredCapabilities = []uint32{uint32(capabilities.BackupDestinationAlias)}
		cmd.GetBatch().TechnicalUpdates = []*raftcmdpb.TechnicalUpdate{{
			Kind: &raftcmdpb.TechnicalUpdate_BackupOrder{BackupOrder: &raftcmdpb.BackupOrder{
				Op: &raftcmdpb.BackupOrder_Start{Start: &raftcmdpb.BackupOrderStart{JobId: 1}},
			}},
		}}

		return cmd
	}

	require.NoError(t, producer.Propose(t.Context(), start()))
	require.Equal(t, [][]uint32{nil}, capture.declarations)

	batch := store.OpenWriteSession()
	require.NoError(t, batch.SetProto([]byte{dal.ZoneGlobal, dal.SubGlobClusterPolicy}, &commonpb.ClusterPolicy{}))
	require.NoError(t, batch.SetProto([]byte{dal.ZoneGlobal, dal.SubGlobCapabilityState}, &commonpb.CapabilityState{
		Activations: []*commonpb.CapabilityActivation{
			{Id: uint32(capabilities.StrictAccountTypes), Active: true},
			{Id: uint32(capabilities.BackupDestinationAlias), Active: true},
		},
	}))
	require.NoError(t, batch.Commit())

	require.NoError(t, producer.Propose(t.Context(), start()))
	require.Equal(t, []uint32{uint32(capabilities.BackupDestinationAlias)}, capture.declarations[1])

	terminal := commands.NewTechnicalCommand()
	terminal.GetBatch().TechnicalUpdates = []*raftcmdpb.TechnicalUpdate{{
		Kind: &raftcmdpb.TechnicalUpdate_BackupOrder{BackupOrder: &raftcmdpb.BackupOrder{
			Op: &raftcmdpb.BackupOrder_Fail{Fail: &raftcmdpb.BackupOrderFail{JobId: 1}},
		}},
	}}
	require.NoError(t, producer.Propose(t.Context(), terminal))
	require.Empty(t, capture.declarations[2])
}
