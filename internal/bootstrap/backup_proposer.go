package bootstrap

import (
	"context"
	"slices"

	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/infra/plan"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// backupProposer satisfies application/backup.Proposer by routing each
// BackupOrder / IncrementalBackupOrder TechnicalUpdate through
// proposeTechnical. This:
//   - Serialises the IndexTracker increment with the proposal under the
//     tracker mutex (via plan.Builder.Run), so a backup Start / Progress /
//     Complete / Fail cannot interleave with an admission proposal in a
//     way that hands the other proposal a stale PredictedIndex.
//   - Uses WaitContext on both the Raft acceptance future and the FSM
//     apply future, so a leadership loss after Raft accept does not
//     leave the orchestrator goroutine pinned forever — TerminalProposeTimeout
//     actually bounds the terminal hop, and a cancelled cleanup loop ctx
//     unblocks failStaleJob.
//
// Lives in bootstrap (not application/backup) because plan depends on
// state for ApplyResult, which would create an import cycle if the
// application layer imported plan directly.
type backupProposer struct {
	builder  *plan.Builder
	proposer plan.Proposer
	store    *dal.Store
}

func newBackupProposer(builder *plan.Builder, proposer plan.Proposer, store *dal.Store) *backupProposer {
	return &backupProposer{builder: builder, proposer: proposer, store: store}
}

// Propose pushes the proposal through proposeTechnical with empty Coverage
// per TU. The backup apply handlers (state.applyBackupOrder /
// applyIncrementalBackupOrder) do not read from the FSM cache — they
// only mutate BackupJobsState's in-memory map and write to Pebble — so
// the coverage_bits stay empty and the scope passed to the handler
// admits nothing.
func (b *backupProposer) Propose(ctx context.Context, cmd *raftcmdpb.Proposal) error {
	if slices.Contains(cmd.GetRequiredCapabilities(), uint32(capabilities.BackupDestinationAlias)) {
		policy, err := query.ReadClusterPolicy(b.store)
		if err != nil {
			return err
		}
		if !capabilities.FromPolicy(policy).Activations[capabilities.BackupDestinationAlias] {
			cmd.RequiredCapabilities = nil
		}
	}

	tus := cmd.GetBatch().GetTechnicalUpdates()
	operations := make([]plan.WriteOperation, 0, len(tus))

	for i := range tus {
		operations = append(operations, plan.WriteOperation{
			Coverage: nil, // backup apply does not read FSM cache
			Target:   &tus[i].CoverageBits,
		})
	}

	return proposeTechnical(ctx, b.builder, b.proposer, cmd, operations)
}
