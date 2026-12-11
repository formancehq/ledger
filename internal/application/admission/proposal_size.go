package admission

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/plan"
	"github.com/formancehq/ledger/v3/internal/infra/transport"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// Leave room for the predicted index appended by the runner, the Raft
// entry and append message, and the gRPC request's protobuf envelope.
const maxRaftProposalBytes = transport.GRPCMaxMsgSize - 1024

// sizeProposalForTransport omits the idempotency preload when the complete
// proposal is over budget. The FSM already holds retained outcomes in its
// idempotency bridge, which is rebuilt before replay on restart or snapshot
// restore. Apply still checks the key and hash at the proposal's index and
// handles expiration, eviction and conflicts in Raft order.
func sizeProposalForTransport(cmd *raftcmdpb.Proposal, limit int) int {
	size := cmd.SizeVT()
	executionPlan := cmd.GetExecutionPlan()
	if size <= limit || len(executionPlan.GetIdempotencyKeys()) == 0 {
		return size
	}

	executionPlan.IdempotencyKeys = nil
	if executionPlan.SizeVT() == 0 {
		cmd.ExecutionPlan = nil
	}

	return cmd.SizeVT()
}

// validateProposalSize runs after coverage bits are assigned but before Raft
// submission. The limit is passed explicitly so callers can use the transport
// ceiling minus framing overhead and tests can exercise its boundary without allocating a large body.
func validateProposalSize(size, limit int) error {
	if size > limit {
		return &domain.ErrProposalTooLarge{Size: size, Limit: limit}
	}

	return nil
}

// buildSizeLimitedReplay prepares a keyed batch for one Raft-ordered lookup
// after the full command failed the size check. Keep its original business
// intent for the FSM's hash and conflict audit. Without a retained outcome the
// existing marker on the first order stops execution before any handler runs.
func (a *Admission) buildSizeLimitedReplay(cmd *raftcmdpb.Proposal, tooLarge *domain.ErrProposalTooLarge) (*plan.BuildResult, error) {
	orders := cmd.GetBatch().GetOrders()
	cmd.ExecutionPlan = nil
	for _, order := range orders {
		order.Technical = nil
	}
	orderTechnical(orders[0]).PreloadUnavailable = true
	if cmd.SizeVT() > tooLarge.Limit {
		return nil, tooLarge
	}

	build, err := a.builder.Build(plan.NewCoverage(), nil)
	if err != nil {
		build.ReleaseLoaders()

		return nil, err
	}

	return build, nil
}
