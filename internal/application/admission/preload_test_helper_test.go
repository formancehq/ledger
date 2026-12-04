package admission

import (
	"context"

	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/infra/plan"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// extractPreloadNeeds keeps coverage-only fixtures focused on their read needs.
func (a *Admission) extractPreloadNeeds(_ context.Context, orders []*raftcmdpb.Order, overlay *bulkOverlay, incarnationWrites bool) (*plan.Coverage, []*plan.Coverage, error) {
	prepared := &preparedBatchOrders{orders: orders}
	var active []uint32
	if incarnationWrites {
		active = []uint32{uint32(capabilities.AccountIncarnationWritesV1)}
	}
	a.collectPreloadNeeds(prepared, overlay, active)

	return prepared.needs, prepared.perOrder, nil
}
