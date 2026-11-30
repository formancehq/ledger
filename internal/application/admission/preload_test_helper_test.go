package admission

import (
	"context"

	"github.com/formancehq/ledger/v3/internal/infra/plan"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// extractPreloadNeeds keeps coverage-only fixtures focused on their read needs.
func (a *Admission) extractPreloadNeeds(_ context.Context, orders []*raftcmdpb.Order, overlay *bulkOverlay) (*plan.Coverage, []*plan.Coverage, error) {
	prepared := &preparedBatchOrders{orders: orders}
	a.collectPreloadNeeds(prepared, overlay, false)

	return prepared.needs, prepared.perOrder, nil
}
