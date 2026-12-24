package admission

import (
	"context"

	"github.com/formancehq/ledger/v3/internal/infra/plan"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// extractPreloadNeeds keeps coverage-only fixtures focused on their read needs.
func (a *Admission) extractPreloadNeeds(_ context.Context, orders []*raftcmdpb.Order, _ *numscriptLibraryOverlay) (*plan.Coverage, []*plan.Coverage, error) {
	prepared := &preparedBatchOrders{orders: orders}
	a.collectPreloadNeeds(prepared)

	return aggregateOrderCoverage(prepared.perOrder), prepared.perOrder, nil
}

// resolveScriptsAndEnrichNeeds lets tests that inspect coverage before and
// after preparation reuse the same aggregate variable.
func (a *Admission) resolveScriptsAndEnrichNeeds(_ context.Context, orders []*raftcmdpb.Order, overlay *numscriptLibraryOverlay, aggregate *plan.Coverage, perOrder []*plan.Coverage, hasIdempotencyKey bool) error {
	err := a.prepareOrderEffects(orders, overlay, perOrder, hasIdempotencyKey, nil, false)
	*aggregate = *aggregateOrderCoverage(perOrder)

	return err
}
