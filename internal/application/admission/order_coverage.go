package admission

import (
	"fmt"

	"github.com/antithesishq/antithesis-sdk-go/assert"

	"github.com/formancehq/ledger/v3/internal/application/coverage"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/infra/plan"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// addVolumeNeed adds a (account, asset, color) volume key to the preload
// needs. The empty color is the uncolored bucket; colored postings must
// request their own bucket so the FSM doesn't error.
//
// Since EN-1378 a declared-but-absent volume key resolves to a `Declare`
// plan (pure coverage, no FSM-side cache mutation); the FSM-side
// `Scope.GetVolume` returns `domain.ErrNotFound` and callers treat it
// as a fresh zero balance (see `processing.readVolumeOrZero`). A
// `*state.ErrCoverageMiss` (admission contract violation — need never
// declared) stays distinct and propagates verbatim through
// `domain.StoreFailure`, so the audit chain records `COVERAGE_MISS`
// rather than a storage fault (EN-1379).
func addVolumeNeed(p *plan.Coverage, ledgerName, account, asset, color string) {
	coverage.AddVolumeNeed(p, ledgerName, account, asset, color)
}

// addAccountMetadataNeed covers the metadata row and the account lifetime.
// A metadata-only write can open a normal account without touching a volume.
func addAccountMetadataNeed(p *plan.Coverage, ledgerName, account, key string) {
	coverage.AddAccountMetadataNeed(p, ledgerName, account, key)
}

// addTransactionTargetNeeds preloads the TransactionState entry for a
// TargetTransaction so the FSM can read it from cache.
func addTransactionTargetNeeds(p *plan.Coverage, ledgerName string, txID uint64) {
	coverage.AddTransactionTargetNeed(p, ledgerName, txID)
}

// extractLedgerScopedNeeds populates the preload Coverage for a ledger-scoped
// order. The ledger lives once on the wrapper; every payload variant reads it
// from there instead of carrying its own field.
func extractLedgerScopedNeeds(p *plan.Coverage, ls *raftcmdpb.LedgerScopedOrder) {
	ledgerName := ls.GetLedger()
	ledgerKey := domain.LedgerKey{Name: ledgerName}

	ledgerBytes := ledgerKey.Bytes()

	switch payload := ls.GetPayload().(type) {
	case *raftcmdpb.LedgerScopedOrder_DeleteLedger:
		// processDeleteLedger deletes the Boundary through the gated
		// Scope (Scope.Boundaries().Delete with the command-envelope key),
		// so this SubAttrBoundary declaration is consumed on the gated
		// path and the coverage gate IS enforced on the cascade
		// (invariants #6 and #9). The delete flushes at Merge to
		// KeyStore.Tombstone, which still
		// lazy-fabricates a Gen0 tombstone from Gen1's tag if a concurrent
		// write raced with the rotation.
		p.Add(dal.SubAttrBoundary, ledgerBytes)
	case *raftcmdpb.LedgerScopedOrder_MirrorIngest:
		p.Add(dal.SubAttrLedger, ledgerBytes)
		p.Add(dal.SubAttrBoundary, ledgerBytes)
		coverage.AddMirrorIngestNeeds(p, ledgerName, payload.MirrorIngest)
	case *raftcmdpb.LedgerScopedOrder_CreateLedger,
		*raftcmdpb.LedgerScopedOrder_PromoteLedger,
		*raftcmdpb.LedgerScopedOrder_CreatePreparedQuery,
		*raftcmdpb.LedgerScopedOrder_UpdatePreparedQuery,
		*raftcmdpb.LedgerScopedOrder_DeletePreparedQuery,
		*raftcmdpb.LedgerScopedOrder_SaveNumscript:
		// These keys are collected when the ordered preparation reads them.
	case *raftcmdpb.LedgerScopedOrder_SaveLedgerMetadata:
		for key := range payload.SaveLedgerMetadata.GetMetadata() {
			p.Add(dal.SubAttrLedgerMetadata, domain.LedgerMetadataKey{LedgerName: ledgerName, Key: key}.Bytes())
		}
	case *raftcmdpb.LedgerScopedOrder_DeleteLedgerMetadata:
		// Delete's apply calls KeyStore.Tombstone.
		// Declare coverage (invariant #6 / #9); Tombstone lazy-
		// fabricates a Gen0 tombstone from Gen1's tag if a concurrent
		// Save + rotation raced with admission.
		p.Add(dal.SubAttrLedgerMetadata, domain.LedgerMetadataKey{LedgerName: ledgerName, Key: payload.DeleteLedgerMetadata.GetKey()}.Bytes())
	case *raftcmdpb.LedgerScopedOrder_Apply:

		switch applyData := payload.Apply.GetData().(type) {
		case *raftcmdpb.LedgerApplyOrder_CreateTransaction, *raftcmdpb.LedgerApplyOrder_ExecuteNumscript:
			intent, _ := domain.ExecutionIntentFor(payload.Apply)
			if intent.Reference != "" {
				p.Add(dal.SubAttrReference, domain.TransactionReferenceKey{LedgerName: ledgerName, Reference: intent.Reference}.Bytes())
			}
			// Caller-supplied metadata needs previous values for index replay.
			for account, metadata := range intent.AccountMetadata {
				for key := range metadata.GetValues() {
					addAccountMetadataNeed(p, ledgerName, account, key)
				}
			}
			// Script-driven volume needs are discovered during preparation.
			if intent.Source() == domain.ExecutionPostings {
				coverage.AddPostingNeeds(p, ledgerName, intent.Postings)
			}

		case *raftcmdpb.LedgerApplyOrder_RevertTransaction:
			// The ordered preparation pass declares target and volume reads
			// after checking for an already-reverted skip.

		case *raftcmdpb.LedgerApplyOrder_AddMetadata:
			if target, ok := applyData.AddMetadata.GetTarget().GetTarget().(*commonpb.Target_Account); ok {
				for key := range applyData.AddMetadata.GetMetadata() {
					addAccountMetadataNeed(p, ledgerName, target.Account.GetAddr(), key)
				}
			}

			if tx, ok := applyData.AddMetadata.GetTarget().GetTarget().(*commonpb.Target_TransactionId); ok {
				addTransactionTargetNeeds(p, ledgerName, tx.TransactionId)
			}

		case *raftcmdpb.LedgerApplyOrder_DeleteMetadata:
			if target, ok := applyData.DeleteMetadata.GetTarget().GetTarget().(*commonpb.Target_Account); ok {
				// Account-metadata Delete's apply routes through
				// KeyStore.Tombstone. Declare
				// coverage (invariant #6 / #9); Tombstone lazy-
				// fabricates a Gen0 tombstone from Gen1's tag if a
				// concurrent Save + rotation raced with admission.
				addAccountMetadataNeed(p, ledgerName, target.Account.GetAddr(), applyData.DeleteMetadata.GetKey())
			}

			if tx, ok := applyData.DeleteMetadata.GetTarget().GetTarget().(*commonpb.Target_TransactionId); ok {
				// Transaction metadata lives inside the transaction state
				// (a TransactionState.Metadata map, not a separate cache
				// attribute), so strict-tombstone does not apply.
				addTransactionTargetNeeds(p, ledgerName, tx.TransactionId)
			}

		case *raftcmdpb.LedgerApplyOrder_DropIndex:
			// processDropIndex calls DeleteIndex unconditionally.
			// indexes.Remove → w.Delete → KeyStore.Tombstone.
			// Declare coverage; Tombstone lazy-fabricates a Gen0
			// tombstone from Gen1's tag across a
			// CreateIndex→DropIndex race.
			p.Add(dal.SubAttrIndex, domain.IndexKey{
				LedgerName: ledgerName,
				Canonical:  indexes.Canonical(applyData.DropIndex.GetId()),
			}.Bytes())

		case *raftcmdpb.LedgerApplyOrder_CreateIndex,
			*raftcmdpb.LedgerApplyOrder_SetMetadataFieldType,
			*raftcmdpb.LedgerApplyOrder_RemoveMetadataFieldType:
			// The catalog read also covers a replacement or cascade delete.
		}
	default:
		// Loud failure for an unmapped ledger-scoped payload. The processor
		// dispatch's matching default catches the case where no handler
		// exists; this branch catches the more dangerous asymmetry: a new
		// payload variant *with* a handler whose preload-needs case is
		// missing. Per invariant 6 the FSM apply path would then read a key
		// that was never seeded, which under invariant 7 must surface
		// loudly rather than degrade to a silent cache miss (a no-op that
		// desyncs nodes).
		assert.Unreachable("admission: unmapped LedgerScopedOrder payload in extractLedgerScopedNeeds — add a needs case", map[string]any{
			"payload_type": fmt.Sprintf("%T", ls.GetPayload()),
			"ledger":       ledgerName,
		})
	}
}

// extractSystemScopedNeeds populates the preload Coverage for a system-scoped
// order. Sink and bucket index orders contribute preload keys; every other
// variant is enumerated as an explicit no-op so adding a new payload
// without a matching case here trips the loud default — matching the
// invariant-7 contract that an unmapped wrapper variant must fail loudly
// rather than degrade to a silent cache miss at apply time.
func extractSystemScopedNeeds(p *plan.Coverage, ss *raftcmdpb.SystemScopedOrder) {
	switch payload := ss.GetPayload().(type) {
	case *raftcmdpb.SystemScopedOrder_DropBucketIndex:
		p.Add(dal.SubAttrIndex, indexes.KeyFor("", payload.DropBucketIndex.GetId()).Bytes())
	case *raftcmdpb.SystemScopedOrder_CreateBucketIndex,
		*raftcmdpb.SystemScopedOrder_AddEventsSink,
		*raftcmdpb.SystemScopedOrder_RemoveEventsSink:
		// The typed catalog read declares coverage for the row and any write.

	// Explicit no-op cases: every other system-scoped variant intentionally
	// touches no cache attribute. Listed individually (not lumped into
	// default) so the compiler/test layer flags new variants — see default
	// below.
	case *raftcmdpb.SystemScopedOrder_RegisterSigningKey,
		*raftcmdpb.SystemScopedOrder_RevokeSigningKey,
		*raftcmdpb.SystemScopedOrder_SetSigningConfig,
		*raftcmdpb.SystemScopedOrder_SetMaintenanceMode,
		*raftcmdpb.SystemScopedOrder_CreateQueryCheckpoint,
		*raftcmdpb.SystemScopedOrder_DeleteQueryCheckpoint,
		*raftcmdpb.SystemScopedOrder_SetQueryCheckpointSchedule,
		*raftcmdpb.SystemScopedOrder_DeleteQueryCheckpointSchedule:
		// Nothing to preload; payload identifier silenced via underscore
		// — the case exists purely so the default catches genuinely new
		// variants.
		_ = payload

	default:
		assert.Unreachable("admission: unmapped SystemScopedOrder payload in extractSystemScopedNeeds — add an explicit case (preload or no-op)", map[string]any{
			"payload_type": fmt.Sprintf("%T", ss.GetPayload()),
		})
	}
}

// collectPreloadNeeds records the coverage derived from each order payload.
func (a *Admission) collectPreloadNeeds(prepared *preparedBatchOrders) {
	orders := prepared.orders
	perOrder := make([]*plan.Coverage, len(orders))

	for orderIdx, order := range orders {
		p := plan.NewCoverage()

		switch orderType := order.GetType().(type) {
		case *raftcmdpb.Order_LedgerScoped:
			extractLedgerScopedNeeds(p, orderType.LedgerScoped)
		case *raftcmdpb.Order_SystemScoped:
			extractSystemScopedNeeds(p, orderType.SystemScoped)
		}

		perOrder[orderIdx] = p
	}

	prepared.perOrder = perOrder
}

func aggregateOrderCoverage(perOrder []*plan.Coverage) *plan.Coverage {
	aggregate := plan.NewCoverage()
	for _, coverage := range perOrder {
		aggregate.Merge(coverage)
	}

	return aggregate
}
