package processing

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/attrcode"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// ReadPreparedQueryTarget observes the key and checks whether the operation
// requires an existing query or a free slot.
func ReadPreparedQueryTarget(journal *domain.PreparationReadJournal, key domain.PreparedQueryKey, creating bool, load func() (commonpb.PreparedQueryReader, error)) (commonpb.PreparedQueryReader, domain.Describable, error) {
	query, failure, err := domain.ReadCatalogPresence(journal, attrcode.PreparedQuery, key, load)
	if err != nil || failure != nil {
		return nil, failure, err
	}
	if creating && query != nil {
		return nil, &domain.ErrPreparedQueryAlreadyExists{Ledger: key.LedgerName, Name: key.Name}, nil
	}
	if !creating && query == nil {
		return nil, &domain.ErrPreparedQueryNotFound{Ledger: key.LedgerName, Name: key.Name}, nil
	}

	return query, nil, nil
}

func lookupPreparedQuery(ctx *Context, key domain.PreparedQueryKey, creating bool) (commonpb.PreparedQueryReader, domain.Describable) {
	query, failure, err := ReadPreparedQueryTarget(ctx.currentReadJournal(), key, creating,
		func() (commonpb.PreparedQueryReader, error) { return ctx.Scope.PreparedQueries().Get(key) })
	if err != nil {
		return nil, domain.StoreFailure("getting prepared query", err)
	}

	return query, failure
}

// UpdatedPreparedQuery evaluates the requested update and computes its new
// value. The caller still owns persistence and the audit log.
func UpdatedPreparedQuery(existing commonpb.PreparedQueryReader, order *raftcmdpb.UpdatePreparedQueryOrder) (*commonpb.PreparedQuery, *commonpb.QueryFilter, domain.Describable) {
	target := order.GetTarget()
	if !domain.IsPreparedQueryExecutableTarget(target) {
		return nil, nil, domain.ErrPreparedQueryTargetUnsupported
	}
	if err := domain.ValidateFilterForTarget(order.GetFilter(), target); err != nil {
		return nil, nil, err
	}

	updated := existing.Mutate()
	previousFilter := updated.GetFilter()
	updated.Filter = order.GetFilter()
	updated.Target = target

	return updated, previousFilter, nil
}

func processCreatePreparedQuery(ledger string, order *raftcmdpb.CreatePreparedQueryOrder, ctx *Context) (*commonpb.LogPayload, domain.Describable) {
	s := ctx.Scope
	// Validate payload BEFORE loading the ledger. After moving `ledger` off
	// `PreparedQuery` onto the surrounding request (PR #522), a malformed
	// request with a valid top-level ledger but a nil/empty `query` would
	// otherwise reach PutPreparedQuery with an empty name and persist a
	// nameless entry. Validate at both layers: admission rejects for UX,
	// FSM rejects for audit trail / wire-replay determinism.
	q := order.GetQuery()
	if q == nil {
		return nil, domain.ErrPreparedQueryRequired
	}

	if err := domain.ValidatePreparedQueryName(q.GetName()); err != nil {
		return nil, err
	}

	// Mirror the admission gates on the FSM side (per the dual-layer rule
	// above): a non-executable target or a condition invalid on the target must
	// never be persisted, so a stored prepared query is always executable and
	// the audit trail stays deterministic on wire-replay.
	if !domain.IsPreparedQueryExecutableTarget(q.GetTarget()) {
		return nil, domain.ErrPreparedQueryTargetUnsupported
	}

	if err := domain.ValidateFilterForTarget(q.GetFilter(), q.GetTarget()); err != nil {
		return nil, err
	}

	if _, loadErr := loadLiveLedgerReader(ctx, ledger); loadErr != nil {
		return nil, loadErr
	}

	key := domain.PreparedQueryKey{LedgerName: ledger, Name: q.GetName()}
	if _, failure := lookupPreparedQuery(ctx, key, true); failure != nil {
		return nil, failure
	}
	s.PreparedQueries().Put(key, q)

	return &commonpb.LogPayload{
		Type: &commonpb.LogPayload_CreatedPreparedQuery{
			CreatedPreparedQuery: &commonpb.CreatedPreparedQueryLog{
				Ledger: ledger,
				Query:  q,
			},
		},
	}, nil
}

func processUpdatePreparedQuery(ledger string, order *raftcmdpb.UpdatePreparedQueryOrder, ctx *Context) (*commonpb.LogPayload, domain.Describable) {
	key := domain.PreparedQueryKey{LedgerName: ledger, Name: order.GetName()}
	if err := domain.ValidatePreparedQueryName(key.Name); err != nil {
		return nil, err
	}
	if _, failure := loadLiveLedgerReader(ctx, ledger); failure != nil {
		return nil, failure
	}
	existing, failure := lookupPreparedQuery(ctx, key, false)
	if failure != nil {
		return nil, failure
	}
	updated, previousFilter, failure := UpdatedPreparedQuery(existing, order)
	if failure != nil {
		return nil, failure
	}
	ctx.Scope.PreparedQueries().Put(domain.PreparedQueryKey{LedgerName: ledger, Name: updated.GetName()}, updated)

	return &commonpb.LogPayload{
		Type: &commonpb.LogPayload_UpdatedPreparedQuery{
			UpdatedPreparedQuery: &commonpb.UpdatedPreparedQueryLog{
				Ledger:         ledger,
				Name:           key.Name,
				PreviousFilter: previousFilter,
				NewFilter:      order.GetFilter(),
				PreviousTarget: existing.GetTarget().Enum(),
				NewTarget:      updated.GetTarget().Enum(),
			},
		},
	}, nil
}

func processDeletePreparedQuery(ledger string, order *raftcmdpb.DeletePreparedQueryOrder, ctx *Context) (*commonpb.LogPayload, domain.Describable) {
	key := domain.PreparedQueryKey{LedgerName: ledger, Name: order.GetName()}
	if err := domain.ValidatePreparedQueryName(key.Name); err != nil {
		return nil, err
	}
	if _, failure := loadLiveLedgerReader(ctx, ledger); failure != nil {
		return nil, failure
	}
	if _, failure := lookupPreparedQuery(ctx, key, false); failure != nil {
		return nil, failure
	}
	if err := ctx.Scope.PreparedQueries().Delete(key); err != nil {
		return nil, domain.StoreFailure("deleting prepared query", err)
	}

	return &commonpb.LogPayload{
		Type: &commonpb.LogPayload_DeletedPreparedQuery{
			DeletedPreparedQuery: &commonpb.DeletedPreparedQueryLog{Ledger: ledger, Name: key.Name},
		},
	}, nil
}
