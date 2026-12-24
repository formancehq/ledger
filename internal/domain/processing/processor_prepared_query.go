package processing

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/attrcode"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// PreparedQueryChange is the projected slot value and the previous audit state.
type PreparedQueryChange struct {
	Next           *commonpb.PreparedQuery
	PreviousFilter *commonpb.QueryFilter
	PreviousTarget commonpb.QueryTarget
}

// DecidePreparedQuery observes one slot and decides a create, update or delete.
func DecidePreparedQuery(journal *domain.PreparationReadJournal, key domain.PreparedQueryKey, create *commonpb.PreparedQuery, update *raftcmdpb.UpdatePreparedQueryOrder, load func() (commonpb.PreparedQueryReader, error)) (PreparedQueryChange, domain.Describable, error) {
	current, failure, err := domain.ReadCatalogPresence(journal, attrcode.PreparedQuery, key, load)
	if err != nil || failure != nil {
		return PreparedQueryChange{}, failure, err
	}
	if create != nil {
		if current != nil {
			return PreparedQueryChange{}, &domain.ErrPreparedQueryAlreadyExists{Ledger: key.LedgerName, Name: key.Name}, nil
		}

		return PreparedQueryChange{Next: create}, nil, nil
	}
	if current == nil {
		return PreparedQueryChange{}, &domain.ErrPreparedQueryNotFound{Ledger: key.LedgerName, Name: key.Name}, nil
	}
	if update == nil {
		return PreparedQueryChange{}, nil, nil
	}

	next, previous, failure := updatedPreparedQuery(current, update)

	return PreparedQueryChange{Next: next, PreviousFilter: previous, PreviousTarget: current.GetTarget()}, failure, nil
}

// Apply writes the decided slot through either the speculative or live store.
func (change PreparedQueryChange) Apply(key domain.PreparedQueryKey, journal *domain.PreparationReadJournal,
	put func(domain.PreparedQueryKey, *commonpb.PreparedQuery), remove func(domain.PreparedQueryKey) error,
) domain.Describable {
	if change.Next == nil {
		if failure := journal.AttributeCall(raftcmdpb.AttributeDelete, attrcode.PreparedQuery, key); failure != nil {
			return failure
		}
		if err := remove(key); err != nil {
			return domain.StoreFailure("deleting prepared query", err)
		}

		return nil
	}

	if failure := journal.AttributeCall(raftcmdpb.AttributePut, attrcode.PreparedQuery, key); failure != nil {
		return failure
	}
	put(key, change.Next)

	return nil
}

func (ctx *Context) applyPreparedQueryChange(key domain.PreparedQueryKey, change PreparedQueryChange) domain.Describable {
	store := ctx.Scope.PreparedQueries()

	return change.Apply(key, ctx.preparation.reads, store.Put, store.Delete)
}

func decidePreparedQuery(ctx *Context, key domain.PreparedQueryKey, create *commonpb.PreparedQuery, update *raftcmdpb.UpdatePreparedQueryOrder) (PreparedQueryChange, domain.Describable) {
	change, failure, err := DecidePreparedQuery(ctx.currentReadJournal(), key, create, update,
		func() (commonpb.PreparedQueryReader, error) { return ctx.Scope.PreparedQueries().Get(key) })
	if err != nil {
		return PreparedQueryChange{}, domain.StoreFailure("getting prepared query", err)
	}

	return change, failure
}

// updatedPreparedQuery evaluates the requested update and computes its new
// value. The caller still owns persistence and the audit log.
func updatedPreparedQuery(existing commonpb.PreparedQueryReader, order *raftcmdpb.UpdatePreparedQueryOrder) (*commonpb.PreparedQuery, *commonpb.QueryFilter, domain.Describable) {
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
	change, failure := decidePreparedQuery(ctx, key, q, nil)
	if failure != nil {
		return nil, failure
	}
	if failure := ctx.applyPreparedQueryChange(key, change); failure != nil {
		return nil, failure
	}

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
	change, failure := decidePreparedQuery(ctx, key, nil, order)
	if failure != nil {
		return nil, failure
	}
	if failure := ctx.applyPreparedQueryChange(key, change); failure != nil {
		return nil, failure
	}

	return &commonpb.LogPayload{
		Type: &commonpb.LogPayload_UpdatedPreparedQuery{
			UpdatedPreparedQuery: &commonpb.UpdatedPreparedQueryLog{
				Ledger:         ledger,
				Name:           key.Name,
				PreviousFilter: change.PreviousFilter,
				NewFilter:      order.GetFilter(),
				PreviousTarget: change.PreviousTarget.Enum(),
				NewTarget:      change.Next.GetTarget().Enum(),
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
	change, failure := decidePreparedQuery(ctx, key, nil, nil)
	if failure != nil {
		return nil, failure
	}
	if failure := ctx.applyPreparedQueryChange(key, change); failure != nil {
		return nil, failure
	}

	return &commonpb.LogPayload{
		Type: &commonpb.LogPayload_DeletedPreparedQuery{
			DeletedPreparedQuery: &commonpb.DeletedPreparedQueryLog{Ledger: ledger, Name: key.Name},
		},
	}, nil
}
