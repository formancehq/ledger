package admission

import (
	"time"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/plan"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// ledgerPreparation projects the prerequisites that can change within a
// batch. Apply decides existence, mode and log allocation from current state.
type ledgerPreparation struct {
	ledgers    map[string]domain.LedgerPrerequisite
	boundaries map[string]bool
}

func (p *ledgerPreparation) prepare(view *preparationView, order *raftcmdpb.Order, budget *domain.PreparationReadBudget, needs *plan.Coverage) error {
	ledger := order.GetLedgerScoped()
	if ledger == nil || ledger.GetMirrorIngest() != nil {
		return nil
	}
	name := ledger.GetLedger()
	key := domain.LedgerKey{Name: name}
	needs.Add(dal.SubAttrLedger, key.Bytes())
	if p.ledgers == nil {
		p.ledgers = make(map[string]domain.LedgerPrerequisite)
		p.boundaries = make(map[string]bool)
	}

	state, known := p.ledgers[name]
	if !known {
		handle, err := view.snapshot()
		if err != nil {
			return preparationReadFailure(err)
		}
		start := view.measurements.start()
		info, err := view.admission.attrs.Ledger.Get(handle, key.Bytes())
		if view.measurements != nil {
			view.measurements.ledgerStorage += time.Since(start)
		}
		if err != nil {
			return preparationReadFailure(err)
		}
		state = domain.LedgerPrerequisiteFrom(info.AsReader())
		p.ledgers[name] = state
	}

	journal := budget.NewJournal()
	if failure := state.Observe(&journal, name); failure != nil {
		return failure
	}
	switch payload := ledger.GetPayload().(type) {
	case *raftcmdpb.LedgerScopedOrder_Apply:
		// Still declare the boundary identity when the observed ledger was
		// deleted. A current live ledger can reach this already covered read.
		needs.Add(dal.SubAttrBoundary, key.Bytes())
		present, known := p.boundaries[name]
		if !known {
			handle, err := view.snapshot()
			if err != nil {
				return preparationReadFailure(err)
			}
			start := view.measurements.start()
			value, err := view.admission.attrs.Boundary.Get(handle, key.Bytes())
			if view.measurements != nil {
				view.measurements.ledgerStorage += time.Since(start)
			}
			if err != nil {
				return preparationReadFailure(err)
			}
			present = value != nil
			p.boundaries[name] = present
		}
		if failure := domain.ObserveBoundaryPresence(&journal, name, present); failure != nil {
			return failure
		}
	case *raftcmdpb.LedgerScopedOrder_CreateLedger:
		if state.AllowCreate(name) == nil {
			p.ledgers[name] = domain.LedgerPrerequisite{Present: true, Mode: payload.CreateLedger.GetMode()}
			p.boundaries[name] = true
		}
	case *raftcmdpb.LedgerScopedOrder_DeleteLedger:
		state.Deleted = true
		p.ledgers[name] = state
		p.boundaries[name] = false
	case *raftcmdpb.LedgerScopedOrder_PromoteLedger:
		if state.AllowPromote(name) == nil {
			state.Mode = commonpb.LedgerMode_LEDGER_MODE_NORMAL
			p.ledgers[name] = state
		}
	}

	recordPreparationReads(order, journal.Reads(), raftcmdpb.PreparationReadJournal_READY)

	return nil
}
