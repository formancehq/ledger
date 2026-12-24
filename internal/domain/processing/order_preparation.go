package processing

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/attrcode"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// orderPreparation holds the verified shape of one order's preparation journal
// and its read cursor. Its zero value carries no preparation evidence.
type orderPreparation struct {
	outcome            raftcmdpb.PreparationReadJournal_Outcome
	reads              *domain.PreparationReadJournal
	readLimit          *raftcmdpb.ExecutionPlanLimit
	attributeCallLimit bool
}

// decodeOrderPreparation validates the journal envelope. Consumers choose
// how to verify its observations when they reach the relevant read.
func decodeOrderPreparation(journal *raftcmdpb.PreparationReadJournal) (orderPreparation, domain.Describable) {
	var preparation orderPreparation
	if journal == nil {
		return preparation, nil
	}

	preparation.outcome = journal.GetOutcome()
	if journal.GetLimitExceeded() != nil && preparation.outcome != raftcmdpb.PreparationReadJournal_READ_LIMIT_EXCEEDED {
		return orderPreparation{}, &domain.ErrInvalidExecutionPlan{Reason_: "preparation journal carries an unexpected read limit"}
	}
	switch preparation.outcome {
	case raftcmdpb.PreparationReadJournal_READY:
		preparation.reads = domain.VerifyPreparationReadsStrictly(journal.GetReads())
	case raftcmdpb.PreparationReadJournal_VERIFY_PREPARATION_FAILURE:
		preparation.reads = domain.VerifyPreparationPrefix(journal.GetReads())
	case raftcmdpb.PreparationReadJournal_READ_LIMIT_EXCEEDED:
		if journal.GetLimitExceeded() == nil {
			return orderPreparation{}, &domain.ErrInvalidExecutionPlan{Reason_: "invalid preparation read limit journal"}
		}
		preparation.readLimit = journal.GetLimitExceeded()
		preparation.reads = domain.VerifyPreparationReadsStrictly(journal.GetReads())
		switch preparation.readLimit.GetUnit() {
		case domain.PreparationCallsPerOrder, domain.PreparationCallsPerBatch:
			preparation.attributeCallLimit = true
			preparation.reads.SetAttributeCallLimit(domain.ExecutionPlanLimitVerdict(preparation.readLimit))
		}
	default:
		return orderPreparation{}, &domain.ErrInvalidExecutionPlan{Reason_: "unknown preparation journal outcome"}
	}

	return preparation, nil
}

// requireSingleReadyRead validates the journal shape for a single prepared
// attribute read. The interceptor checks the key and projected value.
func (p orderPreparation) requireSingleReadyRead() domain.Describable {
	if p.outcome != raftcmdpb.PreparationReadJournal_READY {
		return &domain.ErrInvalidExecutionPlan{Reason_: "single observation verification requires a READY preparation journal"}
	}
	if p.reads == nil {
		return &domain.ErrInvalidExecutionPlan{Reason_: "missing preparation journal"}
	}
	if len(p.reads.RemainingReads()) > 1 {
		return &domain.ErrInvalidExecutionPlan{Reason_: "preparation journal must contain exactly one observation"}
	}

	return nil
}

// requireRevertTargetRead distinguishes the original single observation
// from an observation followed by an access trace. The cursor verifies the
// trace when execution reaches it.
func (p orderPreparation) requireRevertTargetRead() domain.Describable {
	remaining := p.reads.RemainingReads()
	if len(remaining) > 1 {
		if _, _, call := raftcmdpb.DecodeAttributeCall(remaining[1]); !call {
			return &domain.ErrInvalidExecutionPlan{Reason_: "revert target observation followed by an invalid access trace"}
		}
	}
	if len(remaining) > 0 && (p.outcome == raftcmdpb.PreparationReadJournal_READY ||
		p.outcome == raftcmdpb.PreparationReadJournal_VERIFY_PREPARATION_FAILURE || p.attributeCallLimit) {
		return nil
	}

	return p.requireSingleReadyRead()
}

func (p orderPreparation) complete() domain.Describable {
	switch p.outcome {
	case raftcmdpb.PreparationReadJournal_VERIFY_PREPARATION_FAILURE:
		return &domain.ErrInvalidExecutionPlan{Reason_: "preparation failure requires verification"}
	case raftcmdpb.PreparationReadJournal_READ_LIMIT_EXCEEDED:
		return &domain.ErrInvalidExecutionPlan{Reason_: "unhandled preparation read limit"}
	}

	return p.reads.Complete()
}

// prepareOrder decodes the evidence once. Audit replay carries only business intent.
func prepareOrder(order *raftcmdpb.Order, auditReplay bool) (orderPreparation, domain.Describable) {
	if auditReplay {
		return orderPreparation{}, nil
	}

	return decodeOrderPreparation(order.GetTechnical().GetPreparationReadJournal())
}

// ledgerPrerequisites returns the common cursor when it is positioned at
// the optional ledger prefix.
func (ctx *Context) ledgerPrerequisites(ledger string) *domain.PreparationReadJournal {
	journal := ctx.preparation.reads
	if journal.NextReadIs(attrcode.Ledger, domain.LedgerKey{Name: ledger}) {
		return journal
	}

	return nil
}

// currentReadJournal verifies the lookup identity and lets the handler use
// current state for its business verdict. Cached attributes still pass coverage.
func (ctx *Context) currentReadJournal() *domain.PreparationReadJournal {
	journal := ctx.preparation.reads
	if journal != nil {
		journal.VerifyCoveredReads(nil)
	}

	return journal
}
