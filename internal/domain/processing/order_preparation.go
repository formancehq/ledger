package processing

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/attrcode"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// orderPreparation holds the verified shape of one order's preparation journal
// and its read cursor. Its zero value carries no preparation evidence.
type orderPreparation struct {
	outcome   raftcmdpb.PreparationReadJournal_Outcome
	reads     *domain.PreparationReadJournal
	readLimit *raftcmdpb.ExecutionPlanLimit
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
		if len(journal.GetReads()) != 0 || journal.GetLimitExceeded() == nil {
			return orderPreparation{}, &domain.ErrInvalidExecutionPlan{Reason_: "invalid preparation read limit journal"}
		}
		preparation.readLimit = journal.GetLimitExceeded()
	default:
		return orderPreparation{}, &domain.ErrInvalidExecutionPlan{Reason_: "unknown preparation journal outcome"}
	}

	return preparation, nil
}

// verifyRevertTargetPresence checks the single observation for a target the
// handler has already loaded through the covered scope and found usable.
func (p orderPreparation) verifyRevertTargetPresence(key domain.TransactionKey, auditReplay bool) domain.Describable {
	if auditReplay {
		return nil
	}
	if p.outcome != raftcmdpb.PreparationReadJournal_READY {
		return &domain.ErrInvalidExecutionPlan{Reason_: "revert target verification requires a READY preparation journal"}
	}
	journal := p.reads
	if journal == nil {
		return &domain.ErrInvalidExecutionPlan{
			Reason_: "revert order carries no target preparation journal",
		}
	}

	// The guarded state read and metadata validation already succeeded.
	read, failure := journal.Begin(attrcode.Transaction, key)
	if failure != nil {
		return failure
	}
	// Revert preparation observes just the target. Validate the trace length
	// before a mismatch can become an audited same-batch rejection.
	if len(journal.Reads()) != 1 {
		return &domain.ErrInvalidExecutionPlan{Reason_: "revert preparation journal must contain exactly one target observation"}
	}
	if failure := read.Observe("", true); failure != nil {
		return failure
	}

	return journal.Complete()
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

// outputNeedsRetry reports whether an observed input change can explain
// an uncovered destination. With unchanged inputs, the coverage gate
// reports the incomplete plan.
func (p orderPreparation) outputNeedsRetry(s Scope, kind byte, key domain.AttributeKey, account domain.AccountKey) bool {
	return p.reads.CoveredInputChanged() &&
		(!s.IsCovered(kind, key) || !s.IsCovered(dal.SubAttrAccountIncarnation, account))
}

// prepareOrder decodes the evidence once. Audit replay carries only business intent.
func prepareOrder(order *raftcmdpb.Order, auditReplay bool) (orderPreparation, domain.Describable) {
	if auditReplay {
		return orderPreparation{}, nil
	}

	return decodeOrderPreparation(order.GetTechnical().GetPreparationReadJournal())
}
