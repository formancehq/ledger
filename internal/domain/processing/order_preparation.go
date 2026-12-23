package processing

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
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

// verifySingleObservation checks a journal containing one observation of an
// attribute already loaded through the covered scope.
func (p orderPreparation) verifySingleObservation(code byte, key domain.AttributeKey, value string, present bool, auditReplay bool) domain.Describable {
	if auditReplay {
		return nil
	}
	if p.outcome != raftcmdpb.PreparationReadJournal_READY {
		return &domain.ErrInvalidExecutionPlan{Reason_: "single observation verification requires a READY preparation journal"}
	}
	journal := p.reads
	if journal == nil {
		return &domain.ErrInvalidExecutionPlan{Reason_: "missing preparation journal"}
	}

	if len(journal.Reads()) > 1 {
		return &domain.ErrInvalidExecutionPlan{Reason_: "preparation journal must contain exactly one observation"}
	}
	_, failure, _ := domain.ReadPreparationAttribute(journal, code, key,
		func() (string, error) { return value, nil },
		func(value string) (string, bool) { return value, present })
	if failure != nil {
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

// prepareOrder decodes the evidence once. Audit replay carries only business intent.
func prepareOrder(order *raftcmdpb.Order, auditReplay bool) (orderPreparation, domain.Describable) {
	if auditReplay {
		return orderPreparation{}, nil
	}

	return decodeOrderPreparation(order.GetTechnical().GetPreparationReadJournal())
}
