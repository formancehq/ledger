package processing

import (
	"errors"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// orderPreparation holds the verified shape of one order's preparation journal
// and its read cursor. Its zero value carries no preparation evidence.
type orderPreparation struct {
	outcome        raftcmdpb.PreparationReadJournal_Outcome
	reads          *domain.PreparationReadJournal
	readLimit      *raftcmdpb.ExecutionPlanLimit
	failureHandled bool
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

// finish checks evidence before an order can succeed or yield an audited
// failure, including a failure the batch converts into a skip.
func (p orderPreparation) finish(failure domain.Describable) domain.Describable {
	if failure != nil {
		if _, audited := errors.AsType[domain.SerializableError](failure); !audited || p.failureHandled {
			return failure
		}
	}
	if invalid := p.complete(); invalid != nil {
		return invalid
	}

	return failure
}

// handledFailure records that the consumer reproduced a deferred failure or
// rejected the order at a check that takes precedence over its observations.
func (p *orderPreparation) handledFailure(failure domain.Describable) domain.Describable {
	p.failureHandled = true

	return failure
}

func (p orderPreparation) complete() domain.Describable {
	if failure := p.checkUnhandledPreparationFailure(); failure != nil {
		return failure
	}

	return p.reads.Complete()
}

// checkUnhandledPreparationFailure rejects unhandled preparation failure markers.
func (p orderPreparation) checkUnhandledPreparationFailure() domain.Describable {
	switch p.outcome {
	case raftcmdpb.PreparationReadJournal_VERIFY_PREPARATION_FAILURE:
		return &domain.ErrInvalidExecutionPlan{Reason_: "preparation failure requires verification"}
	case raftcmdpb.PreparationReadJournal_READ_LIMIT_EXCEEDED:
		return &domain.ErrInvalidExecutionPlan{Reason_: "unhandled preparation read limit"}
	}

	return nil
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
