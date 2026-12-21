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
	outcome         raftcmdpb.PreparationReadJournal_Outcome
	reads           *domain.PreparationReadJournal
	readLimit       *raftcmdpb.ExecutionPlanLimit
	expectedOutputs domain.PreparedExecutionOutputs
	failureHandled  bool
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
	if len(journal.GetExpectedOutputs()) != 0 && preparation.outcome != raftcmdpb.PreparationReadJournal_PRELOAD_UNAVAILABLE &&
		preparation.outcome != raftcmdpb.PreparationReadJournal_READY {
		return orderPreparation{}, &domain.ErrInvalidExecutionPlan{Reason_: "only a VM execution journal can carry expected outputs"}
	}
	switch preparation.outcome {
	case raftcmdpb.PreparationReadJournal_READY:
		preparation.expectedOutputs = journal.GetExpectedOutputs()
		if !preparation.expectedOutputs.IsCanonical() {
			return orderPreparation{}, &domain.ErrInvalidExecutionPlan{Reason_: "invalid expected output fingerprints"}
		}
		preparation.reads = domain.VerifyPreparationReadsStrictly(journal.GetReads())
	case raftcmdpb.PreparationReadJournal_REPLAN:
		preparation.reads = domain.VerifyPreparationPrefix(journal.GetReads())
	case raftcmdpb.PreparationReadJournal_PRELOAD_UNAVAILABLE:
		if failure := validatePreparationGap(journal); failure != nil {
			return orderPreparation{}, failure
		}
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

func (p orderPreparation) replans() bool {
	return p.outcome == raftcmdpb.PreparationReadJournal_REPLAN
}

// deferredFailure runs after the transaction reference check, which can still
// produce a definitive rejection or a skip for an incompletely prepared order.
func (p orderPreparation) deferredFailure() domain.Describable {
	if p.outcome == raftcmdpb.PreparationReadJournal_PRELOAD_UNAVAILABLE {
		return domain.ErrPreloadUnavailable
	}
	if p.readLimit != nil {
		return domain.ExecutionPlanLimitVerdict(p.readLimit)
	}

	return nil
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
	if failure := p.checkUnconsumedExecutionEvidence(); failure != nil {
		return failure
	}

	return p.reads.Complete()
}

// checkUnconsumedExecutionEvidence checks for evidence that cannot be accepted
// without covered execution. It also rejects unhandled failure markers.
func (p orderPreparation) checkUnconsumedExecutionEvidence() domain.Describable {
	switch p.outcome {
	case raftcmdpb.PreparationReadJournal_REPLAN:
		return &domain.ErrInvalidExecutionPlan{Reason_: "preparation failure requires re-planning"}
	case raftcmdpb.PreparationReadJournal_READ_LIMIT_EXCEEDED:
		return &domain.ErrInvalidExecutionPlan{Reason_: "unhandled preparation read limit"}
	}

	if len(p.expectedOutputs) != 0 && !p.reads.HasCoveredReads() {
		return &domain.ErrInvalidExecutionPlan{Reason_: "expected outputs require covered execution reads"}
	}

	return nil
}

// An expected output must still reach the scope gate so a missing declaration
// surfaces as a violation. Only an unplanned, uncovered output can need a replan.
func (p orderPreparation) isNewUncoveredOutput(s Scope, kind byte, key domain.AttributeKey, account domain.AccountKey) bool {
	return (!s.IsCovered(kind, key) || !s.IsCovered(dal.SubAttrAccountIncarnation, account)) && !p.expectedOutputs.Contains(kind, key)
}

// preparationGapVerdict rejects a gap before any scoped reads. An order
// eligible to skip on its reference reaches that check first.
func preparationGapVerdict(order *raftcmdpb.Order, journal *raftcmdpb.PreparationReadJournal) domain.Describable {
	if failure := validatePreparationGap(journal); failure != nil {
		return failure
	}
	if !skipsOnReferenceConflict(order) {
		return domain.ErrPreloadUnavailable
	}

	return nil
}

func validatePreparationGap(journal *raftcmdpb.PreparationReadJournal) domain.Describable {
	if len(journal.GetReads()) != 0 {
		return &domain.ErrInvalidExecutionPlan{Reason_: "preload-unavailable journal carries preparation reads"}
	}
	if len(journal.GetExpectedOutputs()) != 0 {
		return &domain.ErrInvalidExecutionPlan{Reason_: "preload-unavailable journal carries expected outputs"}
	}

	return nil
}
