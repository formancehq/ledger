package processing

import (
	"slices"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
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
}

func decodeOrderPreparation(order *raftcmdpb.Order, auditReplay bool) (orderPreparation, domain.Describable) {
	var preparation orderPreparation
	journal := order.GetTechnical().GetPreparationReadJournal()
	if journal == nil || auditReplay {
		return preparation, nil
	}

	apply := order.GetLedgerScoped().GetApply()
	create := apply.GetCreateTransaction()
	execute := apply.GetExecuteNumscript()
	scripted := create.GetNumscriptReference() != nil ||
		(len(create.GetPostings()) == 0 && create.GetScript().GetPlain() != "") ||
		execute.GetNumscriptReference() != nil || execute.GetScript().GetPlain() != ""
	preparation.outcome = journal.GetOutcome()
	if journal.GetLimitExceeded() != nil && preparation.outcome != raftcmdpb.PreparationReadJournal_READ_LIMIT_EXCEEDED {
		return orderPreparation{}, &domain.ErrInvalidExecutionPlan{Reason_: "preparation journal carries an unexpected read limit"}
	}
	if len(journal.GetExpectedOutputs()) != 0 && preparation.outcome != raftcmdpb.PreparationReadJournal_EXECUTION_READY &&
		preparation.outcome != raftcmdpb.PreparationReadJournal_PRELOAD_UNAVAILABLE {
		return orderPreparation{}, &domain.ErrInvalidExecutionPlan{Reason_: "only a VM execution journal can carry expected outputs"}
	}
	switch preparation.outcome {
	case raftcmdpb.PreparationReadJournal_READY:
		if scripted || apply.GetRevertTransaction() != nil {
			preparation.reads = domain.VerifyPreparationReadsStrictly(journal.GetReads())
		} else if len(journal.GetReads()) != 0 {
			return orderPreparation{}, &domain.ErrInvalidExecutionPlan{Reason_: "direct order carries unexpected preparation reads"}
		}
	case raftcmdpb.PreparationReadJournal_EXECUTION_READY:
		if !scripted {
			return orderPreparation{}, &domain.ErrInvalidExecutionPlan{Reason_: "only scripted orders can carry a VM execution journal"}
		}
		preparation.expectedOutputs = journal.GetExpectedOutputs()
		if !preparation.expectedOutputs.IsCanonical() {
			return orderPreparation{}, &domain.ErrInvalidExecutionPlan{Reason_: "invalid expected output fingerprints"}
		}
		preparation.reads = domain.VerifyPreparationReadsStrictly(journal.GetReads())
	case raftcmdpb.PreparationReadJournal_REPLAN:
		if !scripted {
			return orderPreparation{}, &domain.ErrInvalidExecutionPlan{Reason_: "only scripted orders can request re-planning"}
		}
		preparation.reads = domain.VerifyPreparationPrefix(journal.GetReads())
	case raftcmdpb.PreparationReadJournal_PRELOAD_UNAVAILABLE:
		if failure := preparationGapVerdict(order, journal); failure != nil {
			return orderPreparation{}, failure
		}
	case raftcmdpb.PreparationReadJournal_READ_LIMIT_EXCEEDED:
		if !scripted || len(journal.GetReads()) != 0 || journal.GetLimitExceeded() == nil {
			return orderPreparation{}, &domain.ErrInvalidExecutionPlan{Reason_: "invalid preparation read limit journal"}
		}
		preparation.readLimit = journal.GetLimitExceeded()
	default:
		return orderPreparation{}, &domain.ErrInvalidExecutionPlan{Reason_: "unknown preparation journal outcome"}
	}

	return preparation, nil
}

func (p orderPreparation) verifiesExecution() bool {
	return p.outcome == raftcmdpb.PreparationReadJournal_EXECUTION_READY
}

func (p orderPreparation) replans() bool {
	return p.outcome == raftcmdpb.PreparationReadJournal_REPLAN
}

// deferredFailure stops a handler after its covered skip check and before
// it uses preparation evidence or stages business writes.
func (p orderPreparation) deferredFailure() domain.Describable {
	if p.outcome == raftcmdpb.PreparationReadJournal_PRELOAD_UNAVAILABLE {
		return domain.ErrPreloadUnavailable
	}
	if p.readLimit != nil {
		return domain.ExecutionPlanLimitVerdict(p.readLimit)
	}

	return nil
}

// An expected output must still reach the scope gate so a missing declaration
// surfaces as a violation. Only an unplanned, uncovered output can need a replan.
func (p orderPreparation) isNewUncoveredOutput(s Scope, kind byte, key domain.AttributeKey, account domain.AccountKey) bool {
	return (!s.IsCovered(kind, key) || !s.IsCovered(dal.SubAttrAccountIncarnation, account)) && !p.expectedOutputs.Contains(kind, key)
}

// preparationGapVerdict rejects a gap before acquiring a scope unless the
// handler can check an opted-in skip using its static coverage.
func preparationGapVerdict(order *raftcmdpb.Order, journal *raftcmdpb.PreparationReadJournal) domain.Describable {
	if len(journal.GetReads()) != 0 {
		return &domain.ErrInvalidExecutionPlan{Reason_: "preload-unavailable journal carries preparation reads"}
	}
	if len(journal.GetExpectedOutputs()) != 0 {
		return &domain.ErrInvalidExecutionPlan{Reason_: "preload-unavailable journal carries expected outputs"}
	}
	if !canCheckSkipBeforePreparation(order) {
		return domain.ErrPreloadUnavailable
	}

	return nil
}

// canCheckSkipBeforePreparation lists the handlers that can decide a skip
// using only static coverage. Each calls deferredFailure before taking its
// success path. Admission can forward these gaps when skip prediction or
// later preparation fails.
func canCheckSkipBeforePreparation(order *raftcmdpb.Order) bool {
	apply := order.GetLedgerScoped().GetApply()

	var reason commonpb.ErrorReason
	switch data := apply.GetData().(type) {
	case *raftcmdpb.LedgerApplyOrder_CreateTransaction:
		if data.CreateTransaction.GetReference() == "" {
			return false
		}
		reason = commonpb.ErrorReason_ERROR_REASON_TRANSACTION_REFERENCE_CONFLICT
	case *raftcmdpb.LedgerApplyOrder_ExecuteNumscript:
		if data.ExecuteNumscript.GetReference() == "" {
			return false
		}
		reason = commonpb.ErrorReason_ERROR_REASON_TRANSACTION_REFERENCE_CONFLICT
	case *raftcmdpb.LedgerApplyOrder_RevertTransaction:
		reason = commonpb.ErrorReason_ERROR_REASON_TRANSACTION_ALREADY_REVERTED
	case *raftcmdpb.LedgerApplyOrder_DeleteMetadata:
		if data.DeleteMetadata.GetTarget().GetAccount() == nil {
			return false
		}
		reason = commonpb.ErrorReason_ERROR_REASON_METADATA_NOT_FOUND
	default:
		return false
	}

	return slices.Contains(apply.GetSkippableReasons(), reason)
}
