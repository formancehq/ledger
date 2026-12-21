package processing

import (
	"errors"
	"fmt"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// processApply is the orchestrator for ledger-scoped apply variants. It
// populates ctx.Boundaries and ctx.LedgerInfo before dispatching to apply-
// child handlers so children receive everything through a single uniform
// Context.
func processApply(ledger string, apply *raftcmdpb.LedgerApplyOrder, ctx *Context) (*commonpb.LogPayload, domain.Describable) {
	s := ctx.Scope

	// Check deletion status before boundaries: MarkLedgerForCleanup removes
	// boundaries on delete, so loadBoundaries would surface ErrLedgerNotFound
	// even though the ledger is just deleted.
	ledgerInfoReader, infoErr := s.Ledgers().Get(domain.LedgerKey{Name: ledger})
	if infoErr != nil && !errors.Is(infoErr, domain.ErrNotFound) {
		return nil, domain.StoreFailure("loading ledger", infoErr)
	}

	infoOk := infoErr == nil
	if infoOk && ledgerInfoReader.GetDeletedAt() != nil {
		return nil, ledgerApplyPrerequisiteFailure(apply, &ctx.preparation, &domain.ErrLedgerDeleted{Name: ledger})
	}

	boundariesReader, loadErr := loadBoundaries(s, ledger)
	if loadErr != nil {
		return nil, ledgerApplyPrerequisiteFailure(apply, &ctx.preparation, loadErr)
	}

	boundaries := boundariesReader.Mutate()

	// Block writes on mirror-mode ledgers.
	if infoOk && ledgerInfoReader.GetMode() == commonpb.LedgerMode_LEDGER_MODE_MIRROR && !isMirrorSafeApply(apply) {
		return nil, ledgerApplyPrerequisiteFailure(apply, &ctx.preparation, &domain.ErrLedgerInMirrorMode{Name: ledger})
	}

	// Stage the ledger reader on the per-apply context unconditionally: a
	// missing ledger (ErrNotFound with boundaries still available) must leave
	// ctx.LedgerInfo nil — the Accessor returns a zero reader on ErrNotFound —
	// rather than carrying a prior order's value into child handlers. Read-only
	// child handlers consume the reader directly; only configuration-mutating
	// handlers call Mutate() to acquire an owned clone. No CloneVT runs here,
	// so a read-only order performs zero ledger clones.
	ctx.LedgerInfo = ledgerInfoReader

	// Stage per-apply context fields for child handlers.
	ctx.Boundaries = boundaries

	// Record the ledger's transaction-id horizon as it stood before this batch
	// touched it. The first apply for a ledger reads the committed value, and
	// later orders in the batch see their predecessors' mutations, so only the
	// first observation is the pre-batch one. processRevertTransaction uses it
	// to tell a target this batch creates from one that already existed.
	// ProcessOrders and ProcessOrder, the only Context constructors, both
	// allocate the map.
	if _, seen := ctx.batchInitialNextTxID[ledger]; !seen {
		ctx.batchInitialNextTxID[ledger] = boundaries.GetNextTransactionId()
	}

	// Every successful ledger-scoped apply emits one per-ledger log. Check the
	// next-ID transition before dispatch so exhaustion rejects without leaving
	// any staged child-handler mutation behind (EN-1860).
	nextLogID := boundaries.GetNextLogId()
	advancedLogID, exhausted := domain.CheckedNextSequence(nextLogID, domain.SequenceCounterLedgerLogID)
	if exhausted != nil {
		return nil, exhausted
	}

	var (
		logPayload *commonpb.LedgerLogPayload
		err        domain.Describable
	)

	switch applyData := apply.GetData().(type) {
	case *raftcmdpb.LedgerApplyOrder_AddMetadata:
		logPayload, err = processAddMetadata(ledger, applyData.AddMetadata, ctx)
	case *raftcmdpb.LedgerApplyOrder_DeleteMetadata:
		logPayload, err = processDeleteMetadata(ledger, applyData.DeleteMetadata, ctx)
	case *raftcmdpb.LedgerApplyOrder_CreateTransaction:
		logPayload, err = processCreateTransaction(ledger, applyData.CreateTransaction, ctx)
	case *raftcmdpb.LedgerApplyOrder_ExecuteNumscript:
		logPayload, err = processExecuteNumscript(ledger, applyData.ExecuteNumscript, ctx)
	case *raftcmdpb.LedgerApplyOrder_RevertTransaction:
		logPayload, err = processRevertTransaction(ledger, applyData.RevertTransaction, ctx)
	case *raftcmdpb.LedgerApplyOrder_SetMetadataFieldType:
		logPayload, err = processSetMetadataFieldType(ledger, applyData.SetMetadataFieldType, ctx)
	case *raftcmdpb.LedgerApplyOrder_RemoveMetadataFieldType:
		logPayload, err = processRemoveMetadataFieldType(ledger, applyData.RemoveMetadataFieldType, ctx)
	case *raftcmdpb.LedgerApplyOrder_CreateIndex:
		logPayload, err = processCreateIndex(ledger, applyData.CreateIndex, ctx)
	case *raftcmdpb.LedgerApplyOrder_DropIndex:
		logPayload, err = processDropIndex(ledger, applyData.DropIndex, ctx)
	case *raftcmdpb.LedgerApplyOrder_AddAccountType:
		logPayload, err = processAddAccountType(ledger, applyData.AddAccountType, ctx)
	case *raftcmdpb.LedgerApplyOrder_RemoveAccountType:
		logPayload, err = processRemoveAccountType(ledger, applyData.RemoveAccountType, ctx)
	case *raftcmdpb.LedgerApplyOrder_UpdateDefaultEnforcementMode:
		logPayload, err = processUpdateDefaultEnforcementMode(ledger, applyData.UpdateDefaultEnforcementMode, ctx)
	default:
		return nil, &domain.ErrInvalidApplyType{TypeName: fmt.Sprintf("%T", apply.GetData())}
	}

	if err != nil {
		return nil, err
	}

	boundaries.NextLogId = advancedLogID

	s.Boundaries().Put(domain.LedgerKey{Name: ledger}, boundaries)

	return &commonpb.LogPayload{
		Type: &commonpb.LogPayload_Apply{
			Apply: &commonpb.ApplyLedgerLog{
				LedgerName: ledger,
				Log: &commonpb.LedgerLog{
					Data: logPayload,
					Date: s.GetDate().Mutate(),
					Id:   nextLogID,
				},
			},
		},
	}, nil
}

// A ledger prerequisite can fail before the handler that owns the preparation
// journal is reached. Only those orders may leave observations unread here.
func ledgerApplyPrerequisiteFailure(apply *raftcmdpb.LedgerApplyOrder, preparation *orderPreparation, failure domain.Describable) domain.Describable {
	if preparation.outcome == raftcmdpb.PreparationReadJournal_PRELOAD_UNAVAILABLE {
		return preparation.handledFailure(failure)
	}

	switch data := apply.GetData().(type) {
	case *raftcmdpb.LedgerApplyOrder_CreateTransaction:
		if usesScriptPreparation(data.CreateTransaction, data.CreateTransaction.GetPostings()) {
			return preparation.handledFailure(failure)
		}
	case *raftcmdpb.LedgerApplyOrder_ExecuteNumscript:
		if usesScriptPreparation(data.ExecuteNumscript, nil) {
			return preparation.handledFailure(failure)
		}
	case *raftcmdpb.LedgerApplyOrder_RevertTransaction:
		if preparation.checkUnconsumedExecutionEvidence() == nil {
			return preparation.handledFailure(failure)
		}
	}

	return failure
}

func isMirrorSafeApply(apply *raftcmdpb.LedgerApplyOrder) bool {
	switch apply.GetData().(type) {
	case *raftcmdpb.LedgerApplyOrder_AddAccountType,
		*raftcmdpb.LedgerApplyOrder_SetMetadataFieldType,
		*raftcmdpb.LedgerApplyOrder_RemoveMetadataFieldType,
		*raftcmdpb.LedgerApplyOrder_CreateIndex,
		*raftcmdpb.LedgerApplyOrder_DropIndex,
		*raftcmdpb.LedgerApplyOrder_RemoveAccountType,
		*raftcmdpb.LedgerApplyOrder_UpdateDefaultEnforcementMode:
		return true
	default:
		return false
	}
}
