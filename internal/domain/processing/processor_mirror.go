package processing

import (
	"errors"
	"maps"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// processMirrorIngest processes a single MirrorIngestOrder.
// It handles one v2 log entry: fill gaps, create transactions, save/delete metadata, reverts.
// The ledger must be in MIRROR mode. As an orchestrator it populates
// ctx.Boundaries (and ctx.LedgerInfo) before dispatching to apply-child
// handlers so children consume everything through a single uniform Context.
// Mirror replays do NOT re-run account-type validation: they are
// exactly what the source ledger committed (parity > re-checking).
func processMirrorIngest(ledger string, order *raftcmdpb.MirrorIngestOrder, ctx *Context) (*commonpb.LogPayload, domain.Describable) {
	s := ctx.Scope

	info, loadErr := loadLedgerReader(s, ledger)
	if loadErr != nil {
		return nil, loadErr
	}

	if info.GetMode() != commonpb.LedgerMode_LEDGER_MODE_MIRROR {
		return nil, &domain.ErrLedgerNotInMirrorMode{Name: ledger}
	}

	boundariesReader, loadErr := loadBoundaries(s, ledger)
	if loadErr != nil {
		return nil, loadErr
	}

	boundaries := boundariesReader.Mutate()

	entry := order.GetEntry()
	if entry == nil {
		return nil, &domain.ErrLedgerNotInMirrorMode{Name: ledger}
	}

	// Contiguous-applied-prefix guard — evaluated BEFORE any cache write, so
	// a rejected/replayed ingest leaves no side effect. LastMirrorV2LogId is the
	// highest source v2LogId already applied to this ledger and, because the worker ingests contiguously (including FillGap
	// orders for source gaps — see adapter/v2/translator.go: TranslateBatch), it
	// is a TRUE contiguous prefix: every id in [1, LastMirrorV2LogId] has been
	// applied. v2 log ids are 1-based and strictly increasing per source.
	v2LogID := entry.GetV2LogId()
	last := boundaries.GetLastMirrorV2LogId()

	// v2LogID == 0 is malformed: source v2 log ids are 1-based, so 0 never
	// occurs in a well-formed ingest. It must be rejected loud BEFORE the
	// contiguous-prefix switch: it is <= last and == expected only vacuously, and
	// falling through would apply it WITHOUT advancing the high-water mark (0 is
	// never recorded as last), leaving it re-appliable forever (flemzord, #1587).
	// Per invariant #7 this is an impossible-by-design branch → deterministic
	// KindInternal reject, no mutation.
	if v2LogID == 0 {
		return nil, &domain.ErrMirrorV2LogIDInvalid{Name: ledger}
	}

	// Three cases against the next contiguous slot (expected = last + 1):
	//
	//   - v2LogID <= last  → already applied. EXPECTED replay (a rolled-back or
	//     restored boundary makes the worker re-emit applied logs; the worker
	//     resumes from this same boundary since EN-1513). Idempotent no-op:
	//     return (nil, nil), which ProcessOrders treats
	//     as a no-log outcome (no sequence id, no audit log, no sink absorb). Soft
	//     skip is correct per invariant #7's expected-vs-impossible distinction.
	//
	//   - v2LogID == expected → the next contiguous log. Apply and advance below.
	//
	//   - v2LogID > expected → a GAP: the cursor/high-water mark is ahead of the
	//     applied prefix. Impossible in normal operation (contiguous ingest), so
	//     it is corruption/tampering. Per invariant #7, fail LOUD on an impossible-
	//     by-design branch rather than silently applying past the gap (which would
	//     desync nodes) or skipping it: reject the order with a deterministic
	//     KindInternal error and mutate nothing. Same input → same rejection on
	//     every node, so determinism holds.
	//
	// First-ingest case: LastMirrorV2LogId defaults to 0, so expected = 1 and the
	// first real v2LogId (>= 1) applies.
	if v2LogID <= last {
		return nil, nil
	}

	expectedV2LogID, exhausted := domain.CheckedNextSequence(last, domain.SequenceCounterMirrorV2LogID)
	if exhausted != nil {
		// A uint64 greater than MaxUint64 cannot reach this branch; retain the
		// explicit guard so the contiguity check itself never relies on wrap.
		return nil, exhausted
	}

	if v2LogID > expectedV2LogID {
		return nil, &domain.ErrMirrorV2LogIDGap{Name: ledger, Got: v2LogID, Expected: expectedV2LogID}
	}

	// Created and reverted transactions must carry the source v2 log date.
	// The mirror translator owns this declaration; accepting a missing date
	// would silently fall back to the v3 apply time and corrupt insertedAt / updatedAt.
	// Under capability TransactionUpdatedAt the date also stamps updatedAt on
	// a transaction whose metadata the entry changes.
	switch entry.GetData().(type) {
	case *raftcmdpb.MirrorLogEntry_CreatedTransaction, *raftcmdpb.MirrorLogEntry_RevertedTransaction:
		if entry.GetDate() == nil {
			return nil, &domain.ErrInvalidExecutionPlan{Reason_: "mirror transaction is missing its source v2 log date"}
		}
	case *raftcmdpb.MirrorLogEntry_SavedMetadata, *raftcmdpb.MirrorLogEntry_DeletedMetadata:
		_, onTransaction := entry.GetSavedMetadata().GetTarget().GetTarget().(*commonpb.Target_TransactionId)
		if !onTransaction {
			_, onTransaction = entry.GetDeletedMetadata().GetTarget().GetTarget().(*commonpb.Target_TransactionId)
		}
		if onTransaction && entry.GetDate() == nil && ctx.hasCapability(capabilities.TransactionUpdatedAt) {
			return nil, &domain.ErrInvalidExecutionPlan{Reason_: "mirror transaction metadata is missing its source v2 log date"}
		}
	}

	// Every fresh mirror entry emits one per-ledger log. Reject exhaustion
	// before dispatching a child handler.
	nextLogID := boundaries.GetNextLogId()
	advancedLogID, exhausted := domain.CheckedNextSequence(nextLogID, domain.SequenceCounterLedgerLogID)
	if exhausted != nil {
		return nil, exhausted
	}

	// Worker admission can race a committed policy update. Recheck against
	// replicated state before any child handler mutates metadata or balances.
	wrapped := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Ledger: ledger, Payload: &raftcmdpb.LedgerScopedOrder_MirrorIngest{MirrorIngest: order},
	}}}
	limits := ctx.metadataLimits()
	if err := domain.ValidateOrderMetadata(wrapped, limits); err != nil {
		return nil, err
	}
	var total uint64
	if ctx.metadataBudget != nil {
		// ProcessOrders already counted every input, including this entry.
		total = ctx.metadataBudget.bytes
	} else {
		// Direct handler callers execute a single mirror entry.
		total = domain.OrderMetadataSize(wrapped)
	}
	if err := limits.ValidateCommandBytes(total); err != nil {
		return nil, err
	}

	// Stage per-apply context fields for child handlers.
	ctx.Boundaries = boundaries
	ctx.LedgerInfo = info

	var logPayload *commonpb.LedgerLogPayload

	switch data := entry.GetData().(type) {
	case *raftcmdpb.MirrorLogEntry_FillGap:
		var err domain.Describable

		logPayload, err = processMirrorFillGap(data.FillGap, entry.GetV2LogId(), ctx)
		if err != nil {
			return nil, err
		}

	case *raftcmdpb.MirrorLogEntry_CreatedTransaction:
		var err domain.Describable

		logPayload, err = processMirrorCreatedTransaction(ledger, data.CreatedTransaction, entry.GetDate(), ctx)
		if err != nil {
			return nil, err
		}

	case *raftcmdpb.MirrorLogEntry_SavedMetadata:
		var err domain.Describable

		logPayload, err = processMirrorSavedMetadata(ledger, data.SavedMetadata, entry.GetDate(), ctx)
		if err != nil {
			return nil, err
		}

	case *raftcmdpb.MirrorLogEntry_DeletedMetadata:
		var err domain.Describable

		logPayload, err = processMirrorDeletedMetadata(ledger, data.DeletedMetadata, entry.GetDate(), ctx)
		if err != nil {
			return nil, err
		}

	case *raftcmdpb.MirrorLogEntry_RevertedTransaction:
		var err domain.Describable

		logPayload, err = processMirrorRevertedTransaction(ledger, data.RevertedTransaction, entry.GetDate(), ctx)
		if err != nil {
			return nil, err
		}

	default:
		return nil, &domain.ErrLedgerNotInMirrorMode{Name: ledger}
	}

	// Assign per-ledger log ID and advance boundaries
	boundaries.NextLogId = advancedLogID
	// Advance the idempotent-replay high-water mark. Set once here regardless of
	// the inner ingest kind, because v2LogId lives on the wrapping MirrorLogEntry
	// and applies to every kind (CreatedTransaction, SavedMetadata,
	// DeletedMetadata, RevertedTransaction, FillGap). Guarded by v2LogID != 0 so
	// an entry that somehow carries no source id never rewinds the mark.
	if v2LogID != 0 {
		boundaries.LastMirrorV2LogId = v2LogID
	}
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

// processMirrorFillGap creates a FilledGapLog for a v2 log that has no v3 equivalent.
// It also advances NextTransactionId for any skipped transaction IDs.
//
// Signature deviates from the uniform `(order, ctx)` shape because the
// v2LogID belongs to the wrapping MirrorLogEntry, not the FillGap message
// itself — passing it as an extra arg avoids reaching back into the entry.
func processMirrorFillGap(gap *raftcmdpb.MirrorFillGap, v2LogID uint64, ctx *Context) (*commonpb.LedgerLogPayload, domain.Describable) {
	// Advance NextTransactionId past every skipped transaction id, using the id
	// values rather than the element count. This matches the created/reverted
	// apply paths (NextTransactionId = id + 1) and stays correct even if a
	// dropped id is not contiguous with the current boundary — incrementing by
	// count would leave the boundary too low.
	advancedTransactionID := ctx.Boundaries.GetNextTransactionId()
	for _, id := range gap.GetSkippedTransactionIds() {
		if advancedTransactionID <= id {
			next, exhausted := domain.CheckedNextSequence(id, domain.SequenceCounterTransactionID)
			if exhausted != nil {
				return nil, exhausted
			}

			advancedTransactionID = next
		}
	}
	ctx.Boundaries.NextTransactionId = advancedTransactionID

	return &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_FillGap{
			FillGap: &commonpb.FilledGapLog{
				OriginalId: v2LogID,
			},
		},
	}, nil
}

// processMirrorCreatedTransaction creates a transaction from mirror data.
// It applies postings with force=true (no balance checks) and assigns the exact transaction ID from v2.
// insertedAt and updatedAt preserve the source v2 log date rather than the v3 apply time.
// Missing volumes are auto-initialized to zero so postings are never silently skipped.
func processMirrorCreatedTransaction(ledger string, ct *raftcmdpb.MirrorCreatedTransaction, sourceDate *commonpb.Timestamp, ctx *Context) (*commonpb.LedgerLogPayload, domain.Describable) {
	boundaries := ctx.Boundaries
	s := ctx.Scope

	txID := ct.GetTransactionId()
	var advancedTransactionID uint64
	if boundaries.GetNextTransactionId() <= txID {
		var exhausted *domain.ErrSequenceExhausted
		advancedTransactionID, exhausted = domain.CheckedNextSequence(txID, domain.SequenceCounterTransactionID)
		if exhausted != nil {
			return nil, exhausted
		}
	}

	// Apply each posting with force=true (skip balance checks, auto-init missing volumes)
	for _, posting := range ct.GetPostings() {
		if err := applyPosting(s, ledger, posting, true, ctx.AssetCache); err != nil {
			// applyPosting already returns a Describable (ErrBalanceNotPreloaded,
			// ErrInsufficientFunds, ErrVolumeOverflow); propagate verbatim.
			return nil, err
		}
	}

	// Ensure NextTransactionId is past this ID
	if boundaries.GetNextTransactionId() <= txID {
		boundaries.NextTransactionId = advancedTransactionID
	}

	// posting_count is no longer maintained on LedgerBoundaries — the
	// usagebuilder derives it from the audit chain. See EN-1420.

	timestamp := ct.GetTimestamp()
	if timestamp == nil {
		timestamp = s.GetDate().Mutate()
	}

	// Record transaction state (include metadata from the mirrored transaction)
	s.TransactionStates().Put(domain.TransactionKey{LedgerName: ledger, ID: txID}, &commonpb.TransactionState{
		CreatedByLog: s.GetNextSequenceID(),
		Metadata:     ct.GetMetadata(),
		Timestamp:    timestamp,
		Postings:     ct.GetPostings(),
	})

	// Store reference if provided
	if ct.GetReference() != "" {
		s.TransactionReferences().Put(
			domain.TransactionReferenceKey{LedgerName: ledger, Reference: ct.GetReference()},
			&commonpb.TransactionReferenceValue{TransactionId: txID},
		)
	}

	// Store account metadata. Previous values are no longer captured: the
	// indexer resolves prior encoded values via the reverse map on apply.
	var accountMetadata map[string]*commonpb.MetadataMap

	if len(ct.GetAccountMetadata()) > 0 {
		accountMetadata = ct.GetAccountMetadata()
		for account, mm := range ct.GetAccountMetadata() {
			for key, value := range mm.GetValues() {
				metaKey := domain.MetadataKey{
					AccountKey: domain.AccountKey{LedgerName: ledger, Account: account},
					Key:        key,
				}

				s.AccountMetadata().Put(metaKey, value)
			}
		}
	}

	// Post-commit volumes are part of every persisted transaction, mirrored
	// ones included: compute them from the volume state after the mirrored
	// postings applied.
	postCommitVolumes, pcvErr := buildPostCommitVolumes(s, ledger, ct.GetPostings())
	if pcvErr != nil {
		return nil, pcvErr
	}

	return &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_CreatedTransaction{
			CreatedTransaction: &commonpb.CreatedTransaction{
				Transaction: &commonpb.Transaction{
					Postings:          ct.GetPostings(),
					Metadata:          ct.GetMetadata(),
					Timestamp:         timestamp,
					Reference:         ct.GetReference(),
					Id:                txID,
					InsertedAt:        sourceDate.CloneVT(),
					UpdatedAt:         sourceDate.CloneVT(),
					PostCommitVolumes: postCommitVolumes,
				},
				AccountMetadata: accountMetadata,
			},
		},
	}, nil
}

// processMirrorSavedMetadata applies metadata from a v2 SET_METADATA log.
//
// Previous values are no longer captured into the log: the indexer
// resolves prior encoded values via the reverse map on apply.
func processMirrorSavedMetadata(ledger string, sm *raftcmdpb.MirrorSavedMetadata, sourceDate *commonpb.Timestamp, ctx *Context) (*commonpb.LedgerLogPayload, domain.Describable) {
	s := ctx.Scope

	if sm.GetTarget() != nil {
		switch target := sm.GetTarget().GetTarget().(type) {
		case *commonpb.Target_Account:
			for key, value := range sm.GetMetadata() {
				metaKey := domain.MetadataKey{
					AccountKey: domain.AccountKey{LedgerName: ledger, Account: target.Account.GetAddr()},
					Key:        key,
				}
				s.AccountMetadata().Put(metaKey, value)
			}
		case *commonpb.Target_TransactionId:
			if len(sm.GetMetadata()) > 0 {
				txKey := domain.TransactionKey{LedgerName: ledger, ID: target.TransactionId}

				stateReader, err := s.TransactionStates().Get(txKey)
				if err != nil && !errors.Is(err, domain.ErrNotFound) {
					return nil, domain.StoreFailure("reading transaction state", err)
				}

				if stateReader != nil {
					state := stateReader.Mutate()

					if state.GetMetadata() == nil {
						state.Metadata = make(map[string]*commonpb.MetadataValue)
					}

					if metadataChanges(state.GetMetadata(), sm.GetMetadata()) {
						ctx.stampTransactionUpdateAt(state, sourceDate)
					}
					maps.Copy(state.GetMetadata(), sm.GetMetadata())

					s.TransactionStates().Put(txKey, state)
				}
			}
		}
	}

	return &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_SavedMetadata{
			SavedMetadata: &commonpb.SavedMetadata{
				Target:   sm.GetTarget(),
				Metadata: sm.GetMetadata(),
			},
		},
	}, nil
}

// processMirrorDeletedMetadata applies metadata deletion from a v2 DELETE_METADATA log.
//
// Previous values are no longer captured into the log: the indexer
// resolves prior encoded values via the reverse map on apply.
func processMirrorDeletedMetadata(ledger string, dm *raftcmdpb.MirrorDeletedMetadata, sourceDate *commonpb.Timestamp, ctx *Context) (*commonpb.LedgerLogPayload, domain.Describable) {
	s := ctx.Scope

	if dm.GetTarget() != nil {
		switch target := dm.GetTarget().GetTarget().(type) {
		case *commonpb.Target_Account:
			metaKey := domain.MetadataKey{
				AccountKey: domain.AccountKey{LedgerName: ledger, Account: target.Account.GetAddr()},
				Key:        dm.GetKey(),
			}
			if err := s.AccountMetadata().Delete(metaKey); err != nil {
				return nil, domain.StoreFailure("deleting account metadata", err)
			}
		case *commonpb.Target_TransactionId:
			txKey := domain.TransactionKey{LedgerName: ledger, ID: target.TransactionId}

			stateReader, err := s.TransactionStates().Get(txKey)
			if err != nil && !errors.Is(err, domain.ErrNotFound) {
				return nil, domain.StoreFailure("reading transaction state", err)
			}

			if stateReader != nil && stateReader.GetMetadata() != nil {
				state := stateReader.Mutate()

				if _, exists := state.GetMetadata()[dm.GetKey()]; exists {
					ctx.stampTransactionUpdateAt(state, sourceDate)
				}
				delete(state.GetMetadata(), dm.GetKey())

				s.TransactionStates().Put(txKey, state)
			}
		}
	}

	return &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_DeletedMetadata{
			DeletedMetadata: &commonpb.DeletedMetadata{
				Target: dm.GetTarget(),
				Key:    dm.GetKey(),
			},
		},
	}, nil
}

// processMirrorRevertedTransaction processes a v2 REVERTED_TRANSACTION log.
// insertedAt and updatedAt preserve the source v2 log date rather than the v3 apply time.
// Missing volumes are auto-initialized to zero so reverse postings are never silently skipped.
func processMirrorRevertedTransaction(ledger string, rt *raftcmdpb.MirrorRevertedTransaction, sourceDate *commonpb.Timestamp, ctx *Context) (*commonpb.LedgerLogPayload, domain.Describable) {
	boundaries := ctx.Boundaries
	s := ctx.Scope

	revertTxID := rt.GetNewTransactionId()
	var advancedTransactionID uint64
	if boundaries.GetNextTransactionId() <= revertTxID {
		var exhausted *domain.ErrSequenceExhausted
		advancedTransactionID, exhausted = domain.CheckedNextSequence(revertTxID, domain.SequenceCounterTransactionID)
		if exhausted != nil {
			return nil, exhausted
		}
	}

	// Apply reversed postings with force=true (auto-init missing volumes)
	for _, posting := range rt.GetReversePostings() {
		if err := applyPosting(s, ledger, posting, true, ctx.AssetCache); err != nil {
			return nil, err
		}
	}

	// Mark original transaction as reverted
	s.PutReverted(domain.TransactionKey{LedgerName: ledger, ID: rt.GetRevertedTransactionId()}, true)

	// Ensure NextTransactionId is past this ID
	if boundaries.GetNextTransactionId() <= revertTxID {
		boundaries.NextTransactionId = advancedTransactionID
	}

	// posting_count and revert_count are no longer maintained on
	// LedgerBoundaries — the usagebuilder derives them from the audit
	// chain. See EN-1420.

	timestamp := rt.GetTimestamp()
	if timestamp == nil {
		timestamp = s.GetDate().Mutate()
	}

	// Update the original transaction's state to record the reversion: the id of
	// the compensating transaction and the effective time it was reverted.
	origKey := domain.TransactionKey{LedgerName: ledger, ID: rt.GetRevertedTransactionId()}

	origReader, err := s.TransactionStates().Get(origKey)
	if err != nil && !errors.Is(err, domain.ErrNotFound) {
		return nil, domain.StoreFailure("reading original transaction state", err)
	}

	if origReader != nil {
		origState := origReader.Mutate()
		origState.RevertedByTransaction = revertTxID
		origState.RevertedAt = timestamp
		ctx.stampTransactionUpdateAt(origState, sourceDate)
		s.TransactionStates().Put(origKey, origState)
	}

	// Store the revert transaction's state (include metadata from the mirror
	// revert); RevertsTransaction back-links it to the transaction it compensates.
	s.TransactionStates().Put(domain.TransactionKey{LedgerName: ledger, ID: revertTxID}, &commonpb.TransactionState{
		CreatedByLog:       s.GetNextSequenceID(),
		Metadata:           rt.GetMetadata(),
		Timestamp:          timestamp,
		Postings:           rt.GetReversePostings(),
		RevertsTransaction: rt.GetRevertedTransactionId(),
	})

	// Post-commit volumes are part of every persisted transaction, mirrored
	// reverts included: compute them from the volume state after the reverse
	// postings applied.
	postCommitVolumes, pcvErr := buildPostCommitVolumes(s, ledger, rt.GetReversePostings())
	if pcvErr != nil {
		return nil, pcvErr
	}

	return &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_RevertedTransaction{
			RevertedTransaction: &commonpb.RevertedTransaction{
				RevertedTransactionId: rt.GetRevertedTransactionId(),
				RevertTransaction: &commonpb.Transaction{
					Postings:           rt.GetReversePostings(),
					Metadata:           rt.GetMetadata(),
					Timestamp:          timestamp,
					Id:                 revertTxID,
					InsertedAt:         sourceDate.CloneVT(),
					UpdatedAt:          sourceDate.CloneVT(),
					RevertsTransaction: rt.GetRevertedTransactionId(),
					PostCommitVolumes:  postCommitVolumes,
				},
			},
		},
	}, nil
}

// processPromoteLedger promotes a mirror ledger to normal mode. The
// MirrorConfigChange signal (post-commit mirror worker reconciliation)
// is derived from the PromotedLedgerLog by deriveSignals.
func processPromoteLedger(ledger string, order *raftcmdpb.PromoteLedgerOrder, ctx *Context) (*commonpb.LogPayload, domain.Describable) {
	s := ctx.Scope

	info, loadErr := loadLiveLedger(s, ledger)
	if loadErr != nil {
		return nil, loadErr
	}

	if info.GetMode() != commonpb.LedgerMode_LEDGER_MODE_MIRROR {
		return nil, &domain.ErrLedgerNotInMirrorMode{Name: ledger}
	}
	if order.GetRequireCatchUp() {
		boundaries, loadErr := loadBoundaries(s, ledger)
		if loadErr != nil {
			return nil, loadErr
		}
		if ctx.MirrorPromotionProgress == nil {
			return nil, &domain.ErrInvalidExecutionPlan{Reason_: "mirror promotion progress unavailable"}
		}
		head, syncError := ctx.MirrorPromotionProgress(ledger)
		cursor := boundaries.GetLastMirrorV2LogId()
		if head == 0 || cursor < head || syncError {
			return nil, &domain.ErrMirrorNotCaughtUp{
				Name: ledger, Cursor: cursor, Head: head, SyncError: syncError,
			}
		}
	}

	info.Mode = commonpb.LedgerMode_LEDGER_MODE_NORMAL
	info.MirrorSource = nil
	s.Ledgers().Put(domain.LedgerKey{Name: ledger}, info)

	return &commonpb.LogPayload{
		Type: &commonpb.LogPayload_PromoteLedger{
			PromoteLedger: &commonpb.PromotedLedgerLog{
				// The log carries the command-envelope name, never the loaded
				// projection's mutable one: backup/rebuild.go replays this log
				// by name to resolve the LedgerInfo it promotes, so a divergent
				// projection name would either abort the rebuild on its
				// "invariant: PromoteLedger …" guard or promote another ledger.
				Name: ledger,
			},
		},
	}, nil
}
