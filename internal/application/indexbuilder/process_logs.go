package indexbuilder

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

// processLogs folds complete audit entries from a fixed primary horizon. An
// entry's referenced logs and the audit cursor commit together. The log
// watermark remains available to readers and backfills for sequence bounds.
func (b *Builder) processLogs(ctx context.Context, watermark uint64, deadline time.Time) (uint64, error) {
	handle, err := b.pebbleStore.NewReadHandle()
	if err != nil {
		return watermark, fmt.Errorf("creating read handle for audit fold: %w", err)
	}
	defer func() { _ = handle.Close() }()

	if err := b.pinProjectionTarget(handle); err != nil {
		return watermark, err
	}
	if b.projectionTargetAudit < b.lastAuditSequence.Load() || b.projectionTargetSequence < watermark {
		b.projectionTargetActive = false

		return watermark, fmt.Errorf("main store is behind the business projection at audit %d, log %d", b.lastAuditSequence.Load(), watermark)
	}

	if err := b.finishCheckpointActions(ctx, handle, watermark); err != nil {
		return watermark, err
	}

	b.batchSchema = newSchemaResolver(handle, b.attrs)
	defer func() { b.batchSchema = nil }()

	if b.lastAuditSequence.Load() < b.projectionTargetAudit {
		afterAuditSequence := b.lastAuditSequence.Load()
		audits, err := query.ReadAuditRecords(ctx, handle, &afterAuditSequence)
		if err != nil {
			return watermark, err
		}
		defer func() { _ = audits.Close() }()
		for b.lastAuditSequence.Load() < b.projectionTargetAudit {
			next, err := b.foldAuditBatch(ctx, handle, audits.Next, watermark)
			if err != nil {
				return watermark, err
			}
			watermark = next

			if err := b.finishCheckpointActions(ctx, handle, watermark); err != nil {
				return watermark, err
			}
			if !deadline.IsZero() && time.Now().After(deadline) {
				break
			}
		}
	}

	if b.lastAuditSequence.Load() == b.projectionTargetAudit {
		if watermark != b.projectionTargetSequence {
			return watermark, historyReplayInvariantf("audit target %d covers log %d, expected %d", b.projectionTargetAudit, watermark, b.projectionTargetSequence)
		}
		if err := b.certifyRaftOnlyProgress(b.projectionTargetAppliedIndex); err != nil {
			return watermark, err
		}
		b.projectionTargetActive = false
	}
	if b.readStore.RegisteredAuditIndexes() {
		horizon, err := b.readStore.ReadRaftProgress()
		if err != nil {
			return watermark, err
		}
		if _, err := b.registeredAuditProjection().backfillRegisteredFields(ctx, handle, b.lastAuditSequence.Load(), horizon); err != nil {
			return watermark, fmt.Errorf("backfilling registered audit fields: %w", err)
		}
	}
	if cached := b.notifications.LastSequence.Load(); cached > 0 {
		b.pebbleLastSeq.Store(cached)
	}

	return watermark, nil
}

func (b *Builder) pinProjectionTarget(handle *dal.ReadHandle) error {
	if b.projectionTargetActive {
		return nil
	}
	applied, err := query.ReadLastAppliedIndex(handle)
	if err != nil {
		return fmt.Errorf("reading target applied index: %w", err)
	}
	logs, err := query.ReadLastSequence(handle)
	if err != nil {
		return fmt.Errorf("reading target log sequence: %w", err)
	}
	audits, err := query.ReadLastAuditSequence(handle)
	if err != nil {
		return fmt.Errorf("reading target audit sequence: %w", err)
	}
	b.projectionTargetAppliedIndex = applied
	b.projectionTargetSequence = logs
	b.projectionTargetAudit = audits
	b.primaryAuditHead.Store(audits)
	b.projectionTargetActive = true

	return nil
}

// foldAuditBatch groups entries up to the soft batch limit. Checkpoint actions
// end the batch after their complete entry and are resumed from a durable marker.
func (b *Builder) foldAuditBatch(
	ctx context.Context,
	handle *dal.ReadHandle,
	nextAudit func() (*auditpb.AuditRecord, error),
	watermark uint64,
) (uint64, error) {
	batch := b.readStore.NewBatch()
	b.initFoldBatch(batch)
	defer func() {
		if b.wb.Batch() != nil {
			_ = batch.Cancel()
		}
		b.rollbackFoldBatch()
		b.wb.Reset()
	}()

	lastAudit, lastLog := b.lastAuditSequence.Load(), watermark
	registered := b.readStore.RegisteredAuditIndexes()
	var fields []registeredField
	if registered {
		var err error
		fields, err = b.registeredAuditProjection().alignRegisteredFields(handle, 0, 0, false)
		if err != nil {
			return watermark, err
		}
	}
	var pending, horizon uint64
	logLimit := uint64(max(b.batchSize, 1)) // #nosec G115 -- The limit is positive.
	auditLogs := query.NewAuditLogReader(handle)
	defer func() { _ = auditLogs.Close() }()
	auditLimit := uint64(auditBatchSize(b.auditBatchSize)) // #nosec G115 -- The limit is positive.
	for lastAudit < b.projectionTargetAudit {
		if err := ctx.Err(); err != nil {
			return watermark, err
		}
		record, err := nextAudit()
		if err != nil {
			return watermark, fmt.Errorf("reading next audit entry after %d: %w", lastAudit, err)
		}
		entry := record.GetEntry()
		if entry.GetSequence() != lastAudit+1 {
			return watermark, historyReplayInvariantf("missing audit entry after %d (found %d)", lastAudit, entry.GetSequence())
		}
		lastAudit = entry.GetSequence()
		first, last, err := auditLogRange(entry, lastLog, b.projectionTargetSequence)
		if err != nil {
			return watermark, err
		}
		logs, err := readCommittedAuditLogs(ctx, auditLogs, record)
		if err != nil {
			return watermark, err
		}
		if first != 0 {
			pending, horizon, err = b.foldAuditLogs(ctx, handle, batch, record, logs, last)
			if err != nil {
				return watermark, err
			}
			lastLog = last
		}
		if registered {
			err = stageLiveAuditFields(ctx, batch, handle, b.kb, entry, fields)
		} else {
			err = indexAuditRecord(ctx, batch, handle, b.kb, entry)
		}
		if err != nil {
			return watermark, err
		}
		if pending != 0 || lastLog-watermark >= logLimit || lastAudit-b.lastAuditSequence.Load() >= auditLimit {
			break
		}
	}

	if err := ctx.Err(); err != nil {
		return watermark, err
	}
	if lastAudit == b.projectionTargetAudit {
		if lastLog != b.projectionTargetSequence {
			return watermark, historyReplayInvariantf("audit target %d covers log %d, expected %d", lastAudit, lastLog, b.projectionTargetSequence)
		}
		horizon = b.projectionTargetAppliedIndex
	}
	if err := b.readStore.WriteBusinessAuditProgress(batch, lastAudit); err != nil {
		return watermark, err
	}
	if lastLog != watermark {
		if err := b.readStore.WriteProgress(batch, lastLog); err != nil {
			return watermark, err
		}
	}
	if pending != 0 {
		if err := b.readStore.WritePendingCheckpointLog(batch, pending); err != nil {
			return watermark, err
		}
	}
	if registered {
		if err := stageAuditFieldProgress(batch, fields, lastAudit, horizon); err != nil {
			return watermark, err
		}
	}
	if horizon != 0 {
		if err := b.writeProjectionCertificate(batch, horizon); err != nil {
			return watermark, err
		}
	}
	if err := b.flushWriteBatch(); err != nil {
		return watermark, fmt.Errorf("committing business projection through audit %d: %w", lastAudit, err)
	}
	b.commitFoldBatch()
	b.lastAuditSequence.Store(lastAudit)
	b.pendingCheckpointLog = pending
	b.lastIndexedSeq.Store(lastLog)
	b.logsIndexed.Add(lastLog - watermark)
	b.readStore.NotifyProgress()

	return lastLog, nil
}

func auditLogRange(entry *auditpb.AuditEntry, previous, target uint64) (uint64, uint64, error) {
	if entry.GetFailure() != nil {
		return 0, 0, nil
	}
	success := entry.GetSuccess()
	if success == nil {
		return 0, 0, historyReplayInvariantf("audit entry %d has no outcome", entry.GetSequence())
	}
	first, last := success.GetMinLogSequence(), success.GetMaxLogSequence()
	if first == 0 && last == 0 {
		return 0, 0, nil
	}
	if first == 0 || first-1 != previous || last < first || last > target {
		return 0, 0, historyReplayInvariantf("audit entry %d has invalid log range [%d, %d] after %d (target %d)", entry.GetSequence(), first, last, previous, target)
	}

	return first, last, nil
}

func readCommittedAuditLogs(ctx context.Context, reader *query.AuditLogReader, record *auditpb.AuditRecord) ([]*commonpb.Log, error) {
	logs, err := reader.Read(ctx, record)
	if errors.Is(err, query.ErrAuditLogIntegrity) {
		return nil, fmt.Errorf("%w: %w", errHistoryReplayInvariant, err)
	}

	return logs, err
}

func (b *Builder) foldAuditLogs(
	ctx context.Context, handle *dal.ReadHandle, batch *dal.WriteSession, record *auditpb.AuditRecord, logs []*commonpb.Log, last uint64,
) (pending, horizon uint64, err error) {
	effects := record.GetEffects()
	transient := make(map[string]map[domain.AccountAssetKey]struct{}, len(effects.GetTransientVolumes()))
	for ledger, volumes := range effects.GetTransientVolumes() {
		transient[ledger] = domain.TouchedVolumeSet(volumes.GetVolumes())
	}
	for _, log := range logs {
		if err := ctx.Err(); err != nil {
			return 0, 0, err
		}
		sequence := log.GetSequence()
		payload := log.GetPayload()
		if checkpoint := payload.GetCreatedQueryCheckpoint(); checkpoint != nil {
			if sequence != last || checkpoint.GetCheckpointId() == 0 {
				return 0, 0, historyReplayInvariantf("invalid checkpoint creation at log %d (entry ends at %d)", sequence, last)
			}
			bound, restored, err := checkpointHorizon(handle, checkpoint.GetCheckpointId(), checkpoint.GetAppliedIndex(), b.projectionTargetAppliedIndex)
			if err != nil {
				return 0, 0, err
			}
			if !restored {
				horizon = bound
				if pending == 0 {
					pending = sequence
				}
			}
		}
		if payload.GetDeletedQueryCheckpoint() != nil && pending == 0 {
			pending = sequence
		}
		if err := b.foldProjectionLog(batch, transient, log); err != nil {
			return 0, 0, err
		}
	}

	return pending, horizon, nil
}

// foldProjectionLog stages the business effects of one log in the active fold.
// The caller owns progress and any query checkpoint filesystem actions.
func (b *Builder) foldProjectionLog(batch *dal.WriteSession, transient map[string]map[domain.AccountAssetKey]struct{}, log *commonpb.Log) error {
	if log.GetPayload() == nil {
		return nil
	}

	if cl, ok := log.GetPayload().GetType().(*commonpb.LogPayload_CreateLedger); ok {
		if cl.CreateLedger == nil {
			return historyReplayInvariantf("nil CreatedLedger payload")
		}
		if err := b.observeCreatedLedger(cl.CreateLedger.GetName()); err != nil {
			return err
		}

		return nil
	}

	// Handle ledger deletion: remove all read indexes for the deleted ledger.
	if dl, ok := log.GetPayload().GetType().(*commonpb.LogPayload_DeleteLedger); ok {
		if dl.DeleteLedger == nil {
			return historyReplayInvariantf("nil DeletedLedger payload")
		}
		name := dl.DeleteLedger.GetName()
		if err := b.purgeDeletedLedger(batch, name); err != nil {
			return err
		}

		return nil
	}

	applyLog, ok := log.GetPayload().GetType().(*commonpb.LogPayload_Apply)
	if !ok {
		return nil
	}

	ledgerName := applyLog.Apply.GetLedgerName()
	ledgerLog := applyLog.Apply.GetLog()

	if ledgerLog == nil || ledgerLog.GetData() == nil {
		return nil
	}
	historyBefore, historyExists := b.historyStateFor(ledgerName)
	category := commonpb.LedgerLogCategoryOf(ledgerLog.GetData())
	if err := b.observeLedgerPayload(ledgerName, ledgerLog.GetData()); err != nil {
		return err
	}

	cfg := b.ledgerConfig(ledgerName)
	var excludedVolumes *postingExclusions
	if cfg.indexesPostingDerived() || len(ledgerLog.GetPurgedAccounts()) > 0 {
		excludedVolumes = newPostingExclusions(transient[ledgerName], ledgerLog)
	}

	b.wb.SetEventSequence(log.GetSequence())

	// Per-ledger log index is always maintained — every log gets a
	// LedgerLogKey(ledgerName, logID) → globalSeq entry. The controller's
	// ListLogs path relies on this being unconditional.
	if err := b.wb.WriteLedgerLogIndex(b.kb, ledgerName, ledgerLog.GetId(), log.GetSequence()); err != nil {
		return err
	}

	// log_date covers every ledger-local log, including CONTROL. While a
	// ledger remains EMPTY we stage date rows proactively so a later
	// CreateIndex can become live immediately without a global replay;
	// this also covers the CreateIndex log itself because it is CONTROL.
	// If the first HISTORY arrives before log_date is registered, discard
	// the speculative prefix in this same fold: a genuine late index will
	// rebuild the complete stream through its normal backfill.
	logDateActive := cfg.isLogBuiltinIndexed(commonpb.LogBuiltinIndex_LOG_BUILTIN_INDEX_DATE)
	wasEmpty := historyExists && historyBefore == ledgerHistoryEmpty
	if wasEmpty && category == commonpb.LedgerLogCategory_LEDGER_LOG_CATEGORY_HISTORY && !logDateActive {
		if err := purgeSpeculativeLogDates(batch, ledgerName); err != nil {
			return err
		}
	} else if logDateActive || wasEmpty {
		if err := b.wb.WriteLedgerLogDateIndex(b.kb, ledgerName, ledgerLog.GetDate().GetData(), ledgerLog.GetId()); err != nil {
			return err
		}
	}

	if err := b.indexPayload(b.kb, cfg, ledgerName, ledgerLog.GetData().GetPayload(), excludedVolumes); err != nil {
		return err
	}

	return b.indexPurgedAccounts(cfg, ledgerName, ledgerLog.GetPurgedAccounts())
}

// purgeDeletedLedger keeps the read-index range deletion and optimistic
// ledger-history/config mutation in the same fold batch and undo journal.
func (b *Builder) purgeDeletedLedger(batch *dal.WriteSession, name string) error {
	if b.wb.Batch() != batch {
		return fmt.Errorf("invariant: DeleteLedger for %q folded outside the bound readstore batch", name)
	}
	if err := b.wb.DeleteLedgerIndexes(name); err != nil {
		return err
	}
	if err := b.observeDeletedLedger(name); err != nil {
		return err
	}
	b.clearAccountAssetDedupAfterLedgerDelete()

	return nil
}

// purgeSpeculativeLogDates discards EMPTY-ledger CONTROL rows at the first
// HISTORY log when log_date was never registered for that incarnation.
func purgeSpeculativeLogDates(batch *dal.WriteSession, ledgerName string) error {
	return readstore.DeleteLedgerIndexPrefix(batch, readstore.PrefixLedgerLogDate, ledgerName)
}

func (b *Builder) certifyRaftOnlyProgress(targetAppliedIndex uint64) error {
	progress, err := b.readStore.ReadRaftProgress()
	if err != nil {
		return fmt.Errorf("reading read projection Raft progress: %w", err)
	}
	if progress >= targetAppliedIndex {
		return nil
	}
	batch := b.readStore.NewBatch()
	defer func() { _ = batch.Cancel() }()
	if err := b.writeProjectionCertificate(batch, targetAppliedIndex); err != nil {
		return fmt.Errorf("writing read projection Raft progress: %w", err)
	}
	if err := batch.Commit(); err != nil {
		return fmt.Errorf("committing read projection Raft progress: %w", err)
	}
	b.readStore.NotifyProgress()

	return nil
}

func (b *Builder) writeProjectionCertificate(batch *dal.WriteSession, horizon uint64) error {
	if err := b.readStore.WriteRaftProgress(batch, horizon); err != nil {
		return err
	}
	if !b.readStore.RegisteredAuditIndexes() {
		return b.readStore.WriteAuditRaftProgress(batch, horizon)
	}

	return nil
}
