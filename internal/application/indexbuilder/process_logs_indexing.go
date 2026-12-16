package indexbuilder

import (
	"errors"
	"fmt"

	"github.com/cockroachdb/pebble/v2"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

// indexPayload dispatches a ledger log payload to the appropriate index handler.
func (b *Builder) indexPayload(
	kb *dal.KeyBuilder,
	cfg *ledgerIndexConfig,
	ledgerName string,
	payload any,
	excludedVolumes *postingExclusions,
) error {
	switch p := payload.(type) {
	case *commonpb.LedgerLogPayload_CreatedTransaction:
		return b.indexCreatedTransaction(kb, cfg, ledgerName, p.CreatedTransaction, excludedVolumes)
	case *commonpb.LedgerLogPayload_RevertedTransaction:
		return b.indexRevertedTransaction(kb, cfg, ledgerName, p.RevertedTransaction, excludedVolumes)
	case *commonpb.LedgerLogPayload_SavedMetadata:
		if account := p.SavedMetadata.GetTarget().GetAccount().GetAddr(); excludedVolumes.isPurgedAccount(account) {
			return nil
		}

		return b.indexSavedMetadata(kb, cfg, ledgerName, p.SavedMetadata)
	case *commonpb.LedgerLogPayload_AccountMetadataUpdated:
		for account, metadata := range p.AccountMetadataUpdated.GetAccountMetadata() {
			if excludedVolumes.isPurgedAccount(account) {
				continue
			}
			if err := b.indexSavedMetadata(kb, cfg, ledgerName, &commonpb.SavedMetadata{
				Target:   &commonpb.Target{Target: &commonpb.Target_Account{Account: &commonpb.TargetAccount{Addr: account}}},
				Metadata: metadata.GetValues(),
			}); err != nil {
				return err
			}
		}

		return nil
	case *commonpb.LedgerLogPayload_DeletedMetadata:
		if account := p.DeletedMetadata.GetTarget().GetAccount().GetAddr(); excludedVolumes.isPurgedAccount(account) {
			return nil
		}

		return b.indexDeletedMetadata(kb, cfg, ledgerName, p.DeletedMetadata)
	case *commonpb.LedgerLogPayload_SetMetadataFieldType:
		// Defer the rewrite to a background task instead of scanning
		// the reverse map inline during the hot path. addSchemaRewriteTask
		// also bumps pending_version in the current batch — propagate
		// any persistence error so the batch aborts.
		return b.addSchemaRewriteTask(cfg, ledgerName, p.SetMetadataFieldType)
	case *commonpb.LedgerLogPayload_RemovedMetadataFieldType:
		return b.handleRemovedMetadataFieldType(kb, cfg, ledgerName, p.RemovedMetadataFieldType)
	case *commonpb.LedgerLogPayload_CreateIndex:
		return b.handleCreatedIndexLog(ledgerName, p.CreateIndex)
	case *commonpb.LedgerLogPayload_DropIndex:
		if err := b.handleDroppedIndexLog(kb, ledgerName, p.DropIndex); err != nil {
			return err
		}
	}

	return nil
}

// backfillLogDateRow indexes one replayed log's date when cfg builds the log
// date index. The date index covers every log of the ledger — a date filter
// reads the same universe ListLogs scans — so this runs for a config-mutation
// log too, while the entity projections in indexLogEntry stay specific to a
// data log's payload. A no-op for any other backfill kind. The caller has
// already established that log belongs to the ledger being backfilled.
func (b *Builder) backfillLogDateRow(cfg *ledgerIndexConfig, log *commonpb.Log) error {
	if !cfg.isLogBuiltinIndexed(commonpb.LogBuiltinIndex_LOG_BUILTIN_INDEX_DATE) {
		return nil
	}

	applyLog, ok := log.GetPayload().GetType().(*commonpb.LogPayload_Apply)
	if !ok {
		return nil
	}

	ledgerLog := applyLog.Apply.GetLog()
	if ledgerLog == nil || ledgerLog.GetData() == nil {
		return nil
	}

	b.wb.SetEventSequence(log.GetSequence())

	return b.wb.WriteLedgerLogDateIndex(b.kb, applyLog.Apply.GetLedgerName(), ledgerLog.GetDate().GetData(), ledgerLog.GetId())
}

// indexLogEntry dispatches a single log entry to the appropriate index handler.
// It does NOT call WriteProgress — the caller batches that.
// cfg is the index configuration to use for this log entry (may differ from
// b.indexConfig during backfill, where a temporary config is used).
func (b *Builder) indexLogEntry(cfg *ledgerIndexConfig, log *commonpb.Log, proposals *appliedProposalSync) error {
	if log.GetPayload() == nil {
		return nil
	}

	// Handle ledger deletion: remove all read indexes for the deleted ledger.
	if dl, ok := log.GetPayload().GetType().(*commonpb.LogPayload_DeleteLedger); ok {
		if dl.DeleteLedger == nil {
			return errors.New("invariant: nil DeletedLedger payload")
		}
		if b.wb.Batch() == nil {
			return errors.New("invariant: DeletedLedger encountered without an active readstore batch")
		}

		name := dl.DeleteLedger.GetName()
		if err := b.wb.DeleteLedgerIndexes(name); err != nil {
			return err
		}

		b.clearAccountAssetDedupAfterLedgerDelete()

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

	excludedVolumes := proposals.excludedForLog(log.GetSequence(), ledgerName, ledgerLog)

	b.wb.SetEventSequence(log.GetSequence())

	// Per-ledger log index is always maintained — see the live-path comment.
	if err := b.wb.WriteLedgerLogIndex(b.kb, ledgerName, ledgerLog.GetId(), log.GetSequence()); err != nil {
		return err
	}

	// Schema logs are deliberately absent from this switch. The only caller,
	// processBackfill, gates on the generated HISTORY category, which admits exactly
	// CreatedTransaction / RevertedTransaction / SavedMetadata /
	// AccountMetadataUpdated / DeletedMetadata / OrderSkipped and switches on
	// the same discriminator used here — so a
	// SetMetadataFieldType or RemovedMetadataFieldType log can never arrive,
	// and neither can the CreateIndex / DropIndex cases below, which the live
	// path reaches through indexPayload.
	// Schema handling belongs to the live path (indexPayload), where
	// SetMetadataFieldType defers to addSchemaRewriteTask / processSchemaRewrite
	// and RemovedMetadataFieldType to handleRemovedMetadataFieldType. A retype
	// that lands mid-backfill is handled by addSchemaRewriteTask resetting the
	// in-flight cursor, not by replaying the schema log here. Do NOT add a case
	// for CONTROL payloads without also changing their protobuf category
	// annotation: an unreachable second implementation of the schema rewrite is
	// what this replaced.
	if err := b.indexPayload(b.kb, cfg, ledgerName, ledgerLog.GetData().GetPayload(), excludedVolumes); err != nil {
		return err
	}

	return b.indexPurgedAccounts(cfg, ledgerName, ledgerLog.GetPurgedAccounts())
}

// indexCreatedTransaction handles CreatedTransaction logs by indexing:
// - transaction existence
// - account existence (for all accounts in postings + account_metadata)
// - account metadata (from account_metadata)
// - transaction metadata (from transaction.metadata)
// - account→transaction mapping.
func (b *Builder) indexCreatedTransaction(
	kb *dal.KeyBuilder,
	cfg *ledgerIndexConfig,
	ledger string,
	ct *commonpb.CreatedTransaction,
	excludedVolumes *postingExclusions,
) error {
	if ct.GetTransaction() == nil {
		return nil
	}

	txn := ct.GetTransaction()

	wb := b.wb

	// Collect unique accounts from postings (reuse builder's map)
	indexAny := cfg.isBuiltinIndexed(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_ADDRESS)
	indexSource := cfg.isBuiltinIndexed(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_SOURCE_ADDRESS)
	indexDestination := cfg.isBuiltinIndexed(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_DESTINATION_ADDRESS)

	clear(b.accounts)

	for _, posting := range txn.GetPostings() {
		b.accounts[posting.GetSource()] = struct{}{}
		b.accounts[posting.GetDestination()] = struct{}{}

		if err := b.indexPostingAddressMappings(
			kb, cfg, ledger, txn.GetId(), posting.GetSource(), posting.GetDestination(), posting.GetAsset(), posting.GetColor(),
			indexAny, indexSource, indexDestination, excludedVolumes,
		); err != nil {
			return err
		}
	}

	// Account metadata from account_metadata map. Accounts may already exist,
	// so resolve the index's old encoding through the reverse map (overlay +
	// committed state). The overlay also makes repeated account updates in the
	// same batch replace one another correctly during a schema rewrite.
	for account, metadataMap := range ct.GetAccountMetadata() {
		if excludedVolumes.isPurgedAccount(account) {
			continue
		}
		if metadataMap != nil {
			for key, value := range metadataMap.GetValues() {
				if !cfg.isMetadataIndexed(commonpb.TargetType_TARGET_TYPE_ACCOUNT, key) {
					continue
				}

				if err := b.dualWriteMetadataIndex(
					kb,
					ledger, readstore.NamespaceAccount, key,
					commonpb.TargetType_TARGET_TYPE_ACCOUNT,
					value, []byte(account),
					func(version uint32) []byte {
						return readstore.AccountReverseMapKeyV(kb, ledger, account, key, version)
					},
				); err != nil {
					return err
				}
			}
		}
	}

	// Transaction metadata is the first index write for this transaction ID.
	// Insert directly instead of reading the reverse map: live folding sees a
	// freshly-minted ID, and a creation backfill always targets a single-use
	// pending version. A retype-driven reset bumps that pending version before
	// replay, so the restarted fold also writes a fresh keyspace.
	if len(txn.GetMetadata()) > 0 {
		txIDBytes := make([]byte, 0, 8)

		txIDBytes = readstore.EncodeTxID(txIDBytes, txn.GetId())
		txID := txn.GetId()
		for key, value := range txn.GetMetadata() {
			if !cfg.isMetadataIndexed(commonpb.TargetType_TARGET_TYPE_TRANSACTION, key) {
				continue
			}

			if err := b.dualInsertKnownAbsentMetadataIndex(
				kb,
				ledger, readstore.NamespaceTransaction, key,
				commonpb.TargetType_TARGET_TYPE_TRANSACTION,
				value, txIDBytes,
				func(version uint32) []byte {
					return readstore.TransactionReverseMapKeyV(kb, ledger, txID, key, version)
				},
			); err != nil {
				return err
			}
		}
	}

	// Builtin indexes
	if cfg.isBuiltinIndexed(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_REFERENCE) && txn.GetReference() != "" {
		if err := wb.WriteTransactionReferenceIndex(kb, ledger, txn.GetReference(), txn.GetId()); err != nil {
			return err
		}
	}

	if cfg.isBuiltinIndexed(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_TIMESTAMP) && txn.GetTimestamp() != nil {
		if err := wb.WriteTransactionTimestampIndex(kb, ledger, txn.GetTimestamp().GetData(), txn.GetId()); err != nil {
			return err
		}
	}

	if cfg.isBuiltinIndexed(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_INSERTED_AT) && txn.GetInsertedAt() != nil {
		if err := wb.WriteTransactionInsertedAtIndex(kb, ledger, txn.GetInsertedAt().GetData(), txn.GetId()); err != nil {
			return err
		}
	}

	return nil
}

// indexRevertedTransaction handles RevertedTransaction logs by indexing:
// - revert transaction existence
// - account existence for revert postings
// - account→transaction mapping for revert postings.
func (b *Builder) indexRevertedTransaction(
	kb *dal.KeyBuilder,
	cfg *ledgerIndexConfig,
	ledger string,
	rt *commonpb.RevertedTransaction,
	excludedVolumes *postingExclusions,
) error {
	if rt.GetRevertTransaction() == nil {
		return nil
	}

	revertTxn := rt.GetRevertTransaction()
	wb := b.wb

	// Account→tx mapping for revert postings (reuse builder's map)
	indexAny := cfg.isBuiltinIndexed(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_ADDRESS)
	indexSource := cfg.isBuiltinIndexed(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_SOURCE_ADDRESS)
	indexDestination := cfg.isBuiltinIndexed(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_DESTINATION_ADDRESS)

	clear(b.accounts)

	for _, posting := range revertTxn.GetPostings() {
		b.accounts[posting.GetSource()] = struct{}{}
		b.accounts[posting.GetDestination()] = struct{}{}

		if err := b.indexPostingAddressMappings(
			kb, cfg, ledger, revertTxn.GetId(), posting.GetSource(), posting.GetDestination(), posting.GetAsset(), posting.GetColor(),
			indexAny, indexSource, indexDestination, excludedVolumes,
		); err != nil {
			return err
		}
	}

	// Transaction metadata for the freshly-minted revert transaction follows
	// the same insert-known-absent contract as CreatedTransaction. The normal
	// fold writes a new ID, while creation-backfill replay writes a fresh,
	// single-use pending version (including after a retype reset).
	if len(revertTxn.GetMetadata()) > 0 {
		txIDBytes := make([]byte, 0, 8)

		txIDBytes = readstore.EncodeTxID(txIDBytes, revertTxn.GetId())
		txID := revertTxn.GetId()
		for key, value := range revertTxn.GetMetadata() {
			if !cfg.isMetadataIndexed(commonpb.TargetType_TARGET_TYPE_TRANSACTION, key) {
				continue
			}

			if err := b.dualInsertKnownAbsentMetadataIndex(
				kb,
				ledger, readstore.NamespaceTransaction, key,
				commonpb.TargetType_TARGET_TYPE_TRANSACTION,
				value, txIDBytes,
				func(version uint32) []byte {
					return readstore.TransactionReverseMapKeyV(kb, ledger, txID, key, version)
				},
			); err != nil {
				return err
			}
		}
	}

	// Builtin indexes (no reference on revert transactions)
	if cfg.isBuiltinIndexed(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_TIMESTAMP) && revertTxn.GetTimestamp() != nil {
		if err := wb.WriteTransactionTimestampIndex(kb, ledger, revertTxn.GetTimestamp().GetData(), revertTxn.GetId()); err != nil {
			return err
		}
	}

	if cfg.isBuiltinIndexed(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_INSERTED_AT) && revertTxn.GetInsertedAt() != nil {
		if err := wb.WriteTransactionInsertedAtIndex(kb, ledger, revertTxn.GetInsertedAt().GetData(), revertTxn.GetId()); err != nil {
			return err
		}
	}

	// reverted_at indexes the original transaction (the one being reverted) by
	// the time it was reverted — the compensating transaction's timestamp.
	if cfg.isBuiltinIndexed(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_REVERTED_AT) && revertTxn.GetTimestamp() != nil {
		if err := wb.WriteTransactionRevertedAtIndex(kb, ledger, revertTxn.GetTimestamp().GetData(), rt.GetRevertedTransactionId()); err != nil {
			return err
		}
	}

	return nil
}

func (b *Builder) indexPostingAddressMappings(
	kb *dal.KeyBuilder,
	cfg *ledgerIndexConfig,
	ledger string,
	txID uint64,
	source string,
	destination string,
	asset string,
	color string,
	indexAny bool,
	indexSource bool,
	indexDestination bool,
	excludedVolumes *postingExclusions,
) error {
	wb := b.wb
	var transient, evicted map[domain.AccountAssetKey]struct{}
	if excludedVolumes != nil {
		transient, evicted = excludedVolumes.transient, excludedVolumes.evicted
	}
	sourceExcluded := isExcluded(transient, source, asset, color)
	destinationExcluded := isExcluded(transient, destination, asset, color)

	// Account has-asset index: record whether each (account, asset, color)
	// cell a posting touches is held (ADD) or evicted (DEL) once its proposal
	// commits, for both source and destination. Routed through the shared
	// posting walk so created and reverted transactions are both covered.
	if cfg.isAccountBuiltinIndexed(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_ASSET) {
		assetBase, precision := domain.ParseAssetPrecision(asset)

		if !sourceExcluded {
			op := cellEventOp(evicted, source, asset, color)
			if err := b.writeAccountByAssetDedup(kb, ledger, source, color, assetBase, precision, op, b.accountAssetReverseEnabled(cfg, ledger)); err != nil {
				return err
			}
		}

		if !destinationExcluded {
			op := cellEventOp(evicted, destination, asset, color)
			if err := b.writeAccountByAssetDedup(kb, ledger, destination, color, assetBase, precision, op, b.accountAssetReverseEnabled(cfg, ledger)); err != nil {
				return err
			}
		}
	}

	if indexAny {
		if !sourceExcluded {
			if err := wb.WriteAccountTxMapping(kb, ledger, source, txID); err != nil {
				return err
			}
		}

		if !destinationExcluded {
			if err := wb.WriteAccountTxMapping(kb, ledger, destination, txID); err != nil {
				return err
			}
		}
	}

	// Historical role mappings skip only TRANSIENT cells. Purging an
	// EPHEMERAL cell must not erase its source or destination relationship.
	if indexSource && !sourceExcluded {
		if err := wb.WriteSourceAccountTxMapping(kb, ledger, source, txID); err != nil {
			return err
		}
	}

	if indexDestination && !destinationExcluded {
		if err := wb.WriteDestinationAccountTxMapping(kb, ledger, destination, txID); err != nil {
			return err
		}
	}

	return nil
}

// cellEventOp is the has-asset event for a touched cell: DEL when its
// proposal evicted it, ADD otherwise.
func cellEventOp(evicted map[domain.AccountAssetKey]struct{}, account, asset, color string) byte {
	if isExcluded(evicted, account, asset, color) {
		return readstore.IndexEventDel
	}

	return readstore.IndexEventAdd
}

// writeAccountByAssetDedup appends each cell event once per sequence in this
// batch. Earlier backfill sequences can arrive after later live folds, so
// committed membership cannot be used to suppress an event.
func (b *Builder) writeAccountByAssetDedup(kb *dal.KeyBuilder, ledger, account, color, assetBase string, precision uint8, op byte, reverse bool) error {
	key := readstore.AccountByAssetEventKey(kb, ledger, assetBase, precision, account, color, b.wb.EventSequence(), op)
	sk := string(key)
	if _, ok := b.seenAcctAsset[sk]; ok {
		return nil
	}
	var err error
	if reverse {
		err = b.wb.WriteAccountByAssetIndex(kb, ledger, account, color, assetBase, precision, op)
	} else {
		err = b.wb.WriteAccountByAssetForwardEvent(kb, ledger, account, color, assetBase, precision, op)
	}
	if err != nil {
		return err
	}
	b.seenAcctAsset[sk] = struct{}{}

	return nil
}

// accountAssetReverseEnabled keeps reverse cells on one ordered stream while
// an initial build is pending. A live purge must not remove an older backfill
// batch's context before that task reaches the matching historical closure.
func (b *Builder) accountAssetReverseEnabled(cfg *ledgerIndexConfig, ledger string) bool {
	if cfg.initialBackfill {
		return true
	}
	current, pending := b.versionFor(ledger, indexes.Canonical(indexes.AccountBuiltinID(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_ASSET)))

	return current != 0 || pending == 0
}

// indexPurgedAccountMembership ends every held cell of a terminally purged
// account at the current log sequence. The account-first mirror bounds the
// lookup to this address and resolves prior live and uncommitted events at
// the sequence before the purge. Historical transaction mappings are intact.
func (b *Builder) indexPurgedAccountMembership(cfg *ledgerIndexConfig, ledger, account string) error {
	if !cfg.isAccountBuiltinIndexed(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_ASSET) || !b.accountAssetReverseEnabled(cfg, ledger) {
		return nil
	}
	seq := b.wb.EventSequence()
	if seq == 0 {
		return errors.New("invariant: purge membership without event sequence")
	}
	cells, err := b.wb.LiveAssetCells(b.readStore.DB(), ledger, account, seq-1)
	if err != nil {
		return err
	}
	for _, cell := range cells {
		if err := b.writeAccountByAssetDedup(b.kb, ledger, account, cell.Color, cell.AssetBase, cell.Precision, readstore.IndexEventDel, true); err != nil {
			return err
		}
	}

	return b.wb.PruneAssetCells(b.readStore.DB(), ledger, account, seq)
}

// indexPurgedAccounts removes current account projections at a terminal
// purge signal. Metadata DELs preserve earlier pinned membership; reverse-map
// rows are builder bookkeeping and are removed immediately by their owning
// stream. Initial backfill owns pending-only metadata until promotion.
// Historical account-to-transaction mappings remain append-only.
func (b *Builder) indexPurgedAccounts(cfg *ledgerIndexConfig, ledger string, accounts []string) error {
	if cfg == nil || len(accounts) == 0 {
		return nil
	}
	for _, account := range accounts {
		if err := b.indexPurgedAccountMembership(cfg, ledger, account); err != nil {
			return err
		}
		for _, index := range cfg.byCanonical {
			meta, ok := index.GetId().GetKind().(*commonpb.IndexID_Metadata)
			if !ok || meta.Metadata == nil || meta.Metadata.GetTarget() != commonpb.TargetType_TARGET_TYPE_ACCOUNT {
				continue
			}
			key := meta.Metadata.GetKey()
			current, pending := b.versionFor(ledger, indexes.Canonical(index.GetId()))
			if !cfg.initialBackfill && current == 0 && pending != 0 {
				// Ordered backfill still needs this reverse value to close an
				// earlier lifetime. It will replay this purge before promotion.
				continue
			}
			if err := b.dualDeleteMetadataEntry(b.kb, ledger, readstore.NamespaceAccount, key,
				commonpb.TargetType_TARGET_TYPE_ACCOUNT, []byte(account),
				func(version uint32) []byte {
					return readstore.AccountReverseMapKeyV(b.kb, ledger, account, key, version)
				}); err != nil {
				return err
			}
		}
	}

	return nil
}

// deleteAccountAssetIndexes clears both projections and their buffered
// membership when an index or historical ledger generation is removed.
func (b *Builder) deleteAccountAssetIndexes(ledger string) error {
	if b.wb == nil || b.wb.Batch() == nil {
		return errors.New("invariant: deleting account asset indexes without an active readstore batch")
	}
	for _, prefix := range []byte{readstore.PrefixAccountByAsset, readstore.PrefixAssetByAccount} {
		if err := readstore.DeleteLedgerIndexPrefix(b.wb.Batch(), prefix, ledger); err != nil {
			return err
		}
	}
	b.wb.ClearAccountAssetMembership(ledger)

	return nil
}

// clearAccountAssetDedupAfterLedgerDelete lets a same-batch recreate emit
// fresh touch events after the range delete.
func (b *Builder) clearAccountAssetDedupAfterLedgerDelete() {
	b.seenAcctAsset = make(map[string]struct{})
}

// reverseMapValue returns the encoded value the index currently holds for an
// entity+key (its reverse-map entry) — the authoritative target to delete on an
// overwrite. It reads the uncommitted-batch overlay first, then committed state.
// Returns nil when the entity has no current entry. The reverse map is the
// authority for the index's actual encoding, including while a schema rewrite
// is re-encoding entries in the background.
func (b *Builder) reverseMapValue(reverseKey []byte) ([]byte, error) {
	if v, ok := b.wb.ReverseMapOverlay(reverseKey); ok {
		return v, nil
	}

	val, closer, err := b.readStore.DB().Get(reverseKey)
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("reading reverse map: %w", err)
	}

	out := cloneBytes(val)
	_ = closer.Close()

	return out, nil
}

// indexSavedMetadata handles SavedMetadata logs.
func (b *Builder) indexSavedMetadata(
	kb *dal.KeyBuilder,
	cfg *ledgerIndexConfig,
	ledger string,
	sm *commonpb.SavedMetadata,
) error {
	if sm.GetTarget() == nil || len(sm.GetMetadata()) == 0 {
		return nil
	}

	switch t := sm.GetTarget().GetTarget().(type) {
	case *commonpb.Target_Account:
		account := t.Account.GetAddr()

		for key, value := range sm.GetMetadata() {
			if !cfg.isMetadataIndexed(commonpb.TargetType_TARGET_TYPE_ACCOUNT, key) {
				continue
			}

			if err := b.dualWriteMetadataIndex(
				kb,
				ledger, readstore.NamespaceAccount, key,
				commonpb.TargetType_TARGET_TYPE_ACCOUNT,
				value, []byte(account),
				func(version uint32) []byte {
					return readstore.AccountReverseMapKeyV(kb, ledger, account, key, version)
				},
			); err != nil {
				return err
			}
		}
	case *commonpb.Target_TransactionId:
		txID := t.TransactionId
		txIDBytes := make([]byte, 0, 8)
		txIDBytes = readstore.EncodeTxID(txIDBytes, txID)

		for key, value := range sm.GetMetadata() {
			if !cfg.isMetadataIndexed(commonpb.TargetType_TARGET_TYPE_TRANSACTION, key) {
				continue
			}

			if err := b.dualWriteMetadataIndex(
				kb,
				ledger, readstore.NamespaceTransaction, key,
				commonpb.TargetType_TARGET_TYPE_TRANSACTION,
				value, txIDBytes,
				func(version uint32) []byte {
					return readstore.TransactionReverseMapKeyV(kb, ledger, txID, key, version)
				},
			); err != nil {
				return err
			}
		}
	}

	return nil
}

// indexDeletedMetadata handles DeletedMetadata logs.
func (b *Builder) indexDeletedMetadata(
	kb *dal.KeyBuilder,
	cfg *ledgerIndexConfig,
	ledger string,
	dm *commonpb.DeletedMetadata,
) error {
	if dm.GetTarget() == nil {
		return nil
	}

	switch t := dm.GetTarget().GetTarget().(type) {
	case *commonpb.Target_Account:
		if !cfg.isMetadataIndexed(commonpb.TargetType_TARGET_TYPE_ACCOUNT, dm.GetKey()) {
			return nil
		}

		account := t.Account.GetAddr()
		metaKey := dm.GetKey()

		return b.dualDeleteMetadataEntry(
			kb,
			ledger, readstore.NamespaceAccount, metaKey,
			commonpb.TargetType_TARGET_TYPE_ACCOUNT,
			[]byte(account),
			func(version uint32) []byte {
				return readstore.AccountReverseMapKeyV(kb, ledger, account, metaKey, version)
			},
		)
	case *commonpb.Target_TransactionId:
		if !cfg.isMetadataIndexed(commonpb.TargetType_TARGET_TYPE_TRANSACTION, dm.GetKey()) {
			return nil
		}

		txID := t.TransactionId
		txIDBytes := make([]byte, 0, 8)
		txIDBytes = readstore.EncodeTxID(txIDBytes, txID)
		metaKey := dm.GetKey()

		return b.dualDeleteMetadataEntry(
			kb,
			ledger, readstore.NamespaceTransaction, metaKey,
			commonpb.TargetType_TARGET_TYPE_TRANSACTION,
			txIDBytes,
			func(version uint32) []byte {
				return readstore.TransactionReverseMapKeyV(kb, ledger, txID, metaKey, version)
			},
		)
	}

	return nil
}

// cloneBytes returns a copy of the given byte slice.
func cloneBytes(b []byte) []byte {
	c := make([]byte, len(b))
	copy(c, b)

	return c
}

// isExcluded returns true if the (account, asset, color) tuple is in the set.
// All three dimensions matter: one color of an asset can be transient or
// evicted while another color of the same asset stays kept.
func isExcluded(excluded map[domain.AccountAssetKey]struct{}, account, asset, color string) bool {
	if excluded == nil {
		return false
	}

	_, ok := excluded[domain.AccountAssetKey{Account: account, Asset: asset, Color: color}]

	return ok
}
