package readstore

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"

	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// WriteBatch buffers Pebble write operations using a dal.WriteSession.
type WriteBatch struct {
	batch *dal.WriteSession
	count int // number of operations buffered

	// eventZones records which append-only event keyspaces this batch actually
	// wrote. The indexbuilder snapshots it immediately before Flush and advances
	// its in-memory GC write epochs only after the commit succeeds.
	eventZones          EventZoneMask
	assetCellEvents     map[string]map[string]map[AccountAssetCell][]accountAssetBatchEvent
	deletedAssetLedgers map[string]bool
	assetCellPrunes     map[string]map[string]assetCellPrune

	// rmapOverlay is a read-your-writes view of the reverse-map mutations made in
	// the current (uncommitted) batch: reverseKey -> encoded value last written
	// (nil = deleted). It is reset by Init so it always matches the bound batch,
	// and is written by ReplaceMetadataIndex/DeleteMetadataEntryWithPrevious
	// themselves — so a reverse-map write that is not mirrored is unrepresentable.
	// Callers resolve the index's current value for a key via ReverseMapOverlay
	// (uncommitted batch) before falling back to committed state.
	rmapOverlay map[string][]byte

	// rmapDeletedRanges records reverse-map range tombstones queued in this
	// batch. It lets point lookups observe a field purge even when the matching
	// row exists only in committed state and therefore has no exact overlay row.
	rmapDeletedRanges []reverseMapDeletedRange

	// eventSeq is the raft sequence stamped onto event keys, set by
	// the caller per folded log (SetEventSequence). Zero means unset — event
	// writes fail loudly rather than stamping a stale or absent sequence.
	eventSeq uint64
}

type reverseMapDeletedRange struct {
	start []byte
	end   []byte
}

// EventZoneMask identifies append-only event keyspaces dirtied by a WriteBatch.
// It is intentionally opaque: callers query membership by read-store prefix so
// the bit representation cannot leak into scheduler state.
type EventZoneMask uint8

const (
	eventZoneMetadataIndex EventZoneMask = 1 << iota
	eventZoneEntityExists
	eventZoneAccountByAsset
	eventZoneAssetByAccount
)

// Has reports whether the batch appended an event in zone.
func (m EventZoneMask) Has(zone byte) bool {
	switch zone {
	case PrefixMetadataIndex:
		return m&eventZoneMetadataIndex != 0
	case PrefixEntityExists:
		return m&eventZoneEntityExists != 0
	case PrefixAccountByAsset:
		return m&eventZoneAccountByAsset != 0
	case PrefixAssetByAccount:
		return m&eventZoneAssetByAccount != 0
	default:
		return false
	}
}

// SetEventSequence declares the raft sequence for subsequent event writes. The fold sets it once per log before
// dispatching; the schema-rewrite backfill sets it to the FSM handle's
// applied sequence for the scan batch.
func (wb *WriteBatch) SetEventSequence(seq uint64) {
	wb.eventSeq = seq
}

// EventSequence returns the sequence declared for the current fold batch.
func (wb *WriteBatch) EventSequence() uint64 {
	return wb.eventSeq
}

// NewWriteBatch creates a new WriteBatch.
func NewWriteBatch() *WriteBatch {
	return &WriteBatch{}
}

// Init binds the batch to a dal.WriteSession and resets the read-your-writes
// reverse-map overlay. This is the only place a batch is bound, so the overlay
// can never be left stale relative to the batch it tracks.
func (wb *WriteBatch) Init(batch *dal.WriteSession) {
	wb.batch = batch
	wb.count = 0
	wb.rmapOverlay = make(map[string][]byte)
	wb.rmapDeletedRanges = nil
	wb.eventSeq = 0
	wb.eventZones = 0
	wb.assetCellEvents = make(map[string]map[string]map[AccountAssetCell][]accountAssetBatchEvent)
	wb.deletedAssetLedgers = make(map[string]bool)
	wb.assetCellPrunes = make(map[string]map[string]assetCellPrune)
}

// WriteLedgerHistoryState persists the indexbuilder-owned ledger history byte
// through the counted wrapper so a tracker-only fold cannot be mistaken for an
// empty batch and canceled.
func (wb *WriteBatch) WriteLedgerHistoryState(kb *dal.KeyBuilder, ledgerName string, state byte) error {
	return wb.put(LedgerHistoryStateKey(kb, ledgerName), []byte{state})
}

// DeleteLedgerHistoryState removes the current ledger incarnation's tracker.
func (wb *WriteBatch) DeleteLedgerHistoryState(kb *dal.KeyBuilder, ledgerName string) error {
	return wb.del(LedgerHistoryStateKey(kb, ledgerName))
}

// EventZones returns a read-only snapshot of the event keyspaces dirtied by
// successful puts in the current batch.
func (wb *WriteBatch) EventZones() EventZoneMask {
	return wb.eventZones
}

// ReverseMapOverlay returns the encoded value this batch last wrote for
// reverseKey and whether the key was touched in the current batch. A (nil, true)
// result means the key was deleted in this batch; (nil, false) means untouched —
// the caller should consult committed state.
func (wb *WriteBatch) ReverseMapOverlay(reverseKey []byte) ([]byte, bool) {
	v, ok := wb.rmapOverlay[string(reverseKey)]
	if ok {
		return v, true
	}

	for _, v := range slices.Backward(wb.rmapDeletedRanges) {
		deleted := v
		if bytes.Compare(reverseKey, deleted.start) >= 0 && bytes.Compare(reverseKey, deleted.end) < 0 {
			return nil, true
		}
	}

	return nil, false
}

// Batch returns the underlying dal.WriteSession for direct operations (e.g., range deletes).
func (wb *WriteBatch) Batch() *dal.WriteSession {
	return wb.batch
}

// Empty returns true if no operations have been buffered.
func (wb *WriteBatch) Empty() bool {
	return wb.count == 0
}

// Reset clears the batch state.
func (wb *WriteBatch) Reset() {
	wb.batch = nil
	wb.count = 0
	wb.rmapOverlay = nil
	wb.rmapDeletedRanges = nil
	wb.eventSeq = 0
	wb.eventZones = 0
	wb.assetCellEvents = nil
	wb.deletedAssetLedgers = nil
	wb.assetCellPrunes = nil
}

// put sets a key-value pair in the batch.
func (wb *WriteBatch) put(key, value []byte) error {
	if err := wb.batch.SetBytes(key, value); err != nil {
		return err
	}

	wb.count++

	return nil
}

// del deletes a key in the batch.
func (wb *WriteBatch) del(key []byte) error {
	if err := wb.batch.DeleteKey(key); err != nil {
		return err
	}

	wb.count++

	return nil
}

// DeleteReverseMapRange queues a reverse-map range tombstone and mirrors it in
// the batch overlay. Exact rows written before the tombstone become deleted;
// rows written afterwards overwrite that exact overlay entry, matching Pebble's
// batch sequence ordering.
func (wb *WriteBatch) DeleteReverseMapRange(start, end []byte) error {
	if err := wb.batch.DeleteRangeNoSync(start, end); err != nil {
		return err
	}

	wb.count++
	wb.rmapDeletedRanges = append(wb.rmapDeletedRanges, reverseMapDeletedRange{
		start: bytes.Clone(start),
		end:   bytes.Clone(end),
	})

	for key := range wb.rmapOverlay {
		keyBytes := []byte(key)
		if bytes.Compare(keyBytes, start) >= 0 && bytes.Compare(keyBytes, end) < 0 {
			wb.rmapOverlay[key] = nil
		}
	}

	return nil
}

// DeleteLedgerIndexes removes all read index data for ledgerName in this
// batch. The reverse-map range goes through DeleteReverseMapRange, so a
// ReverseMapOverlay lookup later in the same batch reports those rows
// deleted. A Get on committed state cannot see the uncommitted tombstone. A
// same-name ledger recreated in this batch could otherwise read the deleted
// incarnation's value and skip writing an equal value; the tombstone would
// then remove the old row at commit and leave the new ledger without it.
func (wb *WriteBatch) DeleteLedgerIndexes(ledgerName string) error {
	for _, prefix := range ledgerScopedPrefixes {
		start, end := ledgerPrefixRange(prefix, ledgerName)

		if len(prefix) == 1 && prefix[0] == PrefixReverseMap {
			if err := wb.DeleteReverseMapRange(start, end); err != nil {
				return fmt.Errorf("deleting readstore prefix %x for ledger %q: %w", prefix, ledgerName, err)
			}

			continue
		}

		if err := wb.batch.DeleteRangeNoSync(start, end); err != nil {
			return fmt.Errorf("deleting readstore prefix %x for ledger %q: %w", prefix, ledgerName, err)
		}

		wb.count++
	}
	wb.ClearAccountAssetMembership(ledgerName)

	return nil
}

// ClearAccountAssetMembership masks committed and buffered membership after
// both account-asset ranges are tombstoned in this batch.
func (wb *WriteBatch) ClearAccountAssetMembership(ledgerName string) {
	// A same-batch recreation must not inherit membership from the deleted
	// incarnation through the uncommitted reverse-event overlay.
	delete(wb.assetCellEvents, ledgerName)
	delete(wb.assetCellPrunes, ledgerName)
	wb.deletedAssetLedgers[ledgerName] = true
}

// Flush commits the batch and resets state.
func (wb *WriteBatch) Flush() error {
	if wb.batch == nil {
		return nil
	}

	err := wb.batch.Commit()
	wb.batch = nil
	wb.count = 0
	wb.rmapOverlay = nil
	wb.eventZones = 0
	wb.assetCellEvents = nil
	wb.deletedAssetLedgers = nil
	wb.assetCellPrunes = nil
	wb.rmapDeletedRanges = nil

	return err
}

// --- High-level write helpers ---

// WriteAccountTxMapping records that a transaction involves an account (any role).
func (wb *WriteBatch) WriteAccountTxMapping(kb *dal.KeyBuilder, ledgerName string, account string, txID uint64) error {
	key := AccountTxKey(kb, PrefixAccountTx, ledgerName, account, txID)

	return wb.put(key, nil)
}

// WriteSourceAccountTxMapping records that an account is a source in a transaction.
func (wb *WriteBatch) WriteSourceAccountTxMapping(kb *dal.KeyBuilder, ledgerName string, account string, txID uint64) error {
	key := AccountTxKey(kb, PrefixSourceAccountTx, ledgerName, account, txID)

	return wb.put(key, nil)
}

// WriteDestinationAccountTxMapping records that an account is a destination in a transaction.
func (wb *WriteBatch) WriteDestinationAccountTxMapping(kb *dal.KeyBuilder, ledgerName string, account string, txID uint64) error {
	key := AccountTxKey(kb, PrefixDestinationAccountTx, ledgerName, account, txID)

	return wb.put(key, nil)
}

// WriteAccountByAssetIndex appends an ADD (cell held) or DEL (cell evicted)
// event for one (account, asset, color) volume cell at the declared sequence.
// Historical backfill may append an earlier sequence after a live fold; event
// resolution at the pin handles either write order without a committed Get.
func (wb *WriteBatch) WriteAccountByAssetIndex(kb *dal.KeyBuilder, ledgerName, account, color, assetBase string, precision uint8, op byte) error {
	if err := wb.WriteAccountByAssetForwardEvent(kb, ledgerName, account, color, assetBase, precision, op); err != nil {
		return err
	}
	seq := wb.EventSequence()
	if err := wb.put(AssetByAccountEventKey(kb, ledgerName, account, assetBase, precision, color, seq, op), nil); err != nil {
		return err
	}
	wb.eventZones |= eventZoneAccountByAsset
	wb.eventZones |= eventZoneAssetByAccount
	wb.recordAssetCellEvent(ledgerName, account, assetBase, precision, color, seq, op)

	return nil
}

// WriteAccountByAssetForwardEvent appends query history without reverse
// bookkeeping. While an initial index build is pending, only its ordered
// backfill owns the reverse context needed to reconstruct terminal purges.
func (wb *WriteBatch) WriteAccountByAssetForwardEvent(kb *dal.KeyBuilder, ledgerName, account, color, assetBase string, precision uint8, op byte) error {
	if !validEventOp(op) {
		return fmt.Errorf("invariant: account-by-asset event op %#x", op)
	}
	seq, err := wb.eventSequence()
	if err != nil {
		return err
	}

	key := AccountByAssetEventKey(kb, ledgerName, assetBase, precision, account, color, seq, op)
	if err := wb.put(key, nil); err != nil {
		return err
	}
	wb.eventZones |= eventZoneAccountByAsset

	return nil
}

// InsertMetadataIndexV inserts a metadata index entry at an explicit
// forward-encoding version when the caller's lifecycle contract guarantees
// that (entity, metadataKey, version) has no prior entry. It deliberately
// emits no delete event and still writes the reverse-map overlay, so a later
// mutation in the same batch can resolve this insert through
// ReverseMapOverlay.
//
// Callers that cannot prove absence must use ReplaceMetadataIndexV with the
// authoritative old encoded value instead.
func (wb *WriteBatch) InsertMetadataIndexV(
	kb *dal.KeyBuilder,
	reverseKey []byte,
	ledgerName string, ns, metadataKey string,
	version uint32,
	encodedValue, entityID []byte,
) error {
	return wb.ReplaceMetadataIndexV(
		kb,
		reverseKey,
		ledgerName, ns, metadataKey,
		version,
		encodedValue, nil, entityID,
	)
}

// ReplaceMetadataIndexV replaces a metadata index entry at an explicit
// forward-encoding version. The reverseKey is supplied by the caller so
// dual-write call sites can target distinct rmap rows for v_current and
// v_pending. The old encoded value is the entry currently in the index
// (typically looked up via reverseMapValue on the indexer hot path; nil
// means "no prior entry to delete").
func (wb *WriteBatch) ReplaceMetadataIndexV(
	kb *dal.KeyBuilder,
	reverseKey []byte,
	ledgerName string, ns, metadataKey string,
	version uint32,
	newEncodedValue, oldEncodedValue, entityID []byte,
) error {
	// Same encoded value re-set: membership is identical at every pin and
	// the rmap row already holds newEncodedValue, so there is nothing to
	// write. Load-bearing for the schema rewrite racing a live dual-write
	// at the same sequence — a same-seq DEL cannot win against the
	// standing ADD (op ordering), so it must not be emitted.
	if bytes.Equal(oldEncodedValue, newEncodedValue) {
		return nil
	}

	nullFlagChanged := oldEncodedValue == nil ||
		isNullEncoded(oldEncodedValue) != isNullEncoded(newEncodedValue)

	if oldEncodedValue != nil {
		if err := wb.appendMetadataIndexEvent(kb, ledgerName, ns, metadataKey, version, oldEncodedValue, entityID, IndexEventDel); err != nil {
			return err
		}

		if nullFlagChanged {
			if err := wb.appendEntityExistsEvent(kb, ledgerName, ns, metadataKey, version, isNullEncoded(oldEncodedValue), entityID, IndexEventDel); err != nil {
				return err
			}
		}
	}

	if err := wb.appendMetadataIndexEvent(kb, ledgerName, ns, metadataKey, version, newEncodedValue, entityID, IndexEventAdd); err != nil {
		return err
	}

	if nullFlagChanged {
		if err := wb.appendEntityExistsEvent(kb, ledgerName, ns, metadataKey, version, isNullEncoded(newEncodedValue), entityID, IndexEventAdd); err != nil {
			return err
		}
	}

	if err := wb.put(reverseKey, newEncodedValue); err != nil {
		return err
	}

	wb.rmapOverlay[string(reverseKey)] = bytes.Clone(newEncodedValue)

	return nil
}

// DeleteMetadataEntryWithPreviousV removes both the forward index and the
// reverse-map entry for a metadata key on a specific entity at an explicit
// forward-encoding version.
func (wb *WriteBatch) DeleteMetadataEntryWithPreviousV(
	kb *dal.KeyBuilder,
	reverseKey []byte,
	ledgerName string, ns, metadataKey string,
	version uint32,
	oldEncodedValue, entityID []byte,
) error {
	if oldEncodedValue != nil {
		if err := wb.appendMetadataIndexEvent(kb, ledgerName, ns, metadataKey, version, oldEncodedValue, entityID, IndexEventDel); err != nil {
			return err
		}

		if err := wb.appendEntityExistsEvent(kb, ledgerName, ns, metadataKey, version, isNullEncoded(oldEncodedValue), entityID, IndexEventDel); err != nil {
			return err
		}
	}

	if err := wb.del(reverseKey); err != nil {
		return err
	}

	wb.rmapOverlay[string(reverseKey)] = nil

	return nil
}

// WriteTransactionReferenceIndex inserts an entry in the transaction reference index.
func (wb *WriteBatch) WriteTransactionReferenceIndex(kb *dal.KeyBuilder, ledgerName string, reference string, txID uint64) error {
	key := TransactionReferenceKey(kb, ledgerName, reference, txID)

	return wb.put(key, nil)
}

// WriteTransactionTimestampIndex inserts an entry in the transaction timestamp index.
func (wb *WriteBatch) WriteTransactionTimestampIndex(kb *dal.KeyBuilder, ledgerName string, timestamp, txID uint64) error {
	key := TransactionTimestampKey(kb, ledgerName, timestamp, txID)

	return wb.put(key, nil)
}

// WriteTransactionInsertedAtIndex inserts an entry in the transaction inserted_at index.
func (wb *WriteBatch) WriteTransactionInsertedAtIndex(kb *dal.KeyBuilder, ledgerName string, timestamp, txID uint64) error {
	key := TransactionInsertedAtKey(kb, ledgerName, timestamp, txID)

	return wb.put(key, nil)
}

// WriteTransactionRevertedAtIndex inserts an entry in the transaction
// reverted_at index. The value is the revert fold's raft sequence: unlike the
// other transaction builtins, this row appears AFTER the transaction's
// creation, so main-store existence proves nothing about it at a pin — the
// stamp is what lets a pinned read exclude a revert that folded past its
// handle (see compileRevertedAtCondition). A transaction reverts at most
// once, so the single write needs no dedup.
func (wb *WriteBatch) WriteTransactionRevertedAtIndex(kb *dal.KeyBuilder, ledgerName string, timestamp, txID uint64) error {
	seq, err := wb.eventSequence()
	if err != nil {
		return err
	}

	key := TransactionRevertedAtKey(kb, ledgerName, timestamp, txID)

	var stamp [8]byte
	binary.BigEndian.PutUint64(stamp[:], seq)

	return wb.put(key, stamp[:])
}

// WriteLedgerLogDateIndex inserts an entry in the per-ledger log date index.
func (wb *WriteBatch) WriteLedgerLogDateIndex(kb *dal.KeyBuilder, ledgerName string, timestamp, logID uint64) error {
	key := LedgerLogDateKey(kb, ledgerName, timestamp, logID)

	return wb.put(key, nil)
}

// WriteLedgerLogIndex inserts an entry in the per-ledger log index.
// The value is the global sequence, encoded as big-endian uint64.
func (wb *WriteBatch) WriteLedgerLogIndex(kb *dal.KeyBuilder, ledgerName string, logID, globalSequence uint64) error {
	key := LedgerLogKey(kb, ledgerName, logID)

	var val [8]byte
	binary.BigEndian.PutUint64(val[:], globalSequence)

	return wb.put(key, val[:])
}

// isNullEncoded returns true if the encoded value starts with TypeTagNull.
func isNullEncoded(encodedValue []byte) bool {
	return len(encodedValue) > 0 && encodedValue[0] == TypeTagNull
}
