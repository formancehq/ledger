package state

import (
	"encoding/binary"
	"fmt"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/crypto/keystore"
	"github.com/formancehq/ledger/v3/internal/pkg/bitset"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/proposalpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// AppendLogs appends system logs to the batch.
func AppendLogs(b *dal.WriteSession, logs []*commonpb.Log) error {
	for _, log := range logs {
		b.KeyBuilder.
			PutZonePrefix(dal.ZoneHistory, dal.SubHistoryLog).
			PutUint64(log.GetSequence())

		key := b.KeyBuilder.Consume()

		if err := b.SetProto(key, log); err != nil {
			return fmt.Errorf("inserting system log: %w", err)
		}
	}

	return nil
}

// SaveLedger saves or updates a ledger in the store under the given name.
//
// name is passed explicitly rather than read from info.GetName(): the payload's
// name field is mutable projection data, while the row's key must be the
// ledger's identity. Deriving the key from the payload lets a divergent
// LedgerInfo.name split this global row from the attribute/cache row for the
// same update, which is keyed off the canonical attribute key — and no checker
// pass would catch it, since they all re-derive the name from the payload.
// Callers pass the identity they were given: the canonical attribute key on the
// Merge path, the log-replayed name during a rebuild.
func SaveLedger(b *dal.WriteSession, name string, info *commonpb.LedgerInfo) error {
	b.KeyBuilder.
		PutZonePrefix(dal.ZoneGlobal, dal.SubGlobLedgerInfo).
		PutLedgerName(name)

	err := b.SetProto(b.KeyBuilder.Consume(), info)
	if err != nil {
		return fmt.Errorf("inserting ledger info: %w", err)
	}

	return nil
}

// StoreNextLedgerID persists the next ledger ID counter to Pebble.
func StoreNextLedgerID(b *dal.WriteSession, nextID uint32) error {
	b.KeyBuilder.PutZonePrefix(dal.ZoneGlobal, dal.SubGlobNextLedgerID)

	var buf [4]byte
	binary.BigEndian.PutUint32(buf[:], nextID)

	return b.SetBytes(b.KeyBuilder.Consume(), buf[:])
}

// appendAuditEntries appends audit entries to the batch.
//
// AuditEntry is the unit of the audit hash chain, so its persisted bytes
// are marshalled deterministically (MarshalDeterministicVT sorts the
// AuditFailure.context map keys). The hash chain itself is independent —
// it consumes BuildHashedHeaderPayload, which already canonicalises field
// order — but locking down on-disk byte order on the hash carrier itself
// is defence in depth: a cross-node byte compare on the audit stream
// now functions, and a future tool that reasons about the audit stream
// in bytes does not have to redo the canonicalisation. Log, AuditItem
// (no maps), and AppliedProposal stay on the non-deterministic
// SetProto path — they are not in the chain.
//
// SetProtoDeterministic reuses the session's marshal buffer, so each
// proposal pays one slice grow at most for the audit entry payload.
func appendAuditEntries(b *dal.WriteSession, entries ...*auditpb.AuditEntry) error {
	for _, entry := range entries {
		b.KeyBuilder.
			PutZonePrefix(dal.ZoneHistory, dal.SubHistoryAudit).
			PutUint64(entry.GetSequence())

		if err := b.SetProtoDeterministic(b.KeyBuilder.Consume(), entry); err != nil {
			return fmt.Errorf("inserting audit entry: %w", err)
		}
	}

	return nil
}

// appendAppliedProposal writes a Proposal side-effect record to the batch.
// Key format: [ZoneHistory][SubHistoryAppliedProposal][sequence BE 8]. Called only
// on the success path; failed proposals do not emit one so the index builder
// can rely on a 1:1 mapping with AuditEntry on the success path.
//
// AppliedProposal carries a map (TransientVolumes) so two nodes will
// persist byte-divergent Cold-zone entries for the same proposal. This
// matches the existing Cold-zone contract: Log payloads (metadata maps,
// etc.) and AuditEntry (AuditFailure.context map) are also marshalled
// non-deterministically via SetProto. Cross-node authenticity goes
// through the audit hash chain, not byte equality of Cold-zone keys.
// Locking AppliedProposal alone behind MarshalDeterministicVT would
// create a two-speed standard without buying anything as long as the
// other Cold-zone writes stay non-deterministic.
func appendAppliedProposal(b *dal.WriteSession, applied *proposalpb.AppliedProposal) error {
	b.KeyBuilder.
		PutZonePrefix(dal.ZoneHistory, dal.SubHistoryAppliedProposal).
		PutUint64(applied.GetSequence())

	if err := b.SetProto(b.KeyBuilder.Consume(), applied); err != nil {
		return fmt.Errorf("inserting applied proposal entry: %w", err)
	}

	return nil
}

// AppendAuditItems appends per-order audit items to the batch.
// Key format: [ZoneHistory][SubHistoryAuditItem][audit_sequence BE 8][order_index BE 4].
func appendAuditItems(b *dal.WriteSession, auditSequence uint64, items ...*auditpb.AuditItem) error {
	for _, item := range items {
		b.KeyBuilder.
			PutZonePrefix(dal.ZoneHistory, dal.SubHistoryAuditItem).
			PutUint64(auditSequence).
			PutUint32(item.GetOrderIndex())

		err := b.SetProto(b.KeyBuilder.Consume(), item)
		if err != nil {
			return fmt.Errorf("inserting audit item: %w", err)
		}
	}

	return nil
}

// SaveSigningKey stores an Ed25519 public key in the batch.
// The value format is [publicKey (32 bytes)][parentKeyID (UTF-8 variable)].
// Backward-compatible: existing 32-byte values are treated as root keys (no parent).
func SaveSigningKey(b *dal.WriteSession, keyID string, publicKey []byte, parentKeyID string) error {
	b.KeyBuilder.PutZonePrefix(dal.ZoneGlobal, dal.SubGlobSigningKeyV2).PutString(keyID)
	if err := b.DeleteKey(b.KeyBuilder.Consume()); err != nil {
		return fmt.Errorf("removing previous versioned signing key: %w", err)
	}
	b.KeyBuilder.
		PutZonePrefix(dal.ZoneGlobal, dal.SubGlobSigningKey).
		PutString(keyID)

	value := publicKey
	if parentKeyID != "" {
		value = make([]byte, len(publicKey)+len(parentKeyID))
		copy(value, publicKey)
		copy(value[len(publicKey):], parentKeyID)
	}

	err := b.SetBytes(b.KeyBuilder.Consume(), value)
	if err != nil {
		return fmt.Errorf("saving signing key: %w", err)
	}

	return nil
}

// SaveVersionedSigningKey stores a non-Ed25519 key under a separate global
// prefix. No current admission path can call this: Ed25519 is the only enabled
// algorithm. A future rollout must upgrade every voter before admitting such
// keys, since an older FSM does not understand this prefix or its audit hash.
func SaveVersionedSigningKey(b *dal.WriteSession, keyID string, key keystore.PublicKey, parentKeyID string) error {
	value, err := keystore.EncodeVersionedRow(key, parentKeyID)
	if err != nil {
		return fmt.Errorf("encoding versioned signing key: %w", err)
	}
	b.KeyBuilder.PutZonePrefix(dal.ZoneGlobal, dal.SubGlobSigningKey).PutString(keyID)
	if err := b.DeleteKey(b.KeyBuilder.Consume()); err != nil {
		return fmt.Errorf("removing previous legacy signing key: %w", err)
	}
	b.KeyBuilder.PutZonePrefix(dal.ZoneGlobal, dal.SubGlobSigningKeyV2).PutString(keyID)
	if err := b.SetBytes(b.KeyBuilder.Consume(), value); err != nil {
		return fmt.Errorf("saving versioned signing key: %w", err)
	}

	return nil
}

// DeleteSigningKey removes a signing key from the batch.
func DeleteSigningKey(b *dal.WriteSession, keyID string) error {
	b.KeyBuilder.
		PutZonePrefix(dal.ZoneGlobal, dal.SubGlobSigningKey).
		PutString(keyID)

	err := b.DeleteKey(b.KeyBuilder.Consume())
	if err != nil {
		return fmt.Errorf("deleting signing key: %w", err)
	}
	b.KeyBuilder.PutZonePrefix(dal.ZoneGlobal, dal.SubGlobSigningKeyV2).PutString(keyID)
	if err := b.DeleteKey(b.KeyBuilder.Consume()); err != nil {
		return fmt.Errorf("deleting versioned signing key: %w", err)
	}

	return nil
}

// SaveSigningConfig stores the require-signatures flag in the batch.
func SaveSigningConfig(b *dal.WriteSession, requireSignatures bool) error {
	value := []byte{0x00}
	if requireSignatures {
		value[0] = 0x01
	}

	err := b.SetBytes([]byte{dal.ZoneGlobal, dal.SubGlobSigningConfig}, value)
	if err != nil {
		return fmt.Errorf("saving signing config: %w", err)
	}

	return nil
}

// SaveMaintenanceMode stores the maintenance mode flag in the batch.
func SaveMaintenanceMode(b *dal.WriteSession, enabled bool) error {
	value := []byte{0x00}
	if enabled {
		value[0] = 0x01
	}

	err := b.SetBytes([]byte{dal.ZoneGlobal, dal.SubGlobMaintenanceMode}, value)
	if err != nil {
		return fmt.Errorf("saving maintenance mode: %w", err)
	}

	return nil
}

// SaveClusterState stores the persisted cluster state in the batch.
func saveClusterState(b *dal.WriteSession, state *commonpb.PersistedClusterState) error {
	return b.SetProto([]byte{dal.ZoneGlobal, dal.SubGlobClusterConfig}, state)
}

// SaveClusterPolicy atomically saves the existing policy and detached capabilities.
// The assembled message is a compatibility view, not another stored authority.
func SaveClusterPolicy(b *dal.WriteSession, policy *commonpb.ClusterPolicy) error {
	configuration := policy.CloneVT()
	configuration.CapabilityActivations = nil
	if err := b.SetProto([]byte{dal.ZoneGlobal, dal.SubGlobClusterPolicy}, configuration); err != nil {
		return err
	}
	if err := b.SetProto([]byte{dal.ZoneGlobal, dal.SubGlobCapabilityState}, &commonpb.CapabilityState{Activations: policy.GetCapabilityActivations()}); err != nil {
		return err
	}

	return nil
}

// SaveQueryCheckpointSchedule stores the query checkpoint schedule cron expression in the batch.
func SaveQueryCheckpointSchedule(b *dal.WriteSession, cron string) error {
	err := b.SetBytes([]byte{dal.ZoneGlobal, dal.SubGlobQueryCheckpointSchedule}, []byte(cron))
	if err != nil {
		return fmt.Errorf("saving query checkpoint schedule: %w", err)
	}

	return nil
}

// DeleteQueryCheckpointScheduleFromBatch removes the query checkpoint schedule from the batch.
func DeleteQueryCheckpointScheduleFromBatch(b *dal.WriteSession) error {
	err := b.DeleteKey([]byte{dal.ZoneGlobal, dal.SubGlobQueryCheckpointSchedule})
	if err != nil {
		return fmt.Errorf("deleting query checkpoint schedule: %w", err)
	}

	return nil
}

// SaveReversionWord writes a single bitset word for a ledger.
// Key: [0x03][0x01][ledgerName padded 64B][wordIndex BE 8 bytes] → [uint64 LE 8 bytes].
func SaveReversionWord(b *dal.WriteSession, ledgerName string, wordIndex uint64, value uint64) error {
	b.KeyBuilder.PutZonePrefix(dal.ZonePerLedger, dal.SubPLReversions).
		PutLedgerNameFixed(ledgerName).
		PutUint64(wordIndex)

	if err := b.SetBytes(b.KeyBuilder.Consume(), bitset.MarshalWord(value)); err != nil {
		return fmt.Errorf("saving reversion word %d for ledger %q: %w", wordIndex, ledgerName, err)
	}

	return nil
}

// DeleteReversionsByLedger removes all reversion words for a ledger.
func DeleteReversionsByLedger(b *dal.WriteSession, ledgerName string) error {
	start := buildLedgerScopedPrefix(dal.ZonePerLedger, dal.SubPLReversions, ledgerName)
	end := buildLedgerScopedPrefixSuccessor(dal.ZonePerLedger, dal.SubPLReversions, ledgerName)

	return b.DeleteRangeNoSync(start, end)
}

// buildLedgerScopedPrefix builds [zone][sub][ledgerName padded 64B] for
// range / point operations. The padded name is fixed-width so the comparer
// can split keys at offset 2+LedgerNameFixedSize without parsing.
func buildLedgerScopedPrefix(zone, sub byte, ledgerName string) []byte {
	out := make([]byte, 2+dal.LedgerNameFixedSize)
	out[0] = zone
	out[1] = sub

	copy(out[2:], ledgerName)

	return out
}

// buildLedgerScopedPrefixSuccessor returns the immediate successor of
// buildLedgerScopedPrefix(zone, sub, ledgerName) — used as the exclusive
// upper bound for DeleteRange.
//
// dal.PrefixUpperBound carries through a trailing 0xFF run rather than
// incrementing the last byte blindly. The validation layer rejects names
// containing 0xFF (printable ASCII only), so the carry never fires here, but
// there is no reason for a second definition of the same rule to exist.
func buildLedgerScopedPrefixSuccessor(zone, sub byte, ledgerName string) []byte {
	return dal.PrefixUpperBound(buildLedgerScopedPrefix(zone, sub, ledgerName))
}

// SavePreparedQuery stores a prepared query in the canonical attributes zone.
// The ledger no longer lives on the PreparedQuery value itself, so it is
// encoded in the canonical attribute key provided by the caller.
func SavePreparedQuery(b *dal.WriteSession, ledger string, pq *commonpb.PreparedQuery) error {
	b.KeyBuilder.PutZonePrefix(dal.ZoneAttributes, dal.SubAttrPreparedQuery).
		PutBytes(domain.PreparedQueryKey{LedgerName: ledger, Name: pq.GetName()}.Bytes())

	err := b.SetProto(b.KeyBuilder.Consume(), pq)
	if err != nil {
		return fmt.Errorf("saving prepared query: %w", err)
	}

	return nil
}

// DeletePreparedQuery removes a prepared query from the canonical attributes
// zone. Restore replay uses the same durable key layout as the live writer.
func DeletePreparedQuery(b *dal.WriteSession, ledger, name string) error {
	b.KeyBuilder.PutZonePrefix(dal.ZoneAttributes, dal.SubAttrPreparedQuery).
		PutBytes(domain.PreparedQueryKey{LedgerName: ledger, Name: name}.Bytes())

	if err := b.DeleteKey(b.KeyBuilder.Consume()); err != nil {
		return fmt.Errorf("deleting prepared query: %w", err)
	}

	return nil
}

// SaveQueryCheckpoint stores a query checkpoint state in the batch (Raft-replicated).
func SaveQueryCheckpoint(b *dal.WriteSession, cp *raftcmdpb.QueryCheckpointState) error {
	b.KeyBuilder.PutZonePrefix(dal.ZoneGlobal, dal.SubGlobQueryCheckpoint).
		PutUint64(cp.GetCheckpointId())

	err := b.SetProto(b.KeyBuilder.Consume(), cp)
	if err != nil {
		return fmt.Errorf("saving query checkpoint: %w", err)
	}

	return nil
}

// DeleteQueryCheckpointFromBatch removes a query checkpoint from the batch (Raft-replicated).
func DeleteQueryCheckpointFromBatch(b *dal.WriteSession, checkpointID uint64) error {
	b.KeyBuilder.PutZonePrefix(dal.ZoneGlobal, dal.SubGlobQueryCheckpoint).
		PutUint64(checkpointID)

	err := b.DeleteKey(b.KeyBuilder.Consume())
	if err != nil {
		return fmt.Errorf("deleting query checkpoint: %w", err)
	}

	return nil
}

// StoreNextQueryCheckpointID writes the next query checkpoint ID as 8-byte big-endian uint64.
func StoreNextQueryCheckpointID(b *dal.WriteSession, id uint64) error {
	value := make([]byte, 8)
	binary.BigEndian.PutUint64(value, id)

	err := b.SetBytes([]byte{dal.ZoneGlobal, dal.SubGlobNextQueryCheckpointID}, value)
	if err != nil {
		return fmt.Errorf("storing next query checkpoint ID: %w", err)
	}

	return nil
}

// SetSinkCursor writes a per-sink events cursor to the batch (Raft-replicated).
func SetSinkCursor(b *dal.WriteSession, sinkName string, sequence uint64) error {
	b.KeyBuilder.PutZonePrefix(dal.ZoneGlobal, dal.SubGlobSinkCursor).
		PutString(sinkName)

	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], sequence)

	err := b.SetBytes(b.KeyBuilder.Consume(), buf[:])
	if err != nil {
		return fmt.Errorf("setting sink cursor: %w", err)
	}

	return nil
}

// SetSinkStatus writes a per-sink status to the batch (Raft-replicated).
func SetSinkStatus(b *dal.WriteSession, status *commonpb.SinkStatus) error {
	b.KeyBuilder.PutZonePrefix(dal.ZoneGlobal, dal.SubGlobSinkStatus).
		PutString(status.GetSinkName())

	err := b.SetProto(b.KeyBuilder.Consume(), status)
	if err != nil {
		return fmt.Errorf("setting sink status: %w", err)
	}

	return nil
}

// ClearSinkStatus removes a per-sink status from the batch.
func ClearSinkStatus(b *dal.WriteSession, sinkName string) error {
	b.KeyBuilder.PutZonePrefix(dal.ZoneGlobal, dal.SubGlobSinkStatus).
		PutString(sinkName)

	err := b.DeleteKey(b.KeyBuilder.Consume())
	if err != nil {
		return fmt.Errorf("clearing sink status: %w", err)
	}

	return nil
}

// SetMirrorSourceHead writes the latest known v2 source log count to the batch (Raft-replicated).
func SetMirrorSourceHead(b *dal.WriteSession, ledgerName string, count uint64) error {
	b.KeyBuilder.PutZonePrefix(dal.ZonePerLedger, dal.SubPLMirrorSourceHead).
		PutLedgerNameFixed(ledgerName)

	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], count)

	err := b.SetBytes(b.KeyBuilder.Consume(), buf[:])
	if err != nil {
		return fmt.Errorf("setting mirror source head: %w", err)
	}

	return nil
}

// SetMirrorStatus writes a per-ledger mirror sync error to the batch.
func SetMirrorStatus(b *dal.WriteSession, ledgerName string, syncErr *commonpb.MirrorSyncError) error {
	b.KeyBuilder.PutZonePrefix(dal.ZonePerLedger, dal.SubPLMirrorStatus).
		PutLedgerNameFixed(ledgerName)

	err := b.SetProto(b.KeyBuilder.Consume(), syncErr)
	if err != nil {
		return fmt.Errorf("setting mirror status: %w", err)
	}

	return nil
}

// ClearMirrorStatus removes a per-ledger mirror sync error from the batch.
func clearMirrorStatus(b *dal.WriteSession, ledgerName string) error {
	b.KeyBuilder.PutZonePrefix(dal.ZonePerLedger, dal.SubPLMirrorStatus).
		PutLedgerNameFixed(ledgerName)

	err := b.DeleteKey(b.KeyBuilder.Consume())
	if err != nil {
		return fmt.Errorf("clearing mirror status: %w", err)
	}

	return nil
}

// SetAppliedIndex writes the last applied Raft index to the batch.
func SetAppliedIndex(b *dal.WriteSession, index uint64) error {
	value := make([]byte, 8)
	binary.BigEndian.PutUint64(value, index)

	return b.SetBytes([]byte{dal.ZoneClusterPersistent, dal.SubGlobLastAppliedIndex}, value)
}

// StoreLastAppliedTimestamp writes the last applied HLC timestamp to the batch.
// Restore replay also uses it to fold post-checkpoint audit timestamps.
func StoreLastAppliedTimestamp(b *dal.WriteSession, timestamp uint64) error {
	value := make([]byte, 8)
	binary.BigEndian.PutUint64(value, timestamp)

	return b.SetBytes([]byte{dal.ZoneGlobal, dal.SubGlobLastAppliedTimestamp}, value)
}

// setLastIdempotencyEvictionCutoff writes the eviction high-water cutoff to the
// batch, atomically with the eviction's key deletions.
func setLastIdempotencyEvictionCutoff(b *dal.WriteSession, cutoffMicros uint64) error {
	value := make([]byte, 8)
	binary.BigEndian.PutUint64(value, cutoffMicros)

	return b.SetBytes([]byte{dal.ZoneGlobal, dal.SubGlobLastIdempotencyEvictionCutoff}, value)
}

// ledgerScopedAttrTypes lists attribute types that use ledger-scoped canonical keys
// (format [ledger padded 64B]...). Used by DeleteLedgerData for per-type range
// deletes.
//
// SubAttrIndex carries ledger-scoped entries (keyed by
// IndexKey{LedgerName, Canonical} where LedgerName is encoded as the same
// 64-byte zero-padded block as the other ledger-scoped keys) alongside
// bucket-scoped audit entries (LedgerName == ""). The range delete here
// targets [SubAttrIndex][ledgerName padded 64B] → its byte-successor, so only
// the ledger-scoped half of the registry is purged — the bucket-scoped slot
// (empty LedgerName) lives under a distinct all-zero 64B prefix and is
// unreachable from a non-empty ledger name's range. processDeleteLedger also
// clears the cache-resident entries up-front for immediate visibility; without
// the Pebble-level range delete here, entries evicted from the cache before
// deletion would survive the purge (PR #453 review).
var ledgerScopedAttrTypes = []byte{
	dal.SubAttrVolume,
	dal.SubAttrMetadata,
	dal.SubAttrTransaction,
	dal.SubAttrReference,
	dal.SubAttrLedgerMetadata,
	dal.SubAttrNumscriptVersion,
	dal.SubAttrNumscriptContent,
	dal.SubAttrPreparedQuery,
	dal.SubAttrIndex,
}

// DeleteLedgerData removes all per-ledger data from Pebble for the given ledger.
// This performs per-type range deletes on:
//   - Attributes zone (0xF1): one range delete per ledger-scoped attribute type
//   - Prepared queries: range delete for [zone][sub][ledgerName padded 64B]
//   - Reversions: range delete for [zone][sub][ledgerName padded 64B]
//   - Point deletes: mirror source head, mirror status
//
// LedgerInfo and Boundaries are NOT deleted here — LedgerInfo is kept for "ledger deleted"
// responses, and Boundaries are handled separately via Attribute.Delete.
func DeleteLedgerData(b *dal.WriteSession, ledgerName string) error {
	// Per-type range deletes: [0xF1][attrType][ledgerName padded] -> successor.
	for _, attrType := range ledgerScopedAttrTypes {
		start := buildLedgerScopedPrefix(dal.ZoneAttributes, attrType, ledgerName)
		end := buildLedgerScopedPrefixSuccessor(dal.ZoneAttributes, attrType, ledgerName)

		if err := b.DeleteRange(start, end, nil); err != nil {
			return fmt.Errorf("deleting ledger attributes (type=0x%02x) for ledger %q: %w", attrType, ledgerName, err)
		}
	}

	// Range delete for per-ledger system keys scoped by [zone][sub][ledgerName padded].
	for _, sub := range []byte{dal.SubPLPreparedQuery, dal.SubPLReversions} {
		start := buildLedgerScopedPrefix(dal.ZonePerLedger, sub, ledgerName)
		end := buildLedgerScopedPrefixSuccessor(dal.ZonePerLedger, sub, ledgerName)

		if err := b.DeleteRange(start, end, nil); err != nil {
			return fmt.Errorf("deleting per-ledger keys sub=0x%02x for ledger %q: %w", sub, ledgerName, err)
		}
	}

	// Point deletes for per-ledger keys (keyed by [zone][sub][ledgerName padded]).
	for _, sub := range []byte{dal.SubPLMirrorSourceHead, dal.SubPLMirrorStatus} {
		key := buildLedgerScopedPrefix(dal.ZonePerLedger, sub, ledgerName)

		if err := b.DeleteKey(key); err != nil {
			return fmt.Errorf("deleting key sub=0x%02x for ledger %q: %w", sub, ledgerName, err)
		}
	}

	return nil
}
