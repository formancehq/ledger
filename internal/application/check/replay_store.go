package check

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"os"

	"github.com/cockroachdb/pebble/v2"
	"github.com/holiman/uint256"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// Pebble key prefixes for the replay store.
const (
	replayPrefixVolume      = 'V'
	replayPrefixMetadata    = 'M'
	replayPrefixTransaction = 'T'
	replayPrefixReference   = 'R'
	replayPrefixPersistence = 'P'
)

// Metadata value encoding in the replay store:
// key: [replayPrefixMetadata][canonicalKey]
// value: [flag][optional marshaled MetadataValue]
const (
	metaFlagSet     = 0x00
	metaFlagDeleted = 0x01
)

// Transaction merge op tags — each Merge operand starts with one of these.
const (
	txOpFinalized  = 0x00 // [txOpFinalized][marshaledTransactionState] — output of a previous Finish
	txOpCreate     = 0x01 // [txOpCreate][uint64 seq][uint64 revertsTransaction][uint8 hasTimestamp][uint64 timestamp][uint32 metaLen][meta][uint32 postingsLen][postings]
	txOpRevertedBy = 0x02 // [txOpRevertedBy][uint64 revertTxId][uint8 hasRevertedAt][uint64 revertedAt]
	txOpSetMeta    = 0x03 // [txOpSetMeta][key\x00][marshaledMetadataValue]
	txOpDeleteMeta = 0x04 // [txOpDeleteMeta][key string]
	txOpBatch      = 0x05 // [txOpBatch][(uint32 len)(op)]* — ordered ops deferred by a partial merge (includesBase=false)
	txOpUpdatedAt  = 0x06 // [txOpUpdatedAt][uint64 updatedAt]
	// Metadata ops that also stamp updatedAt when they change the transaction.
	txOpSetMetaStamped    = 0x07 // [txOpSetMetaStamped][uint64 updatedAt][key\x00][marshaledMetadataValue]
	txOpDeleteMetaStamped = 0x08 // [txOpDeleteMetaStamped][uint64 updatedAt][key string]
)

// replayStore is a temporary Pebble DB that stores replay state (volumes,
// metadata, transactions) on disk instead of in memory. This prevents OOM
// with large datasets and uses Pebble merge operators to avoid read-modify-write
// during replay — all writes are append-only.
type replayStore struct {
	db      *pebble.DB
	tempDir string
}

func newReplayStore() (*replayStore, error) {
	dir, err := os.MkdirTemp("", "checker-replay-*")
	if err != nil {
		return nil, fmt.Errorf("creating temp dir: %w", err)
	}

	db, err := pebble.Open(dir, &pebble.Options{
		Logger:       dal.DiscardPebbleLogger(),
		DisableWAL:   true,
		MemTableSize: 16 << 20, // 16 MB
		Merger:       replayMerger,
	})
	if err != nil {
		_ = os.RemoveAll(dir)

		return nil, fmt.Errorf("opening temp pebble: %w", err)
	}

	return &replayStore{db: db, tempDir: dir}, nil
}

func (s *replayStore) Close() error {
	err := s.db.Close()
	_ = os.RemoveAll(s.tempDir)

	return err
}

// replayKey builds a prefixed key: [prefix][canonicalKey].
func replayKey(prefix byte, canonicalKey []byte) []byte {
	key := make([]byte, 1+len(canonicalKey))
	key[0] = prefix
	copy(key[1:], canonicalKey)

	return key
}

// deleteKey issues a Pebble tombstone, refusing the transaction prefix: the tx
// merge operator trusts includesBase to signal a resolvable base, and a
// tombstone under a MERGE falsifies it — Pebble folds MERGE-over-DEL with
// includesBase=true but no base value (kind SETWITHDEL), silently collapsing a
// deferred metadata delete into an empty snapshot. If transaction deletion is
// ever needed, model it as an absolute merge op that resets the accumulator
// (like txOpCreate/txOpFinalized), never as a tombstone.
func (s *replayStore) deleteKey(key []byte) error {
	if len(key) > 0 && key[0] == replayPrefixTransaction {
		return fmt.Errorf("invariant: tombstone on replay transaction key %x would break the txOpBatch deferral", key)
	}

	return s.db.Delete(key, pebble.NoSync)
}

// deleteLedgerData removes every replay row scoped to the ledger, mirroring
// the live apply's same-apply purge (state.DeleteLedgerData): after a
// replayed DeleteLedger the expected projections must be as empty as the
// store. All prefixes use ledger-scoped canonical keys that start with
// the fixed-size padded name block. Range tombstones are safe over the
// transaction MERGE keys: operands below are shadowed, and any post-recreate
// write starts with the absolute txOpCreate operand, so no fold ever needs a
// base from beneath the tombstone.
func (s *replayStore) deleteLedgerData(ledgerName string) error {
	var pad [dal.LedgerNameFixedSize]byte

	copy(pad[:], ledgerName)

	for _, prefix := range []byte{replayPrefixVolume, replayPrefixMetadata, replayPrefixTransaction, replayPrefixReference, replayPrefixPersistence} {
		start := replayKey(prefix, pad[:])
		end := replayKey(prefix, pad[:])
		end[len(end)-1]++

		if err := s.db.DeleteRange(start, end, pebble.NoSync); err != nil {
			return fmt.Errorf("deleting replay rows (prefix=%c) for ledger %q: %w", prefix, ledgerName, err)
		}
	}

	return nil
}

// purgeAccount removes only current primary projections for one account. The
// transaction and reference prefixes are historical evidence and stay intact.
func (s *replayStore) purgeAccount(key domain.AccountKey) error {
	if err := s.deleteKey(replayKey(replayPrefixPersistence, key.Bytes())); err != nil {
		return err
	}
	for _, item := range []struct{ prefix, separator byte }{
		{replayPrefixVolume, dal.CanonicalKeySepVolume},
		{replayPrefixMetadata, dal.CanonicalKeySepMetadata},
	} {
		start := replayKey(item.prefix, append(key.Bytes(), item.separator))
		if err := s.db.DeleteRange(start, dal.PrefixUpperBound(start), pebble.NoSync); err != nil {
			return fmt.Errorf("purging replay account %q projection %c: %w", key.Account, item.prefix, err)
		}
	}

	return nil
}

func (s *replayStore) hasLiveAccountVolume(key domain.AccountKey) (bool, error) {
	prefix := replayKey(replayPrefixVolume, append(key.Bytes(), dal.CanonicalKeySepVolume))
	iter, err := s.db.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: dal.PrefixUpperBound(prefix)})
	if err != nil {
		return false, err
	}
	defer func() { _ = iter.Close() }()
	for iter.First(); iter.Valid(); iter.Next() {
		pair, err := s.GetVolume(iter.Key()[1:])
		if err != nil {
			return false, err
		}
		if pair != nil && pair.GetInput().ToBigInt().Cmp(pair.GetOutput().ToBigInt()) != 0 {
			return true, nil
		}
	}

	return false, iter.Error()
}

// AccountPersistence reads the lifetime mode derived from earlier audited writes.
func (s *replayStore) AccountPersistence(ledger, address string) (commonpb.AccountTypePersistence, bool, error) {
	key := replayKey(replayPrefixPersistence, (domain.AccountKey{LedgerName: ledger, Account: address}).Bytes())
	value, closer, err := s.db.Get(key)
	if errors.Is(err, pebble.ErrNotFound) {
		return commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	defer func() { _ = closer.Close() }()
	if len(value) != 1 || value[0] > byte(commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT) {
		return 0, false, fmt.Errorf("invalid replay account persistence at %x", key)
	}

	return commonpb.AccountTypePersistence(value[0]), true, nil
}

func (s *replayStore) setAccountPersistence(key domain.AccountKey, persistence commonpb.AccountTypePersistence, hasMetadata bool) error {
	if persistence == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
		previous, exists, err := s.AccountPersistence(key.LedgerName, key.Account)
		if err != nil {
			return err
		}
		if exists && previous == commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL {
			persistence = previous
		}
	}

	if persistence == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT && !hasMetadata {
		_, exists, err := s.AccountPersistence(key.LedgerName, key.Account)
		if err != nil || !exists {
			return err
		}
	}

	if persistence < commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL || persistence > commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT {
		return fmt.Errorf("invalid replay account persistence %d", persistence)
	}

	return s.db.Set(replayKey(replayPrefixPersistence, key.Bytes()), []byte{byte(persistence)}, pebble.NoSync)
}

// addVolumeDelta merges a volume delta without reading existing state.
func (s *replayStore) AddVolumeDelta(canonicalKey []byte, inputDelta, outputDelta *big.Int) error {
	key := replayKey(replayPrefixVolume, canonicalKey)

	var u256Input, u256Output uint256.Int

	u256Input.SetFromBig(inputDelta)
	u256Output.SetFromBig(outputDelta)

	pair := &raftcmdpb.VolumePair{
		Input:  commonpb.NewUint256(&u256Input),
		Output: commonpb.NewUint256(&u256Output),
	}

	data, err := pair.MarshalVT()
	if err != nil {
		return fmt.Errorf("marshaling volume delta: %w", err)
	}

	return s.db.Merge(key, data, pebble.NoSync)
}

// getVolume reads the current accumulated volume for a canonical key.
// Returns nil if the key does not exist.
func (s *replayStore) GetVolume(canonicalKey []byte) (*raftcmdpb.VolumePair, error) {
	key := replayKey(replayPrefixVolume, canonicalKey)

	val, closer, err := s.db.Get(key)
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return nil, nil
		}

		return nil, fmt.Errorf("reading volume: %w", err)
	}

	defer func() { _ = closer.Close() }()

	pair := &raftcmdpb.VolumePair{}
	if err := pair.UnmarshalVT(val); err != nil {
		return nil, fmt.Errorf("unmarshaling volume: %w", err)
	}

	return pair, nil
}

// deleteVolume removes a volume entry from the replay store.
func (s *replayStore) DeleteVolume(canonicalKey []byte) error {
	key := replayKey(replayPrefixVolume, canonicalKey)

	return s.deleteKey(key)
}

// moveVolume transfers accumulated volume from oldKey to newKey:
// newVolume += oldVolume, then deletes oldKey.
// If oldKey has no volume, this is a no-op.
func (s *replayStore) MoveVolume(oldCanonicalKey, newCanonicalKey []byte) error {
	oldVol, err := s.GetVolume(oldCanonicalKey)
	if err != nil {
		return err
	}
	if oldVol == nil {
		return nil // nothing to move
	}

	// Add old volume to new key
	inBig := oldVol.GetInput().ToBigInt()
	outBig := oldVol.GetOutput().ToBigInt()

	if err := s.AddVolumeDelta(newCanonicalKey, inBig, outBig); err != nil {
		return err
	}

	return s.DeleteVolume(oldCanonicalKey)
}

// moveMetadata transfers a metadata entry from oldKey to newKey.
// If oldKey has no metadata, this is a no-op.
func (s *replayStore) MoveMetadata(oldCanonicalKey, newCanonicalKey []byte) error {
	oldKey := replayKey(replayPrefixMetadata, oldCanonicalKey)

	val, closer, err := s.db.Get(oldKey)
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return nil // nothing to move
		}

		return fmt.Errorf("reading metadata for move: %w", err)
	}
	valCopy := append([]byte(nil), val...)
	_ = closer.Close()

	newKey := replayKey(replayPrefixMetadata, newCanonicalKey)
	if err := s.db.Set(newKey, valCopy, pebble.NoSync); err != nil {
		return err
	}

	return s.deleteKey(oldKey)
}

// setMetadata stores a metadata value in the replay store (pure write). The
// typed value is kept intact — a marshaled MetadataValue after the flag byte —
// so the compare pass can flag a live row whose type diverges from the log
// (e.g. a bool stored as its string rendering).
func (s *replayStore) SetMetadata(canonicalKey []byte, value *commonpb.MetadataValue) error {
	key := replayKey(replayPrefixMetadata, canonicalKey)

	encoded, err := value.MarshalVT()
	if err != nil {
		return fmt.Errorf("marshaling metadata value: %w", err)
	}

	data := make([]byte, 1+len(encoded))
	data[0] = metaFlagSet
	copy(data[1:], encoded)

	return s.db.Set(key, data, pebble.NoSync)
}

// deleteMetadata marks a metadata key as deleted in the replay store (pure write).
func (s *replayStore) DeleteMetadata(canonicalKey []byte) error {
	key := replayKey(replayPrefixMetadata, canonicalKey)

	return s.db.Set(key, []byte{metaFlagDeleted}, pebble.NoSync)
}

// CreateTransaction records a transaction creation op via merge (no read).
// A 1-byte presence flag distinguishes a nil timestamp from a real
// Timestamp{Data: 0} (Unix epoch) — the FSM persists the latter unchanged,
// so collapsing both to 0 would surface as a CheckStore mismatch.
func (s *replayStore) CreateTransaction(canonicalKey []byte, seq uint64, timestamp *commonpb.Timestamp, metadata map[string]*commonpb.MetadataValue, postings []*commonpb.Posting, revertsTransaction uint64) error {
	key := replayKey(replayPrefixTransaction, canonicalKey)

	var metaBytes []byte
	if len(metadata) > 0 {
		mm := &commonpb.MetadataMap{Values: metadata}

		var err error

		metaBytes, err = mm.MarshalVT()
		if err != nil {
			return fmt.Errorf("marshaling tx metadata: %w", err)
		}
	}

	var postingsBytes []byte
	if len(postings) > 0 {
		// Wrap in a Transaction so vtproto handles the repeated Posting
		// framing for us; only Postings is populated. The container fields
		// (id, timestamp, metadata) stay at zero — the merger only reads
		// GetPostings().
		container := &commonpb.Transaction{Postings: postings}

		var err error

		postingsBytes, err = container.MarshalVT()
		if err != nil {
			return fmt.Errorf("marshaling tx postings: %w", err)
		}
	}

	// [txOpCreate][uint64 seq][uint64 revertsTransaction][uint8 hasTimestamp]
	// [uint64 timestamp.Data][uint32 metaLen][metaBytes][uint32 postingsLen][postingsBytes]
	buf := make([]byte, 1+8+8+1+8+4+len(metaBytes)+4+len(postingsBytes))
	buf[0] = txOpCreate
	binary.BigEndian.PutUint64(buf[1:], seq)
	binary.BigEndian.PutUint64(buf[9:], revertsTransaction)
	if timestamp != nil {
		buf[17] = 1
		binary.BigEndian.PutUint64(buf[18:], timestamp.GetData())
	}

	off := 26
	binary.BigEndian.PutUint32(buf[off:], uint32(len(metaBytes))) // #nosec G115 -- The checker stores a length prefix for a single protobuf record, which is limited to 2 GiB.
	off += 4
	copy(buf[off:], metaBytes)
	off += len(metaBytes)
	binary.BigEndian.PutUint32(buf[off:], uint32(len(postingsBytes))) // #nosec G115 -- The checker stores a length prefix for a single protobuf record, which is limited to 2 GiB.
	off += 4
	copy(buf[off:], postingsBytes)

	return s.db.Merge(key, buf, pebble.NoSync)
}

// SetTransactionReference records an expected reference→txID assignment.
// References are set-once (admission rejects duplicates), so a plain Set is
// the whole merge; compareReferences reads these back against the stored
// SubAttrReference index.
func (s *replayStore) SetTransactionReference(ledgerName, reference string, txID uint64) error {
	key := replayKey(replayPrefixReference, domain.TransactionReferenceKey{LedgerName: ledgerName, Reference: reference}.Bytes())

	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], txID)

	return s.db.Set(key, buf[:], pebble.NoSync)
}

// SetDefaultEnforcementMode is a no-op here because the enforcement mode lives
// on LedgerInfo, not in the attribute merge store. Checker.Check folds the
// update into its expectedEnforcementModes map and compares it separately.
func (s *replayStore) SetDefaultEnforcementMode(_ string, _ commonpb.ChartEnforcementMode) error {
	return nil
}

// setRevertedBy records that a transaction was reverted via merge (no read).
func (s *replayStore) SetRevertedBy(canonicalKey []byte, revertTxID uint64, revertedAt *commonpb.Timestamp) error {
	key := replayKey(replayPrefixTransaction, canonicalKey)

	buf := make([]byte, 1+8+1+8)
	buf[0] = txOpRevertedBy
	binary.BigEndian.PutUint64(buf[1:], revertTxID)
	if revertedAt != nil {
		buf[9] = 1
		binary.BigEndian.PutUint64(buf[10:], revertedAt.GetData())
	}

	return s.db.Merge(key, buf, pebble.NoSync)
}

// SaveTxMetadata records a metadata upsert on a transaction via merge (no
// read). A non-nil updatedAt is stamped by the fold when a key is new or its
// value differs.
func (s *replayStore) SaveTxMetadata(canonicalKey []byte, metadata map[string]*commonpb.MetadataValue, updatedAt *commonpb.Timestamp) error {
	key := replayKey(replayPrefixTransaction, canonicalKey)

	for metaKey, metaValue := range metadata {
		var valueBytes []byte
		if metaValue != nil {
			var err error

			valueBytes, err = metaValue.MarshalVT()
			if err != nil {
				return fmt.Errorf("marshaling metadata value: %w", err)
			}
		}

		buf := make([]byte, 0, 1+8+len(metaKey)+1+len(valueBytes))
		if updatedAt == nil {
			buf = append(buf, txOpSetMeta)
		} else {
			buf = append(buf, txOpSetMetaStamped)
			buf = binary.BigEndian.AppendUint64(buf, updatedAt.GetData())
		}
		buf = append(buf, metaKey...)
		buf = append(buf, 0x00)
		buf = append(buf, valueBytes...)

		if err := s.db.Merge(key, buf, pebble.NoSync); err != nil {
			return err
		}
	}

	return nil
}

// DeleteTxMetadata records a metadata deletion on a transaction via merge (no
// read). A non-nil updatedAt is stamped by the fold when the key exists.
func (s *replayStore) DeleteTxMetadata(canonicalKey []byte, metaKey string, updatedAt *commonpb.Timestamp) error {
	key := replayKey(replayPrefixTransaction, canonicalKey)

	buf := make([]byte, 0, 1+8+len(metaKey))
	if updatedAt == nil {
		buf = append(buf, txOpDeleteMeta)
	} else {
		buf = append(buf, txOpDeleteMetaStamped)
		buf = binary.BigEndian.AppendUint64(buf, updatedAt.GetData())
	}
	buf = append(buf, metaKey...)

	return s.db.Merge(key, buf, pebble.NoSync)
}

// SetTxUpdatedAt records the date of a later change to a transaction via merge (no read).
func (s *replayStore) SetTxUpdatedAt(canonicalKey []byte, updatedAt *commonpb.Timestamp) error {
	key := replayKey(replayPrefixTransaction, canonicalKey)

	buf := make([]byte, 1+8)
	buf[0] = txOpUpdatedAt
	binary.BigEndian.PutUint64(buf[1:], updatedAt.GetData())

	return s.db.Merge(key, buf, pebble.NoSync)
}

// SetMetadataFieldType / RemoveMetadataFieldType are no-ops here: the schema
// lives on LedgerInfo, not in this attribute merge store. The checker re-derives
// the expected schema in the Check() replay loop (as it does for index activity)
// and verifies it against the stored LedgerInfo in compareSchema.
func (s *replayStore) SetMetadataFieldType(string, commonpb.TargetType, string, commonpb.MetadataType) error {
	return nil
}

func (s *replayStore) RemoveMetadataFieldType(string, commonpb.TargetType, string) error {
	return nil
}

// CreateIndex / DropIndex are no-ops here: the checker folds the index
// registry itself (expectedIndexes in the Check() replay loop) and verifies
// it against the stored rows in compareIndexes.
func (s *replayStore) CreateIndex(string, *commonpb.IndexID, *commonpb.Timestamp) error {
	return nil
}

func (s *replayStore) DropIndex(string, *commonpb.IndexID) error {
	return nil
}

// AddAccountType / RemoveAccountType are no-ops here for the same reason as the
// schema callbacks: account types live on LedgerInfo, not in this attribute merge
// store. The checker maintains the account-type chart via ReplayLedgerLog's
// rawLedgerTypes and verifies it against the stored LedgerInfo in
// compareAccountTypes.
func (s *replayStore) AddAccountType(string, *commonpb.AccountType) error {
	return nil
}

func (s *replayStore) RemoveAccountType(string, string) error {
	return nil
}

// newPrefixIter creates a Pebble iterator scoped to a single prefix byte.
func (s *replayStore) newPrefixIter(prefix byte) (*pebble.Iterator, error) {
	return s.db.NewIter(&pebble.IterOptions{
		LowerBound: []byte{prefix},
		UpperBound: []byte{prefix + 1},
	})
}

// --- Merge operators ---

// replayMerger dispatches to volume or transaction merger based on key prefix.
var replayMerger = &pebble.Merger{
	Name: "checker-replay",
	Merge: func(key, value []byte) (pebble.ValueMerger, error) {
		if len(key) == 0 {
			return nil, errors.New("empty key in merge")
		}

		switch key[0] {
		case replayPrefixVolume:
			return newVolumeMerger(value)
		case replayPrefixTransaction:
			return newTxMerger(value)
		default:
			return nil, fmt.Errorf("unexpected merge prefix: %c", key[0])
		}
	},
}

// --- Volume merger: additive accumulation ---

type volumeMerger struct {
	input  big.Int
	output big.Int
}

func newVolumeMerger(value []byte) (*volumeMerger, error) {
	m := &volumeMerger{}

	return m, m.add(value)
}

func (m *volumeMerger) add(value []byte) error {
	var pair raftcmdpb.VolumePair
	if err := pair.UnmarshalVT(value); err != nil {
		return fmt.Errorf("unmarshaling volume in merge: %w", err)
	}

	m.input.Add(&m.input, pair.GetInput().ToBigInt())
	m.output.Add(&m.output, pair.GetOutput().ToBigInt())

	return nil
}

func (m *volumeMerger) MergeNewer(value []byte) error { return m.add(value) }
func (m *volumeMerger) MergeOlder(value []byte) error { return m.add(value) }

func (m *volumeMerger) Finish(_ bool) ([]byte, io.Closer, error) {
	var u256In, u256Out uint256.Int

	u256In.SetFromBig(&m.input)
	u256Out.SetFromBig(&m.output)

	result := &raftcmdpb.VolumePair{
		Input:  commonpb.NewUint256(&u256In),
		Output: commonpb.NewUint256(&u256Out),
	}

	data, err := result.MarshalVT()
	if err != nil {
		return nil, nil, err
	}

	return data, nil, nil
}

// --- Transaction merger: ops-based replay ---

// txMerger accumulates transaction ops in order and resolves them in Finish.
type txMerger struct {
	ops [][]byte // each entry is a raw op: [tag][payload]
}

func newTxMerger(value []byte) (*txMerger, error) {
	m := &txMerger{}
	m.ops = append(m.ops, append([]byte(nil), value...))

	return m, nil
}

func (m *txMerger) MergeNewer(value []byte) error {
	m.ops = append(m.ops, append([]byte(nil), value...))

	return nil
}

func (m *txMerger) MergeOlder(value []byte) error {
	// Prepend — older ops go first.
	m.ops = append([][]byte{append([]byte(nil), value...)}, m.ops...)

	return nil
}

func (m *txMerger) Finish(includesBase bool) ([]byte, io.Closer, error) {
	ops := make([][]byte, 0, len(m.ops))
	if err := flattenTxOps(m.ops, &ops); err != nil {
		return nil, nil, err
	}

	// A partial merge may not include the base value, and a delta op — a metadata
	// delete has no snapshot representation — cannot be resolved without it. Defer by
	// re-emitting the ordered ops; a base-inclusive fold resolves them. This trusts
	// includesBase, which holds only while no tombstone is ever written under the
	// transaction prefix (enforced by deleteKey).
	if !includesBase {
		batch, err := encodeTxBatch(ops)
		if err != nil {
			return nil, nil, err
		}

		return batch, nil, nil
	}

	state := &commonpb.TransactionState{}

	for _, op := range ops {
		switch op[0] {
		case txOpCreate:
			// [txOpCreate][uint64 seq][uint64 revertsTransaction][uint8 hasTimestamp]
			// [uint64 timestamp.Data][uint32 metaLen][metaBytes][uint32 postingsLen][postingsBytes]
			const headerLen = 1 + 8 + 8 + 1 + 8 + 4
			if len(op) < headerLen {
				return nil, nil, fmt.Errorf("txOpCreate too short: %d bytes", len(op))
			}

			state.CreatedByLog = binary.BigEndian.Uint64(op[1:9])
			state.RevertsTransaction = binary.BigEndian.Uint64(op[9:17])

			if op[17] == 1 {
				state.Timestamp = &commonpb.Timestamp{Data: binary.BigEndian.Uint64(op[18:26])}
			}

			metaLen := int(binary.BigEndian.Uint32(op[26:30]))
			off := 30
			if len(op) < off+metaLen+4 {
				return nil, nil, fmt.Errorf("txOpCreate: metadata length %d overruns buffer of %d bytes", metaLen, len(op))
			}

			if metaLen > 0 {
				mm := &commonpb.MetadataMap{}
				if err := mm.UnmarshalVT(op[off : off+metaLen]); err != nil {
					return nil, nil, fmt.Errorf("unmarshaling create metadata: %w", err)
				}

				state.Metadata = mm.GetValues()
			}

			off += metaLen
			postingsLen := int(binary.BigEndian.Uint32(op[off : off+4]))
			off += 4
			if len(op) < off+postingsLen {
				return nil, nil, fmt.Errorf("txOpCreate: postings length %d overruns buffer of %d bytes", postingsLen, len(op))
			}

			if postingsLen > 0 {
				container := &commonpb.Transaction{}
				if err := container.UnmarshalVT(op[off : off+postingsLen]); err != nil {
					return nil, nil, fmt.Errorf("unmarshaling create postings: %w", err)
				}

				state.Postings = container.GetPostings()
			}

		case txOpRevertedBy:
			if len(op) < 9 {
				return nil, nil, fmt.Errorf("txOpRevertedBy too short: %d bytes", len(op))
			}

			state.RevertedByTransaction = binary.BigEndian.Uint64(op[1:9])

			if len(op) >= 18 && op[9] == 1 {
				state.RevertedAt = &commonpb.Timestamp{Data: binary.BigEndian.Uint64(op[10:18])}
			}

		case txOpSetMeta, txOpSetMetaStamped:
			// Wire format: [key\x00][marshaledMetadataValue], after the
			// updatedAt of a stamped op.
			payload, updatedAt, err := splitStampedTxOp(op, txOpSetMetaStamped)
			if err != nil {
				return nil, nil, err
			}

			before, after, ok := bytes.Cut(payload, []byte{0x00})
			if !ok {
				return nil, nil, errors.New("txOpSetMeta missing null separator")
			}

			metaKey := string(before)
			valueBytes := after

			value := &commonpb.MetadataValue{}
			if len(valueBytes) > 0 {
				if err := value.UnmarshalVT(valueBytes); err != nil {
					return nil, nil, fmt.Errorf("unmarshaling set-meta op: %w", err)
				}
			}

			if old, exists := state.GetMetadata()[metaKey]; updatedAt != nil && (!exists || !old.EqualVT(value)) {
				state.UpdatedAt = updatedAt
			}

			if state.Metadata == nil {
				state.Metadata = make(map[string]*commonpb.MetadataValue)
			}

			state.Metadata[metaKey] = value

		case txOpDeleteMeta, txOpDeleteMetaStamped:
			payload, updatedAt, err := splitStampedTxOp(op, txOpDeleteMetaStamped)
			if err != nil {
				return nil, nil, err
			}

			metaKey := string(payload)

			if _, exists := state.GetMetadata()[metaKey]; updatedAt != nil && exists {
				state.UpdatedAt = updatedAt
			}

			delete(state.GetMetadata(), metaKey)

		case txOpUpdatedAt:
			if len(op) < 9 {
				return nil, nil, fmt.Errorf("txOpUpdatedAt too short: %d bytes", len(op))
			}

			state.UpdatedAt = &commonpb.Timestamp{Data: binary.BigEndian.Uint64(op[1:9])}

		case txOpFinalized:
			// A resolved snapshot supersedes every older operand, so reset before
			// ingesting rather than relying on the accumulator being empty:
			// UnmarshalVT into a non-empty message overlays (repeated fields append,
			// maps merge, zero scalars don't clear), so an out-of-order finalized
			// operand would otherwise duplicate postings or resurrect deleted keys.
			state.Reset()
			if err := state.UnmarshalVT(op[1:]); err != nil {
				return nil, nil, fmt.Errorf("unmarshaling finalized tx state: %w", err)
			}

		default:
			return nil, nil, fmt.Errorf("unknown tx op tag: 0x%02x", op[0])
		}
	}

	data, err := state.MarshalVT()
	if err != nil {
		return nil, nil, err
	}

	// Prefix with txOpFinalized so a later fold can re-ingest this resolved snapshot.
	result := make([]byte, 1+len(data))
	result[0] = txOpFinalized
	copy(result[1:], data)

	return result, nil, nil
}

// splitStampedTxOp returns op's payload and, when op carries the stamped tag,
// the updatedAt that precedes the payload.
func splitStampedTxOp(op []byte, stampedTag byte) ([]byte, *commonpb.Timestamp, error) {
	if op[0] != stampedTag {
		return op[1:], nil, nil
	}

	if len(op) < 9 {
		return nil, nil, fmt.Errorf("stamped tx op 0x%02x too short: %d bytes", stampedTag, len(op))
	}

	return op[9:], &commonpb.Timestamp{Data: binary.BigEndian.Uint64(op[1:9])}, nil
}

// flattenTxOps expands any txOpBatch operand into its constituent ops in order,
// so both the fold and the re-emit paths operate on a flat ordered op sequence.
func flattenTxOps(ops [][]byte, out *[][]byte) error {
	for _, op := range ops {
		if len(op) == 0 {
			continue
		}

		if op[0] == txOpBatch {
			sub, err := decodeTxBatch(op)
			if err != nil {
				return err
			}

			if err := flattenTxOps(sub, out); err != nil {
				return err
			}

			continue
		}

		*out = append(*out, op)
	}

	return nil
}

// decodeTxBatch splits a [txOpBatch][(uint32 len)(op)]* buffer into its ops. The
// returned slices alias op's backing array and are read-only.
func decodeTxBatch(op []byte) ([][]byte, error) {
	var ops [][]byte

	buf := op[1:]
	for len(buf) > 0 {
		if len(buf) < 4 {
			return nil, fmt.Errorf("txOpBatch: truncated length prefix, %d bytes left", len(buf))
		}

		n := int(binary.BigEndian.Uint32(buf[:4]))
		buf = buf[4:]
		// A zero-length op would be silently dropped by flattenTxOps — the encoder
		// never frames one, so this is corruption, not a soft skip.
		if n == 0 {
			return nil, errors.New("txOpBatch: zero-length op")
		}
		if len(buf) < n {
			return nil, fmt.Errorf("txOpBatch: op length %d overruns %d remaining bytes", n, len(buf))
		}

		ops = append(ops, buf[:n])
		buf = buf[n:]
	}

	return ops, nil
}

// encodeTxBatch frames ordered ops into a single [txOpBatch][(uint32 len)(op)]* buffer.
func encodeTxBatch(ops [][]byte) ([]byte, error) {
	size := 1
	for _, op := range ops {
		size += 4 + len(op)
	}

	out := make([]byte, 1, size)
	out[0] = txOpBatch

	var lenBuf [4]byte
	for _, op := range ops {
		if len(op) > math.MaxUint32 {
			return nil, fmt.Errorf("txOpBatch: op of %d bytes overflows the uint32 length frame", len(op))
		}

		binary.BigEndian.PutUint32(lenBuf[:], uint32(len(op))) // #nosec G115 -- The preceding check bounds the operation length to uint32.
		out = append(out, lenBuf[:]...)
		out = append(out, op...)
	}

	return out, nil
}
