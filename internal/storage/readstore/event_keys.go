package readstore

import (
	"bytes"
	"encoding/binary"

	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// Event-suffixed read index keys (EN-1748). Metadata, existence, and
// account-by-asset indexes share the suffix encoding and operation bytes.
//
// The metadata value index is stored as an append-only event log so that a
// reader pinned at an applied sequence reconstructs the exact membership at
// that sequence from any snapshot taken at or past it. Every mutation
// appends an event key
//
//	[prefix][encodedValue][entity]\x00[raftSeq BE 8][op 1]
//
// where op is ADD or DEL. Two invariants make reads exact at any pinned
// sequence P:
//
//  1. Every transition AWAY from a value deposits a DEL event in THAT value's
//     own key range. The question "does entity E match value V at P?" is
//     answered entirely inside (V, E)'s event group — the latest event with
//     seq <= P decides (ADD: yes; DEL or none: no). Ranges never consult each
//     other, so iteration stays a plain ordered scan.
//  2. Events are immutable once written. A reader that pinned P before a later
//     event was appended simply ignores it (seq > P); a background GC reclaims
//     superseded events only below the read-lease watermark (see read_lease.go
//     and event_gc.go).
//
// The \x00 terminator after the entity is load-bearing: entities are
// variable-length, and without a terminator the seq bytes of entity "a" would
// interleave with the events of entity "ab". Entity IDs cannot contain NUL
// (account addresses are [a-zA-Z0-9:_-]+; transaction ids are their fixed
// 8-byte encoding, terminated uniformly for one parse rule).
const (
	// IndexEventDel orders before IndexEventAdd so that an ADD and a
	// DEL carrying the same sequence (impossible today — one log cannot both
	// add and remove the same (value, entity) — but cheap to make total)
	// resolve to ADD.
	IndexEventDel byte = 0x00
	IndexEventAdd byte = 0x01

	// indexEventSuffixLen is the fixed tail after the entity terminator:
	// 8 bytes of big-endian raft sequence plus the op byte.
	indexEventSuffixLen = 9

	// indexEventTerminator separates the variable-length entity from the
	// fixed event suffix.
	indexEventTerminator byte = 0x00
)

// validEventOp reports whether op is one this package writes. Anything else in
// that byte is a corrupt or foreign key: readers must refuse it rather than
// fold it into the DEL arm of an `op == IndexEventAdd` test, which would
// silently drop matching entities.
func validEventOp(op byte) bool {
	return op == IndexEventAdd || op == IndexEventDel
}

// MetadataIndexEventKeyV builds one event key. Layout mirrors
// MetadataIndexKeyV with the entity terminated and the (seq, op) suffix
// appended.
func MetadataIndexEventKeyV(
	kb *dal.KeyBuilder,
	ledgerName string,
	ns, metadataKey string,
	version uint32,
	encodedValue []byte,
	entityID []byte,
	seq uint64,
	op byte,
) []byte {
	return kb.Reset().
		PutByte(PrefixMetadataIndex).
		PutLedgerNameFixed(ledgerName).
		PutNamespace(ns).
		PutStringNull(metadataKey).
		PutUint32(version).
		PutBytes(encodedValue).
		PutBytes(entityID).
		PutByte(indexEventTerminator).
		PutUint64(seq).
		PutByte(op).
		Consume()
}

// EntityExistsEventKeyV builds one existence event key. Layout mirrors
// EntityExistsKeyV with the entity terminated and the (seq, op) suffix
// appended; the nullFlag byte plays the encoded-value role, so an entity
// moving between null and non-null tombstones the flag range it leaves.
func EntityExistsEventKeyV(
	kb *dal.KeyBuilder,
	ledgerName string,
	ns, metaKey string,
	version uint32,
	isNull bool,
	entityID []byte,
	seq uint64,
	op byte,
) []byte {
	nullFlag := EntityExistsNonNull
	if isNull {
		nullFlag = EntityExistsNull
	}

	return kb.Reset().
		PutByte(PrefixEntityExists).
		PutLedgerNameFixed(ledgerName).
		PutNamespace(ns).
		PutStringNull(metaKey).
		PutUint32(version).
		PutByte(nullFlag).
		PutBytes(entityID).
		PutByte(indexEventTerminator).
		PutUint64(seq).
		PutByte(op).
		Consume()
}

// AccountByAssetEventKey records that a posting left the account's
// (asset, color) volume cell held (ADD) or evicted (DEL) at seq. The group is
// the cell, account\x00color; an account matches while any of its cells for
// the asset is held. Colors, like accounts, never contain NUL.
//
// [0x0C][ledger 64B][assetBase\x00][precision][account\x00][color\x00][seq BE8][op].
func AccountByAssetEventKey(kb *dal.KeyBuilder, ledgerName, assetBase string, precision uint8, account, color string, seq uint64, op byte) []byte {
	return kb.Reset().
		PutByte(PrefixAccountByAsset).
		PutLedgerNameFixed(ledgerName).
		PutStringNull(assetBase).
		PutByte(precision).
		PutStringNull(account).
		PutStringNull(color).
		PutUint64(seq).
		PutByte(op).
		Consume()
}

// AssetByAccountPrefix bounds reverse membership lookup to one account.
func AssetByAccountPrefix(kb *dal.KeyBuilder, ledgerName, account string) []byte {
	return kb.Reset().PutByte(PrefixAssetByAccount).PutLedgerNameFixed(ledgerName).
		PutStringNull(account).Snapshot()
}

// AssetByAccountEventKey mirrors an account-by-asset event under an
// account-first key. Its group is assetBase\x00precision\x00color\x00.
func AssetByAccountEventKey(kb *dal.KeyBuilder, ledgerName, account, assetBase string, precision uint8, color string, seq uint64, op byte) []byte {
	return kb.Reset().PutByte(PrefixAssetByAccount).PutLedgerNameFixed(ledgerName).
		PutStringNull(account).PutStringNull(assetBase).PutByte(precision).
		PutStringNull(color).PutUint64(seq).PutByte(op).Consume()
}

// accountOfAssetCell returns the account of an account-by-asset event group
// (account\x00color), or false when the group lacks the color separator.
func accountOfAssetCell(group []byte) ([]byte, bool) {
	i := bytes.IndexByte(group, indexEventTerminator)
	if i <= 0 {
		return nil, false
	}

	return group[:i], true
}

// accountAssetCellPinBound is the exclusive upper bound of a cell's events at
// or below pin: both event ops sort below it.
func accountAssetCellPinBound(prefix, cell []byte, pin uint64) []byte {
	key := make([]byte, 0, len(prefix)+len(cell)+1+indexEventSuffixLen)
	key = append(key, prefix...)
	key = append(key, cell...)
	key = append(key, indexEventTerminator)
	key = binary.BigEndian.AppendUint64(key, pin)

	return append(key, IndexEventAdd+1)
}

// accountAssetSkipKey sorts after every event of an account or of one cell,
// and before any account or color that extends it: accounts and colors
// contain no byte at or below 0x01.
func accountAssetSkipKey(prefix, accountOrCell []byte) []byte {
	key := make([]byte, 0, len(prefix)+len(accountOrCell)+1)
	key = append(key, prefix...)
	key = append(key, accountOrCell...)

	return append(key, indexEventTerminator+1)
}

// accountAssetStartKey sorts at or before every event of an account or of one
// cell, and after every key of the preceding one.
func accountAssetStartKey(prefix, accountOrCell []byte) []byte {
	key := make([]byte, 0, len(prefix)+len(accountOrCell)+1)
	key = append(key, prefix...)
	key = append(key, accountOrCell...)

	return append(key, indexEventTerminator)
}
