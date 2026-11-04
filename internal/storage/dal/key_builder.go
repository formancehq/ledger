package dal

import "encoding/binary"

// InitialBucketID identifies the default bucket in the main store.
const InitialBucketID uint64 = 0

const BucketPrefixSize = 9

// KeyBuilder constructs Pebble keys by appending typed components
// into a reusable byte slice. All write methods return *KeyBuilder for chaining.
type KeyBuilder struct {
	buf []byte
}

// NewKeyBuilder creates a new KeyBuilder with preallocated capacity.
func NewKeyBuilder() *KeyBuilder {
	return &KeyBuilder{buf: make([]byte, 0, 256)}
}

// LedgerKVKey identifies one opaque value within a ledger. The fixed ledger
// prefix also lets ledger deletion remove the complete namespace by range.
func LedgerKVKey(ledger, key string) []byte {
	return NewKeyBuilder().PutDefaultBucketZonePrefix(BucketZonePerLedger, SubPLKV).
		PutLedgerNameFixed(ledger).PutString(key).Build()
}

// Reset clears the builder for reuse.
func (kb *KeyBuilder) Reset() *KeyBuilder {
	kb.buf = kb.buf[:0]

	return kb
}

// PutByte appends a single byte.
func (kb *KeyBuilder) PutByte(value byte) *KeyBuilder {
	kb.buf = append(kb.buf, value)

	return kb
}

// PutBucketPrefix appends [ZoneBucket][bucketID BE8].
func (kb *KeyBuilder) PutBucketPrefix(bucketID uint64) *KeyBuilder {
	kb.buf = AppendBucketPrefix(kb.buf, bucketID)

	return kb
}

// PutBucketZonePrefix appends a bucket envelope and its zone header.
func (kb *KeyBuilder) PutBucketZonePrefix(bucketID uint64, zone, sub byte) *KeyBuilder {
	kb.PutBucketPrefix(bucketID)
	kb.buf = append(kb.buf, zone, sub)

	return kb
}

// PutDefaultBucketZonePrefix appends a zone header inside the default bucket.
func (kb *KeyBuilder) PutDefaultBucketZonePrefix(zone, sub byte) *KeyBuilder {
	return kb.PutBucketZonePrefix(InitialBucketID, zone, sub)
}

// PutBytes appends raw bytes.
func (kb *KeyBuilder) PutBytes(value []byte) *KeyBuilder {
	kb.buf = append(kb.buf, value...)

	return kb
}

// PutString appends a raw string.
func (kb *KeyBuilder) PutString(value string) *KeyBuilder {
	kb.buf = append(kb.buf, value...)

	return kb
}

// PutStringNull appends a string followed by a null terminator.
func (kb *KeyBuilder) PutStringNull(s string) *KeyBuilder {
	kb.buf = append(kb.buf, s...)
	kb.buf = append(kb.buf, 0x00)

	return kb
}

// PutUint64 appends a uint64 in big-endian order.
func (kb *KeyBuilder) PutUint64(v uint64) *KeyBuilder {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], v)
	kb.buf = append(kb.buf, buf[:]...)

	return kb
}

// PutUint32 appends a uint32 in big-endian order.
func (kb *KeyBuilder) PutUint32(v uint32) *KeyBuilder {
	var buf [4]byte
	binary.BigEndian.PutUint32(buf[:], v)
	kb.buf = append(kb.buf, buf[:]...)

	return kb
}

// PutLedgerName appends a ledger name followed by a null terminator.
// Variable-length encoding; used only by paths that do not require a
// fixed-width split (e.g. SaveLedger in the LedgerInfo Pebble row).
func (kb *KeyBuilder) PutLedgerName(name string) *KeyBuilder {
	return kb.PutStringNull(name)
}

// PutLedgerNameFixed appends the ledger name as a zero-padded fixed-width
// block of LedgerNameFixedSize bytes. Required for ledger-scoped Pebble
// keys that the Comparer must split at a constant offset (bloom filter
// prefix, ImmediateSuccessor, range delete bounds). Callers MUST have
// validated the name length upstream — copy() truncates silently here.
func (kb *KeyBuilder) PutLedgerNameFixed(name string) *KeyBuilder {
	var pad [LedgerNameFixedSize]byte

	copy(pad[:], name)
	kb.buf = append(kb.buf, pad[:]...)

	return kb
}

// PutNamespace appends a namespace prefix (e.g., "a:" or "t:").
func (kb *KeyBuilder) PutNamespace(ns string) *KeyBuilder {
	return kb.PutString(ns)
}

// Build returns a copy of the built key and resets the buffer for reuse.
func (kb *KeyBuilder) Build() []byte {
	result := make([]byte, len(kb.buf))
	copy(result, kb.buf)
	kb.buf = kb.buf[:0]

	return result
}

// Consume returns the raw buffer contents and resets for reuse.
// The returned slice shares the builder's backing array and is only valid
// until the next KeyBuilder method call. Use this when the caller will
// copy the key immediately (e.g. Pebble batch.Set copies key+value into
// its repr buffer) to avoid an allocation.
func (kb *KeyBuilder) Consume() []byte {
	result := kb.buf
	kb.buf = kb.buf[:0]

	return result
}

// Snapshot returns a copy of the current key state without resetting.
func (kb *KeyBuilder) Snapshot() []byte {
	result := make([]byte, len(kb.buf))
	copy(result, kb.buf)

	return result
}

// Len returns the current length of the key being built.
func (kb *KeyBuilder) Len() int {
	return len(kb.buf)
}
