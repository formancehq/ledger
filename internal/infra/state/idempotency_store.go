package state

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/cockroachdb/pebble/v2"
	"github.com/zeebo/blake3"

	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// HashIdempotencyKey returns a 128-bit hash of the idempotency key string,
// used both as the Pebble key suffix under `[0x05][0x01]` and as the
// in-memory map key.
func HashIdempotencyKey(key string) attributes.U128 {
	h := blake3.Sum256([]byte(key))

	return attributes.U128FromBytes(h[:16])
}

// IdempotencyStore is the in-memory bridge between consecutive proposals.
// It holds recently written idempotency keys so that a key written by
// proposal N is visible to proposal N+1 even if N+1's preload ran before
// N was applied to Pebble.
//
// The map is keyed by the same U128 blake3 hash used as the Pebble key
// suffix. This lets the boot-time RestoreFromStore scan rebuild the map
// directly from `[0x05][0x01]` Pebble entries without needing the original
// caller-supplied string, and keeps lookups O(1) on the hash.
type IdempotencyStore struct {
	entries map[attributes.U128]*commonpb.IdempotencyKeyValue
}

// NewIdempotencyStore creates a new IdempotencyStore.
func NewIdempotencyStore() *IdempotencyStore {
	return &IdempotencyStore{
		entries: make(map[attributes.U128]*commonpb.IdempotencyKeyValue),
	}
}

// Get returns the idempotency value for the given key, if present in the in-memory map.
func (s *IdempotencyStore) Get(key string) (*commonpb.IdempotencyKeyValue, bool) {
	v, ok := s.entries[HashIdempotencyKey(key)]

	return v, ok
}

// Put writes an idempotency key to the in-memory map.
func (s *IdempotencyStore) Put(key string, value *commonpb.IdempotencyKeyValue) {
	s.entries[HashIdempotencyKey(key)] = value
}

// IsExpired reports whether the outcome has reached its frozen expiry as of
// nowMicros. expires_at == 0 means never expires.
func (s *IdempotencyStore) IsExpired(value *commonpb.IdempotencyKeyValue, nowMicros uint64) bool {
	return IdempotencyExpired(value.GetExpiresAt(), nowMicros)
}

// IdempotencyExpired reports whether a frozen outcome with the given absolute
// expires_at has expired as of nowMicros. expires_at == 0 means never expire.
// The expiry is stored per outcome — frozen from the committed policy TTL at
// write time — so this decision reads no node-local configuration and is
// identical on every node. Shared with the backup restore path so its overwrite
// guard uses the same rule as the FSM.
func IdempotencyExpired(expiresAt, nowMicros uint64) bool {
	return expiresAt != 0 && nowMicros >= expiresAt
}

// IdempotencyEvicted reports whether an outcome with the given expires_at has
// been removed by a committed IdempotencyEviction whose high-water cutoff is
// cutoffMicros. It is the same frontier test as IdempotencyExpired but against
// the replicated eviction cutoff (committed FSM state) rather than the HLC —
// which an eviction, being a technical-only proposal, never advances. The
// preload re-injection gate uses this so it identifies an evicted outcome from
// the eviction that removed it, not by inferring expiry from the order clock.
// expires_at == 0 (never-expire) is never evicted.
func IdempotencyEvicted(expiresAt, cutoffMicros uint64) bool {
	return IdempotencyExpired(expiresAt, cutoffMicros)
}

// IdempotencyExpiresAt returns the absolute expiry (HLC micros) an outcome frozen
// at createdAt receives under a policy TTL of ttlMicros. ttlMicros == 0 yields 0
// (never expires); an addition that would overflow uint64 saturates to the
// maximum, keeping the value finite and deterministic on every node.
func IdempotencyExpiresAt(createdAt, ttlMicros uint64) uint64 {
	if ttlMicros == 0 {
		return 0
	}

	expiresAt := createdAt + ttlMicros
	if expiresAt < createdAt {
		return math.MaxUint64
	}

	return expiresAt
}

// Reset clears the in-memory map (used during snapshot restore).
func (s *IdempotencyStore) Reset() {
	s.entries = make(map[attributes.U128]*commonpb.IdempotencyKeyValue)
}

// RestoreFromStore rebuilds the in-memory map from Pebble. It scans every
// entry under `[0x05][0x01]` (the idempotency main-key zone), extracts the
// 16-byte hash from the Pebble key, unmarshals the value, and repopulates the
// map.
//
// No TTL filter is applied: the map MUST be identical across all nodes for
// the same applied index (Cache-is-source-of-authority invariant). A wall-
// clock TTL filter at boot time would yield different maps on nodes that
// restart at different moments. Removing stale entries is exclusively the
// job of the Raft-replicated IdempotencyEviction command, which uses a
// deterministic cutoff embedded in the proposal.
func (s *IdempotencyStore) RestoreFromStore(reader dal.PebbleReader) error {
	iter, err := reader.NewIter(&pebble.IterOptions{
		LowerBound: dal.DefaultBucketKey(dal.BucketZoneIdempotency, dal.SubIdempKeys),
		UpperBound: dal.DefaultBucketKey(dal.BucketZoneIdempotency, dal.SubIdempKeys+1),
	})
	if err != nil {
		return fmt.Errorf("creating idempotency main-key iterator: %w", err)
	}

	defer func() { _ = iter.Close() }()

	// Main key layout: [0x05][0x01][hash 16 bytes] (length = 18).
	const mainKeyLen = 2 + 16

	for iter.First(); iter.Valid(); iter.Next() {
		k := dal.StripBucketPrefix(iter.Key())
		if len(k) != mainKeyLen {
			continue
		}

		value := &commonpb.IdempotencyKeyValue{}
		if err := value.UnmarshalVT(iter.Value()); err != nil {
			return fmt.Errorf("unmarshaling idempotency value: %w", err)
		}

		s.entries[attributes.U128FromBytes(k[2:mainKeyLen])] = value
	}

	if err := iter.Error(); err != nil {
		return fmt.Errorf("iterating idempotency main keys: %w", err)
	}

	return nil
}

// ScanExpiredKeyHashes reads the Pebble time index and returns up to maxKeys
// 16-byte key hashes of entries with expires_at <= cutoffMicros, plus the
// full Pebble time-index key of the last scanned entry.
//
// The FSM encodes the key body as an exact upper bound by the FSM's DeleteRange (via
// lex-next, append 0x00) — bounding only by timestamp is unsafe because
// multiple entries can share the same expires_at: if the scan stops mid-
// timestamp, a timestamp-only upper bound deletes time-index entries whose
// main keys were NOT included in the proposal, orphaning them.
//
// This is called on the leader OUTSIDE the FSM apply path. The returned
// hashes are embedded in the Raft proposal so the FSM apply is write-only.
func (s *IdempotencyStore) ScanExpiredKeyHashes(reader dal.PebbleReader, cutoffMicros uint64, maxKeys int) ([][]byte, []byte, error) {
	iter, err := reader.NewIter(&pebble.IterOptions{
		LowerBound: dal.DefaultBucketKey(dal.BucketZoneIdempotency, dal.SubIdempTimeIdx),
		UpperBound: dal.DefaultBucketKey(dal.BucketZoneIdempotency, dal.SubIdempTimeIdx+1),
	})
	if err != nil {
		return nil, nil, fmt.Errorf("creating idempotency time index iterator: %w", err)
	}

	defer func() { _ = iter.Close() }()

	var (
		hashes         [][]byte
		lastScannedKey []byte
	)

	// Time index key format: [0x05][0x02][expires_at BE 8 bytes][key_hash 16 bytes]
	for iter.First(); iter.Valid(); iter.Next() {
		k := dal.StripBucketPrefix(iter.Key())
		// Minimum key length: 2 (zone+sub) + 8 (expires_at) + 16 (key hash)
		if len(k) < 26 {
			continue
		}

		expiresAt := binary.BigEndian.Uint64(k[2:10])
		if expiresAt > cutoffMicros {
			break // time index is sorted by expiry; all remaining expire later
		}

		hash := make([]byte, 16)
		copy(hash, k[10:26])
		hashes = append(hashes, hash)

		// Copy the 26-byte time-index key body — iter.Key() points into
		// Pebble-owned memory that may be reused on Next().
		lastScannedKey = append(lastScannedKey[:0], k...)

		if len(hashes) >= maxKeys {
			break
		}
	}

	if err := iter.Error(); err != nil {
		return nil, nil, fmt.Errorf("iterating idempotency time index: %w", err)
	}

	return hashes, lastScannedKey, nil
}

// Evict removes expired entries from the in-memory map and issues write-only
// Pebble deletes for the key hashes pre-scanned by the leader.
//
// lastScannedTimeIndexKey is the 26-byte key body of the last entry
// the leader scanned. It bounds the DeleteRange at the key level rather than
// the timestamp level: bounding by timestamp + 1 alone is unsafe because if
// the scan stops mid-timestamp, the unscanned siblings sharing that
// expires_at would have their time-index entry deleted but their main key
// (not in pebbleKeyHashes) would survive — orphaning them forever. The
// DeleteRange upper bound is lex-next(lastScannedTimeIndexKey) which is
// lex-strictly-less than any unscanned sibling.
//
// This is called from the FSM apply path — no Pebble reads occur.
//
// The in-memory map (s.entries) is the source of authority for which hashes
// have already been evicted: cache and Pebble stay in sync (entries enter via
// Put, exit via this Evict, and RestoreFromStore rebuilds the map from
// Pebble). The delete loop skips any hash absent from the map at the start of
// THIS apply — that hash was already evicted by a previous apply, so its main
// key is already tombstoned; re-deleting would be redundant and would over-count
// `evicted`.
//
// This dedup matters because the leader-side scheduler bounds proposeTechnical
// with a context timeout: if Raft accepts a proposal but the FSM apply lags
// past that timeout, the scheduler logs the error and on the next tick
// re-scans the same expired Pebble entries (the first proposal has not yet
// applied), then submits a second proposal with the same hashes. Both apply
// in series; the map gate keeps the second apply a no-op.
func (s *IdempotencyStore) Evict(batch *dal.WriteSession, cutoffMicros uint64, lastScannedTimeIndexKey []byte, pebbleKeyHashes [][]byte) (int, error) {
	evicted := 0

	// Walk the pre-scanned hashes and evict each from the in-memory map
	// alongside its Pebble main key. Two important properties:
	//
	//   * We iterate over `pebbleKeyHashes`, NOT over `s.entries`. When the
	//     leader scan caps at maxEvictionBatchSize, the proposal only
	//     covers the K oldest expired hashes; the remaining expired
	//     entries must stay in the map (and in Pebble) so the next tick's
	//     scan finds them. Evicting them from the map here, while their
	//     Pebble main keys still exist, would orphan them: the next apply
	//     would see them absent from the map and skip the delete
	//     (see the dedup rule below).
	//
	//   * For each scanned hash, the delete is gated on "still present in
	//     the map". Cache and Pebble stay in sync (entries enter via Put,
	//     exit here, and RestoreFromStore rebuilds the map from Pebble), so
	//     a hash absent from the map at apply time was already evicted by a
	//     previous apply — re-deleting is redundant and would over-count.
	//     This keeps a scheduler retry that re-submits the same hashes
	//     (after Raft accepted the first proposal but its apply had not yet
	//     landed) a clean no-op.
	for _, keyHash := range pebbleKeyHashes {
		u128 := attributes.U128FromBytes(keyHash)

		value, ok := s.entries[u128]
		if !ok {
			// Already evicted by a previous apply — its main key is already
			// tombstoned, so skip to avoid a redundant delete and an over-count.
			continue
		}

		if value.GetExpiresAt() == 0 || value.GetExpiresAt() > cutoffMicros {
			// Defensive: a never-expiring outcome must never be evicted, and a
			// still-live entry named by a stale leader scan must be kept.
			continue
		}

		delete(s.entries, u128)
		evicted++

		// Main keys ([0x05][0x01][hash]) are deleted with a plain Delete, not
		// SingleDelete: the key is NOT write-once. A fresh proposal that reuses an
		// expired-but-not-yet-evicted key writes a new outcome over the old one
		// (SaveIdempotencyKey Sets the same main key again), so by eviction time
		// the key may carry two Sets. SingleDelete over multiple Sets is undefined
		// — it can leave an earlier Set live and resurrect a stale outcome at
		// compaction — whereas Delete tombstones every prior Set. The cost is
		// ordinary tombstone accumulation until compaction, in exchange for a
		// correct lifecycle.
		mainKey := make([]byte, 2+16)
		mainKey[0] = dal.BucketZoneIdempotency
		mainKey[1] = dal.SubIdempKeys
		copy(mainKey[2:], keyHash)

		if err := batch.DeleteKey(dal.DefaultBucketKey(mainKey...)); err != nil {
			return evicted, fmt.Errorf("deleting idempotency key: %w", err)
		}
	}

	// Bulk-delete the time-index range up to and including the last
	// scanned key. Time-index keys ([0x05][0x02][ts][hash]) are
	// timestamp-ordered, so all scanned entries form a contiguous
	// prefix; a single DeleteRange bounded by lex-next(lastScannedTime-
	// IndexKey) replaces N individual deletes, halving the batch
	// operation count and enabling Pebble's delete-only compactions
	// (entire SSTables dropped without I/O). lex-next of any key is
	// that key with a 0x00 byte appended — strictly greater than the
	// key itself but strictly less than any longer key with the same
	// prefix; this guarantees we never touch a time-index entry whose
	// main key is not in pebbleKeyHashes. DeleteRange is idempotent
	// over an already-empty range, so this step needs no per-key dedup.
	if len(pebbleKeyHashes) > 0 && len(lastScannedTimeIndexKey) > 0 {
		rangeEnd := make([]byte, len(lastScannedTimeIndexKey)+1)
		copy(rangeEnd, lastScannedTimeIndexKey)
		// rangeEnd[len(lastScannedTimeIndexKey)] is already 0x00 from make.

		if err := batch.DeleteRangeNoSync(
			dal.DefaultBucketKey(dal.BucketZoneIdempotency, dal.SubIdempTimeIdx),
			dal.DefaultBucketKey(rangeEnd...),
		); err != nil {
			return evicted, fmt.Errorf("deleting idempotency time index range: %w", err)
		}
	}

	// `evicted` now reflects the in-memory map deletions, which by the
	// invariant above equal the Pebble main-key Deletes emitted in the loop
	// above. A duplicate-payload apply (race with a scheduler retry)
	// observes the map already empty for these hashes and reports 0.
	return evicted, nil
}

// SaveIdempotencyKey writes an idempotency key-value pair under [0x05][0x01] and
// a time-index entry under [0x05][0x02] for efficient eviction.
func SaveIdempotencyKey(batch *dal.WriteSession, key string, value *commonpb.IdempotencyKeyValue) error {
	keyHash := HashIdempotencyKey(key)

	// Main entry: [0x05][0x01][key_hash 16 bytes] -> marshaled IdempotencyKeyValue
	mainKey := make([]byte, 2+16)
	mainKey[0] = dal.BucketZoneIdempotency
	mainKey[1] = dal.SubIdempKeys
	copy(mainKey[2:], keyHash[:])

	// Marshal order need not match across replicas: these Pebble bytes are
	// local durability (read back via UnmarshalVT).
	data, err := value.MarshalVT()
	if err != nil {
		return fmt.Errorf("marshaling idempotency value: %w", err)
	}

	if err := batch.SetBytes(dal.DefaultBucketKey(mainKey...), data); err != nil {
		return fmt.Errorf("writing idempotency key: %w", err)
	}

	// Time index: [0x05][0x02][expires_at BE 8 bytes][key_hash 16 bytes] -> empty.
	// A never-expiring outcome (expires_at == 0) is left out of the index so the
	// leader eviction scan never reaches it; its main entry above is still
	// written and stays live until product semantics change.
	if value.GetExpiresAt() != 0 {
		timeKey := make([]byte, 2+8+16)
		timeKey[0] = dal.BucketZoneIdempotency
		timeKey[1] = dal.SubIdempTimeIdx
		binary.BigEndian.PutUint64(timeKey[2:10], value.GetExpiresAt())
		copy(timeKey[10:], keyHash[:])

		if err := batch.SetBytes(dal.DefaultBucketKey(timeKey...), nil); err != nil {
			return fmt.Errorf("writing idempotency time index: %w", err)
		}
	}

	return nil
}

// LoadIdempotencyKey reads an idempotency key from Pebble under prefix 0x03.
// Returns nil if the key does not exist.
func LoadIdempotencyKey(reader dal.PebbleReader, key string) (*commonpb.IdempotencyKeyValue, error) {
	keyHash := HashIdempotencyKey(key)

	pebbleKey := make([]byte, 2+16)
	pebbleKey[0] = dal.BucketZoneIdempotency
	pebbleKey[1] = dal.SubIdempKeys
	copy(pebbleKey[2:], keyHash[:])

	val, closer, err := reader.Get(dal.DefaultBucketKey(pebbleKey...))
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return nil, nil
		}

		return nil, fmt.Errorf("reading idempotency key: %w", err)
	}

	defer func() { _ = closer.Close() }()

	value := &commonpb.IdempotencyKeyValue{}
	if err := value.UnmarshalVT(val); err != nil {
		return nil, fmt.Errorf("unmarshaling idempotency value: %w", err)
	}

	return value, nil
}
