package bloom

import (
	"context"
	"encoding/binary"
	"fmt"
	"iter"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/cockroachdb/pebble/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func verifiedProjectionKey() []byte {
	return []byte{dal.ZoneClusterPersistent, dal.SubGlobBloomProjectionSeal}
}

// HasVerifiedProjection reports whether the seal still covers the durable
// applied index. An older binary can leave the seal intact while writing
// attributes without Bloom; its later applied index invalidates the seal.
func HasVerifiedProjection(store dal.PebbleGetter) (bool, error) {
	value, err := dal.GetValue(store, verifiedProjectionKey())
	if err != nil {
		return false, fmt.Errorf("reading Bloom projection seal: %w", err)
	}
	if value == nil {
		return false, nil
	}
	if len(value) != 8 {
		return false, fmt.Errorf("invalid Bloom projection seal value %x", value)
	}
	appliedIndex, err := dal.ReadUint64(store, []byte{dal.ZoneClusterPersistent, dal.SubGlobLastAppliedIndex}, 0)
	if err != nil {
		return false, fmt.Errorf("reading applied index for Bloom projection seal: %w", err)
	}

	return binary.BigEndian.Uint64(value) == appliedIndex, nil
}

// SealProjectionAt advances the projection provenance in the same batch as
// the durable applied index. Call only while the filter is ready and its full
// projection has already been persisted (or is being persisted in this batch).
func SealProjectionAt(batch *dal.WriteSession, appliedIndex uint64) error {
	value := make([]byte, 8)
	binary.BigEndian.PutUint64(value, appliedIndex)
	if err := batch.Set(verifiedProjectionKey(), value, pebble.NoSync); err != nil {
		return fmt.Errorf("persisting Bloom projection seal: %w", err)
	}

	return nil
}

// BloomConfigEnabled returns true if at least one bloom filter type has a
// non-zero expected key count in the given ClusterConfig.
func BloomConfigEnabled(cfg *commonpb.ClusterConfig) bool {
	for _, tc := range bloomTypes(cfg) {
		if tc.cfg.GetExpectedKeys() > 0 {
			return true
		}
	}

	return false
}

// BloomConfigEqual returns true if two ClusterConfigs have identical bloom
// filter settings.
func BloomConfigEqual(a, b *commonpb.ClusterConfig) bool {
	for i, at := range bloomTypes(a) {
		bt := bloomTypes(b)[i]
		if at.cfg.GetExpectedKeys() != bt.cfg.GetExpectedKeys() || at.cfg.GetFpRate() != bt.cfg.GetFpRate() {
			return false
		}
	}

	return true
}

// Filter wraps a blocked bloom filter with lock-free atomic operations and
// dirty-block tracking for incremental Pebble persistence.
type Filter struct {
	filter *blockedFilter

	// attrCode is the AttributeCode* byte used as Pebble key component.
	attrCode byte

	// dirty is a bitset with one bit per block, tracking which blocks have
	// been modified since the last flush. Accessed with atomic operations
	// for concurrent safety (FSM goroutine + background populate).
	dirty []uint64

	lookups        metric.Int64Counter
	negatives      metric.Int64Counter
	falsePositives metric.Int64Counter
	adds           metric.Int64Counter
}

// MayContain returns true if the key might be in the set, false if it is
// definitely not. Thread-safe for concurrent readers (lock-free atomics).
func (f *Filter) MayContain(id attributes.U128) bool {
	result := f.filter.Has(id.Hi())

	f.lookups.Add(context.Background(), 1)

	if !result {
		f.negatives.Add(context.Background(), 1)
	}

	return result
}

// RecordFalsePositive increments the false positive counter. Called by the
// preloader when MayContain returned true but the Pebble Get found no value.
func (f *Filter) RecordFalsePositive() {
	f.falsePositives.Add(context.Background(), 1)
}

// Add inserts a key into the bloom filter. Called from the FSM goroutine only.
// Lock-free via atomic operations. The touched block is marked dirty.
func (f *Filter) Add(id attributes.U128) {
	f.add(id)
	f.adds.Add(context.Background(), 1)
}

// addBatch inserts multiple keys into the bloom filter and increments the OTel
// counter once for the entire batch. This avoids per-key OTel overhead on the
// FSM hot path.
func (f *Filter) addBatch(ids []attributes.U128) {
	for _, id := range ids {
		f.add(id)
	}

	if len(ids) > 0 {
		f.adds.Add(context.Background(), int64(len(ids)))
	}
}

func (f *Filter) add(id attributes.U128) {
	idx := f.filter.Add(id.Hi())
	atomic.OrUint64(&f.dirty[idx/64], 1<<(uint64(idx)%64))
}

// PersistDirtyBlocks writes all blocks modified since the last flush to
// the Pebble batch. Key format: [ZoneClusterPersistent][SubGlobBloom][attrCode][blockIndex BE 8].
func (f *Filter) PersistDirtyBlocks(batch *dal.WriteSession) error {
	for blockIdx, blk := range f.dirtyBlocks() {
		key := make([]byte, 2+1+8)
		key[0] = dal.ZoneClusterPersistent
		key[1] = dal.SubGlobBloom
		key[2] = f.attrCode
		binary.BigEndian.PutUint64(key[3:], blockIdx)

		if err := batch.Set(key, marshalBlock(&blk), pebble.NoSync); err != nil {
			return fmt.Errorf("persisting bloom block %d: %w", blockIdx, err)
		}
	}

	for i := range f.dirty {
		atomic.StoreUint64(&f.dirty[i], 0)
	}

	return nil
}

// persistKeyBlocks writes the distinct blocks selected by ids without scanning
// the capacity-sized dirty bitmap. It retains dirty bits so rotation persistence
// remains self-contained, including while a preceding batch is uncommitted.
func (f *Filter) persistKeyBlocks(batch *dal.WriteSession, ids []attributes.U128) error {
	seen := make(map[uint32]struct{}, len(ids))
	for _, id := range ids {
		idx := f.filter.blockIndex(id.Hi())
		if _, ok := seen[idx]; ok {
			continue
		}
		seen[idx] = struct{}{}
		key := [11]byte{dal.ZoneClusterPersistent, dal.SubGlobBloom, f.attrCode}
		binary.BigEndian.PutUint64(key[3:], uint64(idx))
		blk := f.filter.GetBlock(uint64(idx))
		if err := batch.Set(key[:], marshalBlock(&blk), pebble.NoSync); err != nil {
			return fmt.Errorf("persisting account bloom block %d: %w", idx, err)
		}
	}

	return nil
}

// PersistAllBlocks replaces an unverified legacy projection. It writes every
// nonzero block, including blocks whose dirty bit was cleared by an earlier
// prepared batch that has not committed yet.
func (f *Filter) PersistAllBlocks(batch *dal.WriteSession) error {
	for blockIdx := range f.filter.BlockCount() {
		blk := f.filter.GetBlock(blockIdx)
		if blk == (block{}) {
			continue
		}
		key := make([]byte, 2+1+8)
		key[0] = dal.ZoneClusterPersistent
		key[1] = dal.SubGlobBloom
		key[2] = f.attrCode
		binary.BigEndian.PutUint64(key[3:], blockIdx)
		if err := batch.Set(key, marshalBlock(&blk), pebble.NoSync); err != nil {
			return fmt.Errorf("persisting complete bloom block %d: %w", blockIdx, err)
		}
	}
	for i := range f.dirty {
		atomic.StoreUint64(&f.dirty[i], 0)
	}

	return nil
}

// dirtyBlocks returns an iterator over (blockIndex, block) pairs for all
// blocks that have been modified since the last flush.
func (f *Filter) dirtyBlocks() iter.Seq2[uint64, block] {
	return func(yield func(uint64, block) bool) {
		for wi := range f.dirty {
			word := atomic.LoadUint64(&f.dirty[wi])
			if word == 0 {
				continue
			}

			for word != 0 {
				bit := word & (^word + 1) // isolate lowest set bit
				bitIdx := bits.TrailingZeros64(word)
				blockIdx := uint64(wi)*64 + uint64(bitIdx) // #nosec G115 -- The word index and bit offset are nonnegative.

				if blockIdx >= f.filter.BlockCount() {
					return
				}

				if !yield(blockIdx, f.filter.GetBlock(blockIdx)) {
					return
				}

				word ^= bit
			}
		}
	}
}

// RestoreFromStore loads persisted bloom blocks from Pebble, merging them
// into the in-memory filter via OR. This preserves bits set by concurrent
// Add() calls from the FSM goroutine during the async restore window.
func (f *Filter) RestoreFromStore(ctx context.Context, store dal.PebbleReader) error {
	lower := []byte{dal.ZoneClusterPersistent, dal.SubGlobBloom, f.attrCode}
	upper := []byte{dal.ZoneClusterPersistent, dal.SubGlobBloom, f.attrCode + 1}

	it, err := store.NewIter(&pebble.IterOptions{
		LowerBound: lower,
		UpperBound: upper,
	})
	if err != nil {
		return fmt.Errorf("creating bloom restore iterator: %w", err)
	}

	defer func() { _ = it.Close() }()

	for it.First(); it.Valid(); it.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}

		key := it.Key()
		// Key format: [ZoneClusterPersistent][SubGlobBloom][attrCode][blockIndex BE 8].
		// Require the exact shape, an in-range block index, and a full-length
		// value. A malformed row was previously skipped, after which the filter
		// was still published ready — a missing block is a false negative that
		// suppresses a required Pebble preload. Fail closed instead so
		// readiness stays false and recovery/follower-sync fails explicitly
		// (EN-1527).
		const bloomKeyLen = 2 + 1 + 8
		if len(key) != bloomKeyLen {
			return fmt.Errorf("persisted bloom row for attr 0x%02x has key length %d, expected %d — store corrupted", f.attrCode, len(key), bloomKeyLen)
		}

		blockIdx := binary.BigEndian.Uint64(key[3:])
		if blockIdx >= f.filter.BlockCount() {
			return fmt.Errorf("persisted bloom block index %d for attr 0x%02x is out of range (block count %d) — store corrupted", blockIdx, f.attrCode, f.filter.BlockCount())
		}

		val, err := it.ValueAndErr()
		if err != nil {
			return fmt.Errorf("reading bloom block %d: %w", blockIdx, err)
		}

		if len(val) != blockBytes {
			return fmt.Errorf("persisted bloom block %d for attr 0x%02x has %d value bytes, expected %d — store corrupted", blockIdx, f.attrCode, len(val), blockBytes)
		}

		f.filter.OrBlock(blockIdx, unmarshalBlock(val))
	}

	if err := it.Error(); err != nil {
		return fmt.Errorf("bloom restore iter error: %w", err)
	}

	return nil
}

// filterSnapshot holds per-attribute-type bloom filter pointers plus the
// readiness flag that goes with them. Accessed via atomic.Pointer in
// FilterSet so that a reader can observe filters and readiness in a single
// atomic load — never pair a "ready" flag from one revision with a
// freshly-swapped empty snapshot from another (#317).
//
// Fields are treated as immutable once published: Rebuild and
// SetReadyIfEpoch allocate a new filterSnapshot rather than mutating the
// existing one. Filter pointers themselves remain mutable through their
// own thread-safe API (Filter.Add / MayContain) so in-flight FSM writes
// during the populator window are preserved across the not-ready → ready
// transition.
type filterSnapshot struct {
	Volume           *Filter
	Metadata         *Filter
	Reference        *Filter
	Ledger           *Filter
	Boundary         *Filter
	Transaction      *Filter
	SinkConfig       *Filter
	NumscriptVersion *Filter
	NumscriptContent *Filter
	LedgerMetadata   *Filter
	PreparedQuery    *Filter
	Index            *Filter
	// ready marks the snapshot as fully populated. Bound to the snap so a
	// reader that captures the snap pointer sees consistent (filters, ready).
	ready bool
}

func (s *filterSnapshot) filterForAttrType(attrType byte) *Filter {
	switch attrType {
	case dal.SubAttrVolume:
		return s.Volume
	case dal.SubAttrMetadata:
		return s.Metadata
	case dal.SubAttrReference:
		return s.Reference
	case dal.SubAttrLedger:
		return s.Ledger
	case dal.SubAttrBoundary:
		return s.Boundary
	case dal.SubAttrTransaction:
		return s.Transaction
	case dal.SubAttrSinkConfig:
		return s.SinkConfig
	case dal.SubAttrNumscriptVersion:
		return s.NumscriptVersion
	case dal.SubAttrNumscriptContent:
		return s.NumscriptContent
	case dal.SubAttrLedgerMetadata:
		return s.LedgerMetadata
	case dal.SubAttrPreparedQuery:
		return s.PreparedQuery
	case dal.SubAttrIndex:
		return s.Index
	default:
		return nil
	}
}

func (s *filterSnapshot) allFilters() []*Filter {
	return []*Filter{
		s.Volume, s.Metadata, s.Reference,
		s.Ledger, s.Boundary, s.Transaction, s.SinkConfig,
		s.NumscriptVersion, s.NumscriptContent, s.LedgerMetadata,
		s.PreparedQuery,
		s.Index,
	}
}

// FilterSet holds per-attribute-type bloom filters. Readiness is carried
// inside the snapshot pointer so a single atomic.Pointer load resolves both
// (filters, ready) consistently — see filterSnapshot for the rationale.
//
// Concurrent readers (preloader) never race with Rebuild (Raft goroutine)
// because the snapshot pointer is updated atomically and never mutated.
type FilterSet struct {
	filters atomic.Pointer[filterSnapshot]
	// True until a complete projection and its seal commit together. A legacy
	// block set is never trusted merely because its shape is decodable.
	replacePersisted atomic.Bool

	// readyMu serializes Rebuild (which publishes a not-ready snapshot and
	// bumps epoch) with background goroutines that want to flip the current
	// snapshot to ready. Without this, the epoch check and the snap swap
	// in the background goroutine are not atomic and Rebuild can slip in
	// between (TOCTOU). Readers remain lock-free — only writers take it.
	readyMu sync.Mutex
	epoch   uint64

	// pendingAccounts retains canonical hashes that a store scan cannot yet see.
	// Protected by readyMu; entries follow the FSM's increasing Raft indexes.
	pendingAccounts []pendingAccountKeys

	meter metric.Meter

	readyGauge metric.Int64Gauge
}

// FilterForAttrType returns the bloom filter for a given attribute type prefix byte.
// Safe for concurrent use — reads an atomic snapshot of filter pointers.
func (fs *FilterSet) FilterForAttrType(attrType byte) *Filter {
	snap := fs.filters.Load()
	if snap == nil {
		return nil
	}

	return snap.filterForAttrType(attrType)
}

// Snapshot returns an opaque handle to the current filter snapshot.
// Use with FilterFromSnapshot to get individual filters. This ensures
// all attribute types are resolved from the same snapshot, avoiding
// inconsistencies when Rebuild swaps the pointer between lookups.
func (fs *FilterSet) Snapshot() FilterSnapshot {
	return FilterSnapshot{snap: fs.filters.Load()}
}

// FilterSnapshot is an opaque handle to a consistent set of bloom filters
// AND the readiness state that goes with them. Capture once via
// FilterSet.Snapshot, branch on Ready, then read filters — no second
// atomic load and no race against Rebuild.
type FilterSnapshot struct {
	snap *filterSnapshot
}

// Ready reports whether this snapshot is fully populated. False on a nil
// snap (FilterSet was nil) and on snapshots published by Rebuild before
// the populator has flipped them to ready.
func (s FilterSnapshot) Ready() bool {
	return s.snap != nil && s.snap.ready
}

// FilterForAttrType returns the bloom filter for the given attribute type
// from this snapshot. Returns nil on a nil snap.
func (s FilterSnapshot) FilterForAttrType(attrType byte) *Filter {
	if s.snap == nil {
		return nil
	}

	return s.snap.filterForAttrType(attrType)
}

// IsReady reports whether the current snapshot is fully populated. This
// is a single-load convenience; callers that subsequently read filters
// MUST use Snapshot() and branch on Snapshot.Ready() instead — otherwise
// they race against Rebuild between the IsReady call and the filter
// lookup (#317).
func (fs *FilterSet) IsReady() bool {
	snap := fs.filters.Load()

	return snap != nil && snap.ready
}

// SetReady publishes a new snapshot with the requested readiness, reusing
// the current filter pointers. Concurrent SetReadyIfEpoch / Rebuild calls
// are serialised through readyMu so the snap copy can't race them.
func (fs *FilterSet) SetReady(v bool) {
	fs.readyMu.Lock()
	fs.setReadyLocked(v)
	fs.readyMu.Unlock()
}

// setReadyLocked publishes a new snapshot with the requested readiness.
// Caller must hold readyMu. Filter pointers are shared with the previous
// snapshot — in-flight FSM writes during a populator window land in the
// same Filter objects and become visible the moment the ready snap is
// published.
func (fs *FilterSet) setReadyLocked(v bool) {
	old := fs.filters.Load()

	var next *filterSnapshot
	switch {
	case old == nil:
		next = &filterSnapshot{ready: v}
	case old.ready == v:
		// Already in the target state — no need to allocate a new snap.
		return
	default:
		clone := *old
		clone.ready = v
		next = &clone
	}

	fs.filters.Store(next)

	val := int64(0)
	if v {
		val = 1
	}

	fs.readyGauge.Record(context.Background(), val)
}

// Epoch returns the current rebuild epoch under readyMu.
func (fs *FilterSet) Epoch() uint64 {
	fs.readyMu.Lock()
	defer fs.readyMu.Unlock()

	return fs.epoch
}

// SetReadyIfEpoch publishes a ready snapshot only if the epoch has not
// changed since the caller captured it. Returns true if the snapshot was
// promoted. This prevents a stale background goroutine from marking
// empty post-Rebuild filters as ready (TOCTOU).
func (fs *FilterSet) SetReadyIfEpoch(expected uint64) bool {
	fs.readyMu.Lock()
	defer fs.readyMu.Unlock()

	if fs.epoch != expected {
		return false
	}

	fs.setReadyLocked(true)

	return true
}

// BloomUpdates holds pre-hashed U128 IDs collected during Merge for bloom filter updates.
// Keys are hashed at collection time (in mergeAndTrackBloom) to avoid redundant hashing
// in AddCanonicalKeys on the FSM hot path.
type BloomUpdates struct {
	Volumes           []attributes.U128
	Metadata          []attributes.U128
	References        []attributes.U128
	Ledgers           []attributes.U128
	Boundaries        []attributes.U128
	Transactions      []attributes.U128
	SinkConfigs       []attributes.U128
	NumscriptVersions []attributes.U128
	NumscriptContents []attributes.U128
	PreparedQueries   []attributes.U128
	LedgerMetadata    []attributes.U128
	Indexes           []attributes.U128
}

// Reset clears all slices while preserving their backing arrays.
func (u *BloomUpdates) Reset() {
	u.Volumes = u.Volumes[:0]
	u.Metadata = u.Metadata[:0]
	u.References = u.References[:0]
	u.Ledgers = u.Ledgers[:0]
	u.Boundaries = u.Boundaries[:0]
	u.Transactions = u.Transactions[:0]
	u.SinkConfigs = u.SinkConfigs[:0]
	u.NumscriptVersions = u.NumscriptVersions[:0]
	u.NumscriptContents = u.NumscriptContents[:0]
	u.PreparedQueries = u.PreparedQueries[:0]
	u.LedgerMetadata = u.LedgerMetadata[:0]
	u.Indexes = u.Indexes[:0]
}

// pendingAccountKeys owns the hashes from one successful proposal until its
// Pebble batch commits. Birth-scoped cache keys cannot recover these hashes.
type pendingAccountKeys struct {
	index    uint64
	volumes  []attributes.U128
	metadata []attributes.U128
}

// AddPendingCanonicalKeys adds a successful proposal's membership and retains
// its canonical account hashes across rebuilds until CommitCanonicalKeys. The
// FSM calls it in increasing Raft-index order, even while filters are disabled:
// a configuration in the same or a pipelined batch may enable those types.
func (fs *FilterSet) AddPendingCanonicalKeys(index uint64, updates *BloomUpdates) {
	if len(updates.Volumes) == 0 && len(updates.Metadata) == 0 {
		fs.AddCanonicalKeys(updates)

		return
	}
	fs.readyMu.Lock()
	defer fs.readyMu.Unlock()
	fs.pendingAccounts = append(fs.pendingAccounts, pendingAccountKeys{
		index:    index,
		volumes:  slices.Clone(updates.Volumes),
		metadata: slices.Clone(updates.Metadata),
	})
	fs.AddCanonicalKeys(updates)
}

// CommitCanonicalKeys retires hashes only after their attribute rows are
// visible in Pebble. Sharing readyMu with Rebuild ensures either the replacement
// inherits the hashes or its subsequent scan can see their committed rows.
// A failed/cancelled batch must not call this method; apply failures are fatal.
func (fs *FilterSet) CommitCanonicalKeys(appliedIndex uint64) {
	fs.readyMu.Lock()
	defer fs.readyMu.Unlock()
	n := 0
	for n < len(fs.pendingAccounts) && fs.pendingAccounts[n].index <= appliedIndex {
		n++
	}
	clear(fs.pendingAccounts[:n])
	fs.pendingAccounts = fs.pendingAccounts[n:]
	if len(fs.pendingAccounts) == 0 {
		fs.pendingAccounts = nil
	}
}

// AddCanonicalKeys inserts pre-hashed U128 IDs into the corresponding bloom filters.
// Called from the FSM goroutine after buffer.Merge() and before batch.Commit().
// OTel counters are incremented once per filter (not per key) to reduce hot-path overhead.
func (fs *FilterSet) AddCanonicalKeys(updates *BloomUpdates) {
	snap := fs.filters.Load()
	if snap == nil {
		return
	}

	addKeys := func(f *Filter, ids []attributes.U128) {
		if f == nil {
			return
		}

		f.addBatch(ids)
	}

	addKeys(snap.Volume, updates.Volumes)
	addKeys(snap.Metadata, updates.Metadata)
	addKeys(snap.Reference, updates.References)
	addKeys(snap.Ledger, updates.Ledgers)
	addKeys(snap.Boundary, updates.Boundaries)
	addKeys(snap.Transaction, updates.Transactions)
	addKeys(snap.SinkConfig, updates.SinkConfigs)
	addKeys(snap.NumscriptVersion, updates.NumscriptVersions)
	addKeys(snap.NumscriptContent, updates.NumscriptContents)
	addKeys(snap.LedgerMetadata, updates.LedgerMetadata)
	addKeys(snap.PreparedQuery, updates.PreparedQueries)
	addKeys(snap.Index, updates.Indexes)
}

// PersistDirtyBlocks writes all dirty blocks from all filters to the Pebble batch.
// Called during cache rotation to flush bloom state atomically with the rotation.
func (fs *FilterSet) PersistDirtyBlocks(batch *dal.WriteSession) error {
	return fs.persistBlocks(batch, fs.replacePersisted.Load())
}

// PersistAccountBlocks persists the canonical volume and account-metadata
// membership added by this proposal while the filter is ready. Their cache IDs
// contain incarnation births, so cache replay cannot recover these hashes.
// Work and writes depend on the proposal's keys/distinct blocks, not capacity.
func (fs *FilterSet) PersistAccountBlocks(batch *dal.WriteSession, updates *BloomUpdates) error {
	if updates == nil || !fs.IsReady() {
		return nil
	}
	snap := fs.filters.Load()
	if snap.Volume != nil {
		if err := snap.Volume.persistKeyBlocks(batch, updates.Volumes); err != nil {
			return err
		}
	}
	if snap.Metadata != nil {
		if err := snap.Metadata.persistKeyBlocks(batch, updates.Metadata); err != nil {
			return err
		}
	}

	return nil
}

// PersistDirtyBlocksAfterReplacement flushes only changes made after a full
// replacement already staged in the same prepared batch and rebuild epoch.
// A later prepared batch must use PersistDirtyBlocks again until the first
// replacement commits, because its predecessor may still be in flight.
func (fs *FilterSet) PersistDirtyBlocksAfterReplacement(batch *dal.WriteSession) error {
	return fs.persistBlocks(batch, false)
}

func (fs *FilterSet) persistBlocks(batch *dal.WriteSession, replace bool) error {
	snap := fs.filters.Load()
	if snap == nil {
		return nil
	}
	if replace {
		if err := batch.DeleteRangeNoSync(
			[]byte{dal.ZoneClusterPersistent, dal.SubGlobBloom},
			[]byte{dal.ZoneClusterPersistent, dal.SubGlobBloom + 1},
		); err != nil {
			return fmt.Errorf("replacing unverified bloom blocks: %w", err)
		}
	}

	for _, f := range snap.allFilters() {
		if f == nil {
			continue
		}

		var err error
		if replace {
			err = f.PersistAllBlocks(batch)
		} else {
			err = f.PersistDirtyBlocks(batch)
		}
		if err != nil {
			return err
		}
	}

	return nil
}

// PersistedReplacement returns the epoch to acknowledge after a successful
// batch commit. A later Rebuild invalidates that acknowledgement.
func (fs *FilterSet) PersistedReplacement() (uint64, bool) {
	fs.readyMu.Lock()
	defer fs.readyMu.Unlock()

	return fs.epoch, fs.replacePersisted.Load()
}

func (fs *FilterSet) ConfirmPersistedReplacement(epoch uint64) {
	fs.readyMu.Lock()
	defer fs.readyMu.Unlock()
	if fs.epoch == epoch {
		fs.replacePersisted.Store(false)
	}
}

// MarkVerifiedRestore skips replacement only for blocks with a valid seal.
func (fs *FilterSet) MarkVerifiedRestore(epoch uint64) {
	fs.ConfirmPersistedReplacement(epoch)
}

// RestoreFromStore loads all persisted bloom blocks from Pebble.
func (fs *FilterSet) RestoreFromStore(ctx context.Context, store dal.PebbleReader) error {
	snap := fs.filters.Load()
	if snap == nil {
		return nil
	}

	for _, f := range snap.allFilters() {
		if f == nil {
			continue
		}

		if err := f.RestoreFromStore(ctx, store); err != nil {
			return err
		}
	}

	return nil
}

// knownBloomAttrCodes returns the set of every attribute-type byte that CAN
// carry a bloom filter, independent of what the current config enables. Derived
// from bloomTypes(nil) so it stays in lock-step with the type registry and
// never needs a second hardcoded list.
func knownBloomAttrCodes() map[byte]struct{} {
	known := make(map[byte]struct{})
	for _, bt := range bloomTypes(nil) {
		known[bt.attrCode] = struct{}{}
	}

	return known
}

// ClassifyPersistedNamespace scans every row under [ZoneClusterPersistent][SubGlobBloom]
// and classifies the persisted-block set against the current filter config,
// returning (configDrift, err):
//
//   - err != nil — genuine corruption: a row whose attribute-type byte is not a
//     known bloom type at all, or a row too short to carry an attribute-type
//     byte. Recovery must fail closed (EN-1527): the per-filter RestoreFromStore
//     iterates only enabled sub-ranges, so such a row would otherwise be
//     silently skipped while hasPersistedBloomBlocks still selects the
//     persisted-block restore path and publishes a ready filter with a false
//     negative.
//   - configDrift == true — a row for a KNOWN attribute type that is simply not
//     enabled in the current FilterSet. This is not corruption: the node was
//     restarted with CLI bloom settings that disable an attribute the persisted
//     cluster config had enabled, and the config-update proposal that purges and
//     rebuilds these blocks only runs after the node boots and acquires
//     leadership. The persisted-block set is therefore stale/incomplete for the
//     current config, so the caller must take the full-rebuild path rather than
//     trust the persisted blocks — but must NOT abort boot, or the node could
//     never propose the config that reconciles the drift.
//
// A clean namespace (every row belongs to an enabled filter) returns
// (false, nil).
func (fs *FilterSet) ClassifyPersistedNamespace(ctx context.Context, store dal.PebbleReader) (bool, error) {
	snap := fs.filters.Load()
	if snap == nil {
		return false, nil
	}

	enabled := make(map[byte]struct{})
	for _, f := range snap.allFilters() {
		if f != nil {
			enabled[f.attrCode] = struct{}{}
		}
	}

	known := knownBloomAttrCodes()

	it, err := store.NewIter(&pebble.IterOptions{
		LowerBound: []byte{dal.ZoneClusterPersistent, dal.SubGlobBloom},
		UpperBound: []byte{dal.ZoneClusterPersistent, dal.SubGlobBloom + 1},
	})
	if err != nil {
		return false, fmt.Errorf("creating bloom namespace iterator: %w", err)
	}

	defer func() { _ = it.Close() }()

	configDrift := false

	for it.First(); it.Valid(); it.Next() {
		if err := ctx.Err(); err != nil {
			return false, err
		}

		key := it.Key()
		// Key format: [ZoneClusterPersistent][SubGlobBloom][attrCode][blockIndex BE 8].
		// The attrCode lives at offset 2; a shorter row cannot belong to any
		// filter's sub-range and is unparsable — treat as corruption.
		if len(key) < 3 {
			return false, fmt.Errorf("persisted bloom row %x is too short to carry an attribute-type byte — store corrupted", key)
		}

		attrCode := key[2]
		if _, ok := enabled[attrCode]; ok {
			continue
		}

		// Not enabled: a known attribute type is config drift (tolerate, rebuild);
		// an unknown type is corruption (fail closed).
		if _, ok := known[attrCode]; !ok {
			return false, fmt.Errorf("persisted bloom row %x has unknown attribute-type byte 0x%02x — store corrupted or written by an incompatible binary", key, attrCode)
		}

		configDrift = true
	}

	if err := it.Error(); err != nil {
		return false, fmt.Errorf("iterating bloom namespace: %w", err)
	}

	return configDrift, nil
}

// PopulateFromStore scans the Pebble attribute range and inserts all existing
// canonical keys into the bloom filters. Used on first boot when no persisted
// bloom blocks exist yet.
func (fs *FilterSet) PopulateFromStore(ctx context.Context, store dal.PebbleReader) error {
	it, err := store.NewIter(&pebble.IterOptions{
		LowerBound: []byte{dal.ZoneAttributes},
		UpperBound: []byte{dal.ZoneAttributes + 1},
	})
	if err != nil {
		return fmt.Errorf("creating attribute iterator: %w", err)
	}

	defer func() { _ = it.Close() }()

	for it.First(); it.Valid(); it.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}

		pebbleKey := it.Key()

		attrType, ok := attributes.AttrTypeFromKey(pebbleKey)
		if !ok {
			continue
		}

		f := fs.FilterForAttrType(attrType)
		if f == nil {
			continue
		}

		canonicalKey := attributes.CanonicalKeyFromPebbleKey(pebbleKey)
		id := attributes.HashU128(canonicalKey)
		f.Add(id)
	}

	if err := it.Error(); err != nil {
		return fmt.Errorf("iterating attributes: %w", err)
	}

	return nil
}

// Rebuild recreates all bloom filters with new dimensions from the given
// ClusterConfig. Existing filter data is discarded. The caller must purge
// persisted blocks (0xE7) and trigger a full attribute scan to repopulate.
//
// The new snapshot is published as not-ready, so any reader that observes
// it via Snapshot().Ready() sees false and falls back to the no-bloom
// path. Without that coupling, a reader could observe ready=true from an
// earlier snapshot and then load the new, still-empty one in a separate
// atomic read, treating present keys as absent (#317).
func (fs *FilterSet) Rebuild(cfg *commonpb.ClusterConfig) {
	snap := &filterSnapshot{}
	for _, bt := range bloomTypes(cfg) {
		bt.rebuild(snap, fs.meter)
	}

	fs.readyMu.Lock()
	// Bump epoch under the lock so a background SetReadyIfEpoch using the
	// previous epoch cannot promote this replacement before its store scan.
	fs.epoch++
	fs.replacePersisted.Store(true)
	// The scan started after this publication can see committed rows only.
	// Carry forward all outstanding account writes before exposing the new
	// snapshot: they may precede this configuration in the same prepared batch
	// or belong to an earlier batch whose commit is still in flight.
	for _, pending := range fs.pendingAccounts {
		if snap.Volume != nil {
			snap.Volume.addBatch(pending.volumes)
		}
		if snap.Metadata != nil {
			snap.Metadata.addBatch(pending.metadata)
		}
	}
	fs.filters.Store(snap)
	fs.readyMu.Unlock()

	fs.readyGauge.Record(context.Background(), 0)
}

// bloomType maps a proto bloom config field to its Filter field and metadata.
type bloomType struct {
	cfg      *commonpb.BloomTypeConfig
	attrCode byte
	name     string
	field    func(snap *filterSnapshot) **Filter
}

func (bt bloomType) rebuild(snap *filterSnapshot, meter metric.Meter) {
	dst := bt.field(snap)
	if bt.cfg.GetExpectedKeys() == 0 {
		*dst = nil

		return
	}

	*dst = newFilter(uint(bt.cfg.GetExpectedKeys()), bt.cfg.GetFpRate(), bt.attrCode, meter, bt.name)
}

// bloomTypes returns the ordered list of bloom type descriptors from a ClusterConfig.
func bloomTypes(cfg *commonpb.ClusterConfig) []bloomType {
	return []bloomType{
		{cfg.GetBloomVolumes(), dal.SubAttrVolume, "volumes", func(snap *filterSnapshot) **Filter { return &snap.Volume }},
		{cfg.GetBloomMetadata(), dal.SubAttrMetadata, "metadata", func(snap *filterSnapshot) **Filter { return &snap.Metadata }},
		{cfg.GetBloomReferences(), dal.SubAttrReference, "references", func(snap *filterSnapshot) **Filter { return &snap.Reference }},
		{cfg.GetBloomLedgers(), dal.SubAttrLedger, "ledgers", func(snap *filterSnapshot) **Filter { return &snap.Ledger }},
		{cfg.GetBloomBoundaries(), dal.SubAttrBoundary, "boundaries", func(snap *filterSnapshot) **Filter { return &snap.Boundary }},
		{cfg.GetBloomTransactions(), dal.SubAttrTransaction, "transactions", func(snap *filterSnapshot) **Filter { return &snap.Transaction }},
		{cfg.GetBloomSinkConfigs(), dal.SubAttrSinkConfig, "sink_configs", func(snap *filterSnapshot) **Filter { return &snap.SinkConfig }},
		{cfg.GetBloomNumscriptVersions(), dal.SubAttrNumscriptVersion, "numscript_versions", func(snap *filterSnapshot) **Filter { return &snap.NumscriptVersion }},
		{cfg.GetBloomNumscriptContents(), dal.SubAttrNumscriptContent, "numscript_contents", func(snap *filterSnapshot) **Filter { return &snap.NumscriptContent }},
		{cfg.GetBloomLedgerMetadata(), dal.SubAttrLedgerMetadata, "ledger_metadata", func(snap *filterSnapshot) **Filter { return &snap.LedgerMetadata }},
		{cfg.GetBloomPreparedQueries(), dal.SubAttrPreparedQuery, "prepared_queries", func(snap *filterSnapshot) **Filter { return &snap.PreparedQuery }},
		{cfg.GetBloomIndexes(), dal.SubAttrIndex, "indexes", func(snap *filterSnapshot) **Filter { return &snap.Index }},
	}
}

func newFilter(expectedKeys uint, fpRate float64, attrCode byte, meter metric.Meter, typeName string) *Filter {
	typeAttr := attribute.String("type", typeName)

	lookups, _ := meter.Int64Counter(
		"bloom.lookups",
		metric.WithDescription("Total bloom filter checks"),
		metric.WithUnit("{lookup}"),
	)

	negatives, _ := meter.Int64Counter(
		"bloom.negatives",
		metric.WithDescription("Bloom filter checks that returned definitely-not-present (Pebble Gets avoided)"),
		metric.WithUnit("{lookup}"),
	)

	adds, _ := meter.Int64Counter(
		"bloom.adds",
		metric.WithDescription("Keys added to bloom filter"),
		metric.WithUnit("{key}"),
	)

	falsePositives, _ := meter.Int64Counter(
		"bloom.false_positives",
		metric.WithDescription("Bloom filter checks that returned maybe-present but Pebble Get found nothing"),
		metric.WithUnit("{lookup}"),
	)

	bf := newBlockedFilterOptimized(uint64(expectedKeys), fpRate)

	return &Filter{
		filter:         bf,
		attrCode:       attrCode,
		dirty:          make([]uint64, (bf.BlockCount()+63)/64),
		lookups:        withAttr(lookups, typeAttr),
		negatives:      withAttr(negatives, typeAttr),
		falsePositives: withAttr(falsePositives, typeAttr),
		adds:           withAttr(adds, typeAttr),
	}
}

// NewFilterSet creates a stable lifecycle handle. Even a disabled committed
// configuration needs a handle so a later committed update can enable filters.
func NewFilterSet(cfg *commonpb.ClusterConfig, meter metric.Meter) *FilterSet {
	if meter == nil {
		meter = noop.Meter{}
	}

	readyGauge, _ := meter.Int64Gauge(
		"bloom.ready",
		metric.WithDescription("Bloom filter readiness (1 = ready, 0 = populating)"),
	)

	fs := &FilterSet{
		meter:      meter,
		readyGauge: readyGauge,
	}
	fs.replacePersisted.Store(true)

	snap := &filterSnapshot{}
	for _, bt := range bloomTypes(cfg) {
		bt.rebuild(snap, meter)
	}

	fs.filters.Store(snap)

	return fs
}

// Enabled reports whether the current committed snapshot has any filters.
func (fs *FilterSet) Enabled() bool {
	snap := fs.filters.Load()
	if snap == nil {
		return false
	}
	for _, filter := range snap.allFilters() {
		if filter != nil {
			return true
		}
	}

	return false
}

// attrCounter wraps a counter to always include a fixed attribute.
type attrCounter struct {
	metric.Int64Counter

	attr attribute.KeyValue
}

func (c *attrCounter) Add(ctx context.Context, incr int64, _ ...metric.AddOption) {
	c.Int64Counter.Add(ctx, incr, metric.WithAttributes(c.attr))
}

func withAttr(c metric.Int64Counter, attr attribute.KeyValue) metric.Int64Counter {
	return &attrCounter{Int64Counter: c, attr: attr}
}
