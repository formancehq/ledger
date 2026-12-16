package state

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"iter"
	"sync"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"github.com/cockroachdb/pebble/v2"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/bloom"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/pkg/kv"
	"github.com/formancehq/ledger/v3/internal/pkg/worker"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// parseLeanValue decodes a persisted cache lean value from the ZoneCache
// namespace. Lean format: [8-byte tag LE][1-byte flag][raw value bytes]. It
// returns a contextual error — never panics or silently accepts — on any
// malformed row (short buffer, unknown flag byte, or a tombstone carrying
// trailing payload), so recovery fails closed rather than restoring partial or
// attacker-forged cache state (EN-1527). Every row is produced by
// writeCacheRaw, so any other shape means a corrupted store or a
// forward-incompatible binary, and silently accepting it would let a one-byte
// flip resurrect deleted keys. It is only reached from RestoreEntry on the
// recovery path.
func parseLeanValue(value []byte) (tag uint64, deleted bool, valueBytes []byte, err error) {
	if len(value) < cacheValueHeaderLen {
		return 0, false, nil, fmt.Errorf("cache 0xFF value of %d bytes is shorter than the %d-byte lean header — store corrupted",
			len(value), cacheValueHeaderLen)
	}

	tag = binary.LittleEndian.Uint64(value[:8])

	switch value[8] {
	case cacheValueFlagLive:
		deleted = false
	case cacheValueFlagTombstone:
		deleted = true
		// Tombstones are always exactly the header length on the wire:
		// writeCacheRaw ignores valueBytes when deleted=true. Trailing payload
		// after the flag means the row was written by a corrupt or
		// forward-incompatible producer — silently dropping it would let a
		// one-byte flip mask a live row as a tombstone.
		if len(value) != cacheValueHeaderLen {
			return 0, false, nil, fmt.Errorf("cache 0xFF tombstone row has %d trailing bytes after the %d-byte lean header — store corrupted or written by an incompatible binary",
				len(value)-cacheValueHeaderLen, cacheValueHeaderLen)
		}
	default:
		return 0, false, nil, fmt.Errorf("cache 0xFF value has unknown tombstone flag 0x%02x at offset 8 (expected 0x%02x or 0x%02x) — store corrupted or written by an incompatible binary",
			value[8], cacheValueFlagLive, cacheValueFlagTombstone)
	}

	return tag, deleted, value[cacheValueHeaderLen:], nil
}

// putAttributeIfAbsent puts value at id only if store doesn't already have
// an entry. Returns the resulting in-store value (existing data on a no-op,
// or value when the put happened) and whether the put occurred.
func putAttributeIfAbsent[V any](
	store kv.KV[attributes.U128, attributes.Entry[V]],
	id attributes.U128,
	tag uint64,
	value V,
) (V, bool) {
	if existing, ok := store.Get(id); ok && !existing.Deleted {
		return existing.Data, false
	}

	store.Put(id, attributes.Entry[V]{Tag: tag, Data: value})

	return value, true
}

// cacheSnapshotSlot captures the persist/restore logic for a single cache type.
// Implemented by protoSnapshotSlot[V] for proto-backed caches.
type cacheSnapshotSlot interface {
	// CacheType returns the Pebble attribute prefix byte for this cache type.
	CacheType() byte
	// Persist writes all entries from the given generation to the Pebble batch.
	Persist(batch *dal.WriteSession, genByte byte, genIndex int) error
	// RestoreEntry returns a function that restores a single entry into the given generation.
	RestoreEntry(genIndex int) func(u128 attributes.U128, rawValue []byte) error
	// MirrorPreload puts value into both in-memory generations and mirrors
	// to 0xFF at both byte positions. rawValue is the vtproto-marshaled
	// blob carried by Preload.raw_value; the concrete implementation
	// unmarshals it into its V before applying the tombstone/Gen1-wins
	// rules.
	MirrorPreload(batch *dal.WriteSession, gen0Byte, gen1Byte byte, attrID *raftcmdpb.AttributeID, rawValue []byte) error
	ValidatePreload(attrID *raftcmdpb.AttributeID, rawValue []byte) error
	// IterKeys iterates all U128 keys in the given generation.
	IterKeys(genIndex int) iter.Seq[attributes.U128]
}

// protoSnapshotSlot implements cacheSnapshotSlot for a proto-backed AttributeCache.
type protoSnapshotSlot[V interface {
	MarshalVT() ([]byte, error)
	UnmarshalVT([]byte) error
	SizeVT() int
	MarshalToVT([]byte) (int, error)
}] struct {
	cacheType     byte
	ac            *cache.AttributeCache[V]
	newValue      func() V
	marshalBuffer []byte // reusable buffer for MarshalToVT to avoid per-key allocations
}

func (s *protoSnapshotSlot[V]) CacheType() byte { return s.cacheType }

// marshalValue marshals v into s.marshalBuffer, growing it if needed.
// The returned slice is valid until the next marshalValue call.
func (s *protoSnapshotSlot[V]) marshalValue(v V) ([]byte, error) {
	size := v.SizeVT()
	if cap(s.marshalBuffer) >= size {
		s.marshalBuffer = s.marshalBuffer[:size]
	} else {
		s.marshalBuffer = make([]byte, size)
	}

	n, err := v.MarshalToVT(s.marshalBuffer)

	return s.marshalBuffer[:n], err
}

func (s *protoSnapshotSlot[V]) selectGen(genIndex int) kv.KV[attributes.U128, attributes.Entry[V]] {
	if genIndex == 0 {
		return s.ac.Gen0()
	}

	return s.ac.Gen1()
}

func (s *protoSnapshotSlot[V]) Persist(batch *dal.WriteSession, genByte byte, genIndex int) error {
	return persistLeanProtoEntries(batch, genByte, s.cacheType, s.selectGen(genIndex))
}

func (s *protoSnapshotSlot[V]) MirrorPreload(
	batch *dal.WriteSession,
	gen0Byte, gen1Byte byte,
	attrID *raftcmdpb.AttributeID,
	rawValue []byte,
) error {
	// rawValue is the vtproto-marshaled blob of the (live) attribute value.
	// It can legitimately be empty — a presence-only marker or an all-default
	// proto marshals to zero bytes (EN-1377). The tombstone signal lives in
	// the on-disk lean format's flag byte, not in len(rawValue); admission
	// emits a Declare plan for absent keys (EN-1378) and never reaches this
	// code path for tombstones. Unmarshal unconditionally: vtproto produces
	// a valid zero-value proto from an empty buffer.
	typed := s.newValue()
	if err := typed.UnmarshalVT(rawValue); err != nil {
		return fmt.Errorf("MirrorPreload: unmarshal cacheType=0x%x (%d bytes): %w", s.cacheType, len(rawValue), err)
	}

	id := attributes.U128FromBytes(attrID.GetId())
	tag := attrID.GetTag()

	// Preserve tombstones. A delete that landed in Raft order after the
	// preload was scanned writes a tombstone here; overwriting it with
	// the stale scanned value would silently resurrect metadata the
	// user deleted. This was surfaced by a former background-update race
	// on #359; the tombstone rule remains general to every preload mirror.
	//
	// The tag check matters in the (improbable but non-zero) case of a
	// U128 collision: a tombstone for canonical-key A would otherwise
	// suppress the preload for canonical-key B that hashes to the same
	// U128 id. With the tag check, only a tombstone for THIS key
	// short-circuits.
	if existing, ok := s.ac.Gen1().Get(id); ok && existing.Deleted && existing.Tag == tag {
		return nil
	}

	if existing, ok := s.ac.Gen0().Get(id); ok && existing.Deleted && existing.Tag == tag {
		return nil
	}

	// gen1 wins if it already has a (post-rotation, possibly fresher)
	// value; otherwise the preload value populates both gens.
	effective, gen1Set := putAttributeIfAbsent(s.ac.Gen1(), id, tag, typed)
	_, gen0Set := putAttributeIfAbsent(s.ac.Gen0(), id, tag, effective)

	if !gen0Set && !gen1Set {
		return nil
	}

	// Common path (Gen1 was empty, effective == typed): reuse the rawValue
	// bytes that arrived on the wire instead of re-marshaling. The cold
	// path (Gen1 won, effective is its older entry) re-serializes.
	valueBytes := rawValue
	if !gen1Set {
		var err error
		valueBytes, err = s.marshalValue(effective)
		if err != nil {
			return fmt.Errorf("marshaling preloaded value: %w", err)
		}
	}

	if gen0Set {
		if err := writeCacheRaw(batch, gen0Byte, s.cacheType, id, tag, false, valueBytes); err != nil {
			return fmt.Errorf("persisting preloaded gen0 value: %w", err)
		}
	}

	if gen1Set {
		if err := writeCacheRaw(batch, gen1Byte, s.cacheType, id, tag, false, valueBytes); err != nil {
			return fmt.Errorf("persisting preloaded gen1 value: %w", err)
		}
	}

	return nil
}

func (s *protoSnapshotSlot[V]) ValidatePreload(attrID *raftcmdpb.AttributeID, rawValue []byte) error {
	typed := s.newValue()
	if err := typed.UnmarshalVT(rawValue); err != nil {
		return fmt.Errorf("unmarshal cacheType=0x%x: %w", s.cacheType, err)
	}
	id := attributes.U128FromBytes(attrID.GetId())
	for _, generation := range []kv.KV[attributes.U128, attributes.Entry[V]]{s.ac.Gen0(), s.ac.Gen1()} {
		if existing, ok := generation.Get(id); ok && existing.Tag != attrID.GetTag() {
			return fmt.Errorf("cacheType=0x%x: U128 collision with different tag", s.cacheType)
		}
	}

	return nil
}

func (s *protoSnapshotSlot[V]) IterKeys(genIndex int) iter.Seq[attributes.U128] {
	store := s.selectGen(genIndex)

	return func(yield func(attributes.U128) bool) {
		for u128 := range store.Iter() {
			if !yield(u128) {
				return
			}
		}
	}
}

func (s *protoSnapshotSlot[V]) RestoreEntry(genIndex int) func(u128 attributes.U128, rawValue []byte) error {
	store := s.selectGen(genIndex)

	return func(u128 attributes.U128, rawValue []byte) error {
		tag, deleted, valueBytes, err := parseLeanValue(rawValue)
		if err != nil {
			return err
		}

		// The flag byte at offset 8 distinguishes tombstones from live entries.
		// Tombstones are kept in cache to shadow any live row in gen1 (see
		// KeyStore.Tombstone). A live entry whose proto
		// marshals to zero bytes is valid and must round-trip as live
		// (EN-1377).
		if deleted {
			var zero V
			store.Put(u128, attributes.Entry[V]{Tag: tag, Data: zero, Deleted: true})

			return nil
		}

		v := s.newValue()

		if err := v.UnmarshalVT(valueBytes); err != nil {
			return err
		}

		store.Put(u128, attributes.Entry[V]{Tag: tag, Data: v})

		return nil
	}
}

// newProtoSnapshotSlot creates a cacheSnapshotSlot for a proto-backed AttributeCache.
func newProtoSnapshotSlot[V interface {
	MarshalVT() ([]byte, error)
	UnmarshalVT([]byte) error
	SizeVT() int
	MarshalToVT([]byte) (int, error)
}](cacheType byte, ac *cache.AttributeCache[V], newValue func() V) cacheSnapshotSlot {
	return &protoSnapshotSlot[V]{cacheType: cacheType, ac: ac, newValue: newValue}
}

// CacheSnapshotter handles persisting and restoring the in-memory cache
// (generations, reversions, bloom filters) to/from Pebble under the 0xFF prefix.
// Extracted from Machine to isolate pure IO serialization logic.
//
// The snapshotter does NOT retain a dal.RecoveryReader: Machine holds a
// snapshotter as a hot-path field (for MirrorPreload, which is a pure
// write operation), so a reader stored here would re-introduce indirect
// Pebble-read access from the hot path. Reader-bearing methods
// (RestoreFromStore, StartAsyncBloomPopulate, hasPersistedBloomBlocks) accept
// the reader as a parameter and are only called from non-hot-path contexts
// (Recovery, bootstrap).
type CacheSnapshotter struct {
	bloomMu              sync.Mutex
	bloomStopped         bool
	bloomPaused          bool
	bloomPopulatePending bool
	bloomPopulateReason  string
	logger               logging.Logger
	registry             *StateRegistry
	bloomFilters         *bloom.FilterSet
	slots                []cacheSnapshotSlot
	// slotByAttrCode maps attribute code bytes to the corresponding slot,
	// for the FSM apply path's MirrorPreload dispatch.
	slotByAttrCode map[byte]cacheSnapshotSlot

	// bloomExecutor ensures at most one background bloom goroutine runs at a time.
	// Interrupt cancels the current goroutine and waits for it to finish before
	// starting a new one. This avoids multiple concurrent writers on bloom filters.
	bloomExecutor *worker.SingleTaskExecutor
}

// NewCacheSnapshotter creates a CacheSnapshotter.
func NewCacheSnapshotter(logger logging.Logger, registry *StateRegistry, bloomFilters *bloom.FilterSet) *CacheSnapshotter {
	c := registry.Cache

	volumes := newProtoSnapshotSlot(dal.SubAttrVolume, c.Volumes, func() *raftcmdpb.VolumePair { return &raftcmdpb.VolumePair{} })
	metadata := newProtoSnapshotSlot(dal.SubAttrMetadata, c.AccountMetadata, func() *commonpb.MetadataValue { return &commonpb.MetadataValue{} })
	ledgers := newProtoSnapshotSlot(dal.SubAttrLedger, c.Ledgers, func() *commonpb.LedgerInfo { return &commonpb.LedgerInfo{} })
	boundaries := newProtoSnapshotSlot(dal.SubAttrBoundary, c.Boundaries, func() *raftcmdpb.LedgerBoundaries { return &raftcmdpb.LedgerBoundaries{} })
	references := newProtoSnapshotSlot(dal.SubAttrReference, c.References, func() *commonpb.TransactionReferenceValue { return &commonpb.TransactionReferenceValue{} })
	transactions := newProtoSnapshotSlot(dal.SubAttrTransaction, c.Transactions, func() *commonpb.TransactionState { return &commonpb.TransactionState{} })
	sinks := newProtoSnapshotSlot(dal.SubAttrSinkConfig, c.SinkConfigs, func() *commonpb.SinkConfig { return &commonpb.SinkConfig{} })
	numscriptVersions := newProtoSnapshotSlot(dal.SubAttrNumscriptVersion, c.NumscriptVersions, func() *commonpb.NumscriptVersionValue { return &commonpb.NumscriptVersionValue{} })
	numscriptContents := newProtoSnapshotSlot(dal.SubAttrNumscriptContent, c.NumscriptContents, func() *commonpb.NumscriptInfo { return &commonpb.NumscriptInfo{} })
	preparedQueries := newProtoSnapshotSlot(dal.SubAttrPreparedQuery, c.PreparedQueries, func() *commonpb.PreparedQuery { return &commonpb.PreparedQuery{} })
	ledgerMetadata := newProtoSnapshotSlot(dal.SubAttrLedgerMetadata, c.LedgerMetadata, func() *commonpb.MetadataValue { return &commonpb.MetadataValue{} })
	indexEntries := newProtoSnapshotSlot(dal.SubAttrIndex, c.Indexes, func() *commonpb.Index { return &commonpb.Index{} })
	accountIncarnations := newProtoSnapshotSlot(dal.SubAttrAccountIncarnation, c.AccountIncarnations, func() *commonpb.AccountIncarnation { return &commonpb.AccountIncarnation{} })

	return &CacheSnapshotter{
		logger:       logger,
		registry:     registry,
		bloomFilters: bloomFilters,
		slots: []cacheSnapshotSlot{
			volumes, metadata, ledgers, boundaries, references,
			transactions, sinks, numscriptVersions, numscriptContents,
			preparedQueries, ledgerMetadata, indexEntries, accountIncarnations,
		},
		slotByAttrCode: map[byte]cacheSnapshotSlot{
			dal.SubAttrVolume:             volumes,
			dal.SubAttrMetadata:           metadata,
			dal.SubAttrLedger:             ledgers,
			dal.SubAttrBoundary:           boundaries,
			dal.SubAttrReference:          references,
			dal.SubAttrTransaction:        transactions,
			dal.SubAttrSinkConfig:         sinks,
			dal.SubAttrNumscriptVersion:   numscriptVersions,
			dal.SubAttrNumscriptContent:   numscriptContents,
			dal.SubAttrPreparedQuery:      preparedQueries,
			dal.SubAttrLedgerMetadata:     ledgerMetadata,
			dal.SubAttrIndex:              indexEntries,
			dal.SubAttrAccountIncarnation: accountIncarnations,
		},
		bloomExecutor: worker.NewSingleTaskExecutor(logger),
	}
}

// MirrorPreload populates both in-memory generations and mirrors to 0xFF
// at both byte positions. attrCode (from the parent AttributeCoverage) picks
// the slot; value.raw_value carries the typed value bytes (vtproto-
// marshaled), and attrID carries the U128 + the xxh3 collision tag.
func (s *CacheSnapshotter) MirrorPreload(batch *dal.WriteSession, gen0Byte, gen1Byte byte, attrID *raftcmdpb.AttributeID, attrCode byte, value *raftcmdpb.AttributeValue) error {
	if attrID == nil || value == nil {
		return nil
	}

	slot, ok := s.slotByAttrCode[attrCode]
	if !ok {
		return nil
	}

	return slot.MirrorPreload(batch, gen0Byte, gen1Byte, attrID, value.GetRawValue())
}

// MirrorPreloadWithID seeds an incarnation-scoped cache slot. The caller has
// already validated the plan's canonical coverage ID and birth observation;
// only this cache identity is used for the in-memory and 0xFF mirrors.
func (s *CacheSnapshotter) MirrorPreloadWithID(batch *dal.WriteSession, gen0Byte, gen1Byte byte, identity attributes.IDWithTag, attrCode byte, value *raftcmdpb.AttributeValue) error {
	return s.MirrorPreload(batch, gen0Byte, gen1Byte, &raftcmdpb.AttributeID{Id: identity.ID.Bytes(), Tag: identity.Tag}, attrCode, value)
}

func (s *CacheSnapshotter) ValidatePreload(attrID *raftcmdpb.AttributeID, attrCode byte, value *raftcmdpb.AttributeValue) error {
	slot, ok := s.slotByAttrCode[attrCode]
	if !ok {
		return fmt.Errorf("unknown preload attr_code 0x%x", attrCode)
	}

	return slot.ValidatePreload(attrID, value.GetRawValue())
}

// ValidatePreloadWithID checks the cache slot the apply path will actually
// populate, rather than the canonical coverage slot used by the scope gate.
func (s *CacheSnapshotter) ValidatePreloadWithID(identity attributes.IDWithTag, attrCode byte, value *raftcmdpb.AttributeValue) error {
	return s.ValidatePreload(&raftcmdpb.AttributeID{Id: identity.ID.Bytes(), Tag: identity.Tag}, attrCode, value)
}

// persistLeanProtoEntries writes all entries from a KV store to 0xFF in lean format.
// Tombstones (entry.Deleted) are written as a 9-byte row with the flag byte
// set and no payload: entry.Data is never marshaled, so a tombstone cannot
// resurrect a value on restore.
func persistLeanProtoEntries[V interface {
	MarshalVT() ([]byte, error)
}](batch *dal.WriteSession, genByte, cacheType byte, store kv.KV[attributes.U128, attributes.Entry[V]]) error {
	for u128, entry := range store.Iter() {
		if entry.Deleted {
			if err := writeCacheRaw(batch, genByte, cacheType, u128, entry.Tag, true, nil); err != nil {
				return err
			}

			continue
		}

		valueBytes, err := entry.Data.MarshalVT()
		if err != nil {
			return fmt.Errorf("marshaling cache value: %w", err)
		}

		if err := writeCacheRaw(batch, genByte, cacheType, u128, entry.Tag, false, valueBytes); err != nil {
			return err
		}
	}

	return nil
}

// RestoreFromStore rebuilds the in-memory cache from Pebble (0xFF prefix).
// Called on restart (when store is up to date) and after follower sync.
//
// The cache-level meta key ([0xFF][CacheMetaKey]) and per-generation meta keys
// ([0xFF][gen][CacheGenMeta]) are written only on rotation, but per-entry rows
// ([0xFF][gen][cacheType][U128]) are written every batch by mergeSimpleWithCache.
// Recovery therefore must iterate the entry rows directly and treat any missing
// meta as "no rotation has happened yet" (currentGeneration=0, BaseIndex=0)
// rather than gating restoration on the meta sentinel.
func (s *CacheSnapshotter) RestoreFromStore(store dal.RecoveryReader) error {
	restoreStart := time.Now()
	if s.bloomFilters != nil {
		// Restore may follow a checkpoint replacement whose key set the current
		// filter never observed. Fail closed before the first fallible restore
		// step; successful synchronous restore or async population republishes
		// readiness after completeness is re-established.
		s.bloomFilters.SetReady(false)
	}

	s.registry.Cache.Reset()
	s.registry.Idempotency.Reset()
	s.registry.BackupJobs.Reset()

	reader, err := store.NewDirectReadHandle()
	if err != nil {
		return fmt.Errorf("creating read handle for restore: %w", err)
	}

	defer func() { _ = reader.Close() }()

	// Rebuild the idempotency bridge from Pebble. The Reset above cleared the
	// in-memory map, but the underlying Pebble entries survive snapshot
	// restoration — without this scan the FSM would re-accept already-applied
	// idempotent operations until the bridge naturally refilled, breaking the
	// at-most-once guarantee. See issue #300.
	if err := s.registry.Idempotency.RestoreFromStore(reader); err != nil {
		return fmt.Errorf("restoring idempotency bridge: %w", err)
	}

	// Rebuild the backup-jobs map from Pebble — same rationale as
	// Idempotency above. Active jobs survive across snapshot/restore and
	// the in-memory map must match what's on disk before the FSM accepts
	// a new BackupOrderStart.
	if err := s.registry.BackupJobs.RestoreFromStore(reader); err != nil {
		return fmt.Errorf("restoring backup jobs: %w", err)
	}

	// Read cache-level metadata if present. Pre-rotation, this key does not
	// exist; default to currentGeneration=0 and realign below.
	currentGen := uint64(0)
	metaAbsent := false

	metaVal, closer, err := store.Get([]byte{dal.ZoneCache, dal.SubCacheMeta})
	switch {
	case err == nil:
		meta := &raftcmdpb.CacheSnapshotMeta{}
		unmarshalErr := meta.UnmarshalVT(metaVal)
		closeErr := closer.Close()

		if unmarshalErr != nil {
			return fmt.Errorf("unmarshaling cache snapshot meta: %w", unmarshalErr)
		}

		if closeErr != nil {
			return fmt.Errorf("closing cache snapshot meta read: %w", closeErr)
		}

		currentGen = meta.GetCurrentGeneration()
	case errors.Is(err, pebble.ErrNotFound):
		// The meta key is written on rotation, so absence means either a
		// young store still in generation 0, or a store whose applied index
		// is real but whose cache zone carries no meta — a restored store
		// (PrepareForBackup preserves the applied index as the genesis
		// boundary but wipes the cache zone) or a pre-meta upgrade. The
		// realignment below disambiguates via the applied index.
		metaAbsent = true
	default:
		// Any other Get/closer failure is a real read error, not absence:
		// silently defaulting to gen0 would restore the wrong generation
		// mapping. Fail closed (EN-1527).
		return fmt.Errorf("reading cache snapshot meta: %w", err)
	}

	// Gen-byte mapping: gen0 at currentGeneration % 2, gen1 at the other byte.
	gen0Byte := byte(currentGen % 2)
	gen1Byte := byte((currentGen + 1) % 2)

	// Validate every row in the ZoneCache namespace before restoring. The
	// per-slot restore below iterates only known [gen][slotCode] sub-ranges,
	// so a row whose generation or attribute-type byte was flipped to a value
	// outside those ranges would be silently ignored — dropping a cache entry
	// written since the last bloom flush and reintroducing the very false
	// negative this PR closes. Classify the whole namespace once and fail on
	// anything that is not a recognised meta or slot row (EN-1527).
	if err := s.validateCacheNamespace(reader, gen0Byte, gen1Byte); err != nil {
		return fmt.Errorf("validating cache namespace: %w", err)
	}

	if err := s.restoreGeneration(reader, gen0Byte, 0); err != nil {
		return fmt.Errorf("restoring cache gen0 from byte %d: %w", gen0Byte, err)
	}

	if err := s.restoreGeneration(reader, gen1Byte, 1); err != nil {
		return fmt.Errorf("restoring cache gen1 from byte %d: %w", gen1Byte, err)
	}

	s.registry.Cache.SetCurrentGeneration(currentGen)

	// Absent meta with a non-genesis applied index: realign the generation
	// to the one the applied index falls into. Leaving it at 0 would make
	// admission's CheckCache see Gen(appliedIndex+1) as 2+ generations ahead
	// and reject every proposal as CacheUnreachable — and with admission
	// refusing all proposals, no apply ever runs CheckRotationNeeded to
	// catch the generation up.
	if metaAbsent {
		appliedIndex, err := query.ReadLastAppliedIndex(reader)
		if err != nil {
			return fmt.Errorf("reading applied index for generation realignment: %w", err)
		}

		s.registry.Cache.RealignGeneration(appliedIndex)
	}

	s.logger.WithFields(map[string]any{
		"duration":          time.Since(restoreStart).String(),
		"currentGeneration": s.registry.Cache.CurrentGeneration(),
	}).Infof("Restored cache from Pebble")

	// Restore bloom filters: load persisted blocks from Pebble, then replay
	// cache gen0+gen1 entries to fill the gap since the last rotation flush.
	// If no persisted blocks exist (first boot), fall back to a full attribute scan.
	// On the persisted-blocks (restart) path, restoreBloomFilters runs the
	// rebuild synchronously and returns once IsReady() is true -- closes
	// the EN-1410 window where replayWAL would race the rebuild and drive
	// rotations while !IsReady.
	if s.bloomFilters != nil && s.bloomFilters.Enabled() {
		if err := s.restoreBloomFilters(store); err != nil {
			return fmt.Errorf("restoring bloom filters: %w", err)
		}
	}

	return nil
}

// restoreGeneration restores a single cache generation from Pebble.
// genByte is the byte position in 0xFF keys; genIndex selects the
// in-memory generation to populate (0=gen0, 1=gen1).
//
// The per-generation meta key ([0xFF][gen][CacheGenMeta]) is only written on
// rotation. When absent, BaseIndex defaults to 0 (the pre-rotation value) and
// we still iterate the per-entry rows that mergeSimpleWithCache emits every
// batch.
func (s *CacheSnapshotter) restoreGeneration(reader dal.PebbleReader, genByte byte, genIndex int) error {
	// Read generation metadata if present.
	baseIndex := uint64(0)

	genMetaKey := []byte{dal.ZoneCache, genByte, dal.SubCacheGenMeta}

	genMetaVal, closer, err := reader.Get(genMetaKey)
	switch {
	case err == nil:
		genMeta := &raftcmdpb.CacheGenerationMeta{}
		unmarshalErr := genMeta.UnmarshalVT(genMetaVal)
		closeErr := closer.Close()

		if unmarshalErr != nil {
			return fmt.Errorf("unmarshaling gen meta: %w", unmarshalErr)
		}

		if closeErr != nil {
			return fmt.Errorf("closing gen meta read (byte %d): %w", genByte, closeErr)
		}

		baseIndex = genMeta.GetBaseIndex()
	case errors.Is(err, pebble.ErrNotFound):
		// Per-generation meta is only written on rotation; before the first
		// rotation it is legitimately absent and BaseIndex stays 0. Only
		// ErrNotFound is treated as absence.
	default:
		return fmt.Errorf("reading gen meta (byte %d): %w", genByte, err)
	}

	if genIndex == 0 {
		s.registry.Cache.BaseIndex.Gen0 = baseIndex
	} else {
		s.registry.Cache.BaseIndex.Gen1 = baseIndex
	}

	// Restore each cache type by iterating over its Pebble prefix.
	// All entries use lean format: [8-byte tag LE][1-byte flag][raw value proto bytes].
	for _, slot := range s.slots {
		restoreFn := slot.RestoreEntry(genIndex)

		lower := []byte{dal.ZoneCache, genByte, slot.CacheType()}
		upper := []byte{dal.ZoneCache, genByte, slot.CacheType() + 1}

		iter, err := reader.NewIter(&pebble.IterOptions{
			LowerBound: lower,
			UpperBound: upper,
		})
		if err != nil {
			return fmt.Errorf("creating cache iter for type 0x%02x: %w", slot.CacheType(), err)
		}

		for iter.First(); iter.Valid(); iter.Next() {
			key := iter.Key()
			// Key format: [0xFF][gen][type][16-byte U128]. Require the exact
			// shape — a short key would previously be skipped (dropping a live
			// cache entry) and a longer key silently truncated to 16 bytes.
			// Either is a corrupt row; fail closed rather than restore partial
			// cache state (EN-1527).
			if len(key) != 3+16 {
				_ = iter.Close()

				return fmt.Errorf("cache row for type 0x%02x has key length %d, expected %d — store corrupted", slot.CacheType(), len(key), 3+16)
			}

			u128 := attributes.U128FromBytes(key[3:19])

			value, err := iter.ValueAndErr()
			if err != nil {
				_ = iter.Close()

				return fmt.Errorf("reading cache value: %w", err)
			}

			if err := restoreFn(u128, value); err != nil {
				_ = iter.Close()

				return fmt.Errorf("restoring cache entry: %w", err)
			}
		}

		if err := iter.Error(); err != nil {
			_ = iter.Close()

			return fmt.Errorf("cache iter error: %w", err)
		}

		_ = iter.Close()
	}

	return nil
}

// validateCacheNamespace scans every row under ZoneCache and fails closed on
// any row that does not match a recognised shape. restoreGeneration only reads
// the known [gen][slotCode] sub-ranges, so this whole-namespace pass is what
// catches a row whose generation or attribute-type byte has drifted outside
// those ranges (corruption or a forward-incompatible binary). Without it such a
// row is silently ignored on restore, which can drop a cache entry written
// since the last bloom flush and republish a ready filter with a false
// negative — the invariant this PR closes (EN-1527).
//
// The recognised shapes are exactly what the persist path emits:
//   - [ZoneCache][SubCacheMeta]                     (2 bytes, global meta)
//   - [ZoneCache][gen][SubCacheGenMeta]             (3 bytes, per-gen meta)
//   - [ZoneCache][gen][slotCode][U128]              (19 bytes, cache entry)
//
// where gen is one of the two live generation bytes and slotCode is a
// registered cache slot. The valid slot set is derived from s.slots so this
// stays in lock-step with the persist side (no second hardcoded list).
func (s *CacheSnapshotter) validateCacheNamespace(reader dal.PebbleReader, gen0Byte, gen1Byte byte) error {
	validSlot := make(map[byte]struct{}, len(s.slots))
	for _, slot := range s.slots {
		validSlot[slot.CacheType()] = struct{}{}
	}

	iter, err := reader.NewIter(&pebble.IterOptions{
		LowerBound: []byte{dal.ZoneCache},
		UpperBound: []byte{dal.ZoneCache + 1},
	})
	if err != nil {
		return fmt.Errorf("creating cache namespace iter: %w", err)
	}

	defer func() { _ = iter.Close() }()

	for iter.First(); iter.Valid(); iter.Next() {
		key := iter.Key()

		// [ZoneCache][SubCacheMeta]: the single global meta key. It shares the
		// zone but never carries a generation byte, so it is validated by exact
		// match rather than as a [gen][...] row.
		if len(key) == 2 && key[1] == dal.SubCacheMeta {
			continue
		}

		// Everything else must be a [gen][...] row. The generation byte must be
		// one of the two live bytes; a value outside {gen0Byte, gen1Byte} means
		// the row belongs to no restored generation and would be silently
		// dropped.
		if len(key) < 3 || (key[1] != gen0Byte && key[1] != gen1Byte) {
			return fmt.Errorf("cache namespace row %x has unexpected shape or generation byte (live gens are %d and %d) — store corrupted", key, gen0Byte, gen1Byte)
		}

		switch key[2] {
		case dal.SubCacheGenMeta:
			// [ZoneCache][gen][SubCacheGenMeta]: per-generation meta, no suffix.
			if len(key) != 3 {
				return fmt.Errorf("cache gen-meta row %x has length %d, expected 3 — store corrupted", key, len(key))
			}
		default:
			// [ZoneCache][gen][slotCode][U128]: a cache entry. The slot code must
			// be registered and the key must carry a full 16-byte U128.
			if _, ok := validSlot[key[2]]; !ok {
				return fmt.Errorf("cache row %x has unknown attribute-type byte 0x%02x — store corrupted or written by an incompatible binary", key, key[2])
			}

			if len(key) != 3+16 {
				return fmt.Errorf("cache row %x for type 0x%02x has key length %d, expected %d — store corrupted", key, key[2], len(key), 3+16)
			}
		}
	}

	if err := iter.Error(); err != nil {
		return fmt.Errorf("iterating cache namespace: %w", err)
	}

	return nil
}

// restoreBloomFilters publishes a ready bloom on top of Pebble's
// persisted state. On a simple restart with a current projection seal,
// block restoration runs synchronously before this function returns: the cost
// is bounded (O(blocks) + O(cache gen0+gen1)) and running it inline
// closes the EN-1410 window where the replayWAL goroutine would
// otherwise race the background rebuild and drive cache rotations
// while !IsReady. With missing blocks, unsealed legacy blocks, or a seal
// stale against the durable applied index, the rebuild stays async because
// the full attribute scan via
// PopulateFromStore can take minutes on a large database -- blocking
// boot is unacceptable. The cold-start path's correctness is guarded
// separately at the cache-rotation site, which inhibits rotation while
// the bloom is still populating (see machine.go).
func (s *CacheSnapshotter) restoreBloomFilters(store dal.RecoveryReader) error {
	hasBlocks, err := s.hasPersistedBloomBlocks(store)
	if err != nil {
		// A probe failure is NOT first-boot: silently falling back to a full
		// attribute scan would republish a "ready" filter from a database whose
		// persisted blocks we could not even read, masking corruption. Fail
		// recovery so readiness stays false (EN-1527).
		return fmt.Errorf("probing persisted bloom blocks: %w", err)
	}

	if !hasBlocks {
		s.StartAsyncBloomPopulate(store, "first boot: no persisted bloom blocks")

		return nil
	}

	// Blocks exist: classify the whole namespace before choosing the restore
	// path. RestoreFromStore only visits enabled per-attribute sub-ranges, so a
	// row outside every enabled range would otherwise be silently skipped while
	// we still publish a ready filter (EN-1527).
	handle, err := store.NewDirectReadHandle()
	if err != nil {
		return fmt.Errorf("creating read handle to classify persisted bloom blocks: %w", err)
	}

	configDrift, classifyErr := s.bloomFilters.ClassifyPersistedNamespace(context.Background(), handle)
	_ = handle.Close()

	if classifyErr != nil {
		// Genuine corruption (unknown attribute-type byte or unparseable row).
		// Fail closed so readiness stays false rather than restoring a partial
		// filter (EN-1527).
		return fmt.Errorf("classifying persisted bloom blocks: %w", classifyErr)
	}

	if configDrift {
		// The incoming checkpoint can contain blocks for an attribute disabled
		// by its committed config. Those old-but-valid blocks belong to no
		// enabled filter, so the persisted set is stale for that config.
		// Take the full-rebuild path (async attribute scan) instead of trusting
		// the persisted blocks; do NOT abort, or the node could never boot far
		// enough to propose the config update that purges and rebuilds them.
		s.StartAsyncBloomPopulate(store, "bloom config drift on boot: persisted blocks stale for current config")

		return nil
	}
	verified, err := bloom.HasVerifiedProjection(store)
	if err != nil {
		return fmt.Errorf("checking Bloom projection provenance: %w", err)
	}
	if !verified {
		// Legacy nodes could leave valid-looking but incomplete blocks while
		// local flags disabled Bloom against an enabled committed config. The
		// full attribute scan is the only safe way to establish completeness.
		s.StartAsyncBloomPopulate(store, "Bloom projection seal absent or stale against applied index")

		return nil
	}

	return s.runBloomTaskSync(store, "restore from Pebble blocks", s.bloomFilters.RestoreFromStore)
}

// StartAsyncBloomPopulate interrupts any running bloom task and launches a
// new one that populates the bloom filters from a full Pebble attribute scan.
// Used on first boot and after bloom config changes. The reader is captured
// by the goroutine; the snapshotter itself does not retain it.
func (s *CacheSnapshotter) StartAsyncBloomPopulate(store dal.RecoveryReader, reason string) {
	s.bloomMu.Lock()
	defer s.bloomMu.Unlock()
	if s.bloomStopped {
		return
	}
	if s.bloomFilters == nil || !s.bloomFilters.Enabled() {
		// A committed disable invalidates any queued population. Cancel work
		// from the previous enabled snapshot without scanning the store.
		s.bloomPopulatePending = false
		s.bloomPopulateReason = ""
		s.bloomExecutor.Interrupt()

		return
	}
	if s.bloomPaused {
		// Do not retain store on the snapshotter: Recovery remains the sole
		// owner of Pebble read capability. One pending full population is enough
		// regardless of how many rebuild signals arrive while paused.
		s.bloomPopulatePending = true
		s.bloomPopulateReason = reason

		return
	}
	s.runBloomTask(store, reason, s.bloomFilters.PopulateFromStore)
}

// runBloomTaskBody runs loadFn + replayBloomFromCache + SetReadyIfEpoch
// in the calling goroutine using the provided context. Shared between
// runBloomTask (wraps it in a SingleTaskExecutor) and runBloomTaskSync
// (drives it inline on the boot path).
func (s *CacheSnapshotter) runBloomTaskBody(ctx context.Context, store dal.RecoveryReader, reason string, epoch uint64, trustedRestore bool, loadFn func(context.Context, dal.PebbleReader) error) error {
	start := time.Now()

	// Hold dbMu.RLock for the entire bloom load to prevent RestoreCheckpoint
	// from closing the DB while iterators are open. StopBackgroundTasks cancels
	// the context first, so the bloom iteration exits and releases the lock
	// before RestoreCheckpoint acquires the exclusive lock.
	reader, err := store.NewDirectReadHandle()
	if err != nil {
		return fmt.Errorf("creating read handle for bloom task: %w", err)
	}

	loadErr := loadFn(ctx, reader)
	_ = reader.Close()

	if loadErr != nil {
		return loadErr
	}

	if err := s.replayBloomFromCache(ctx); err != nil {
		return err
	}
	if trustedRestore {
		s.bloomFilters.MarkVerifiedRestore(epoch)
	}

	if !s.bloomFilters.SetReadyIfEpoch(epoch) {
		// The rarest interleaving (#391-class): a Rebuild bumped the epoch
		// while this task was scanning, so publishing readiness would have
		// exposed a half-populated filter. Skipping is the correct path —
		// the rebuild's own task republishes readiness.
		assert.Reachable("bloom SetReady skipped: rebuild raced populate", map[string]any{
			"reason": reason,
			"epoch":  epoch,
		})

		s.logger.WithFields(map[string]any{
			"reason": reason,
		}).Infof("Bloom task skipped SetReady: Rebuild occurred")

		return nil
	}

	s.logger.WithFields(map[string]any{
		"reason":   reason,
		"duration": time.Since(start).String(),
	}).Infof("Bloom task complete")

	return nil
}

// runBloomTask is the common entry point for background bloom work.
// It interrupts any in-flight task, captures the current epoch, and runs
// loadFn via the SingleTaskExecutor. See runBloomTaskBody for the actual
// load + replay + SetReady sequence.
func (s *CacheSnapshotter) runBloomTask(store dal.RecoveryReader, reason string, loadFn func(context.Context, dal.PebbleReader) error) {
	s.bloomExecutor.Interrupt()

	s.logger.WithFields(map[string]any{
		"reason": reason,
	}).Infof("Bloom background task starting")

	epoch := s.bloomFilters.Epoch()

	s.bloomExecutor.Run(context.Background(), func(ctx context.Context) error {
		return s.runBloomTaskBody(ctx, store, reason, epoch, false, loadFn)
	})
}

// runBloomTaskSync is the synchronous variant used on the restart path
// (persisted bloom blocks exist). It interrupts any in-flight async
// task, captures the current epoch, and runs the body inline against a
// background context. By the time it returns, the bloom is ready (or
// the call errored out), so the caller can safely begin work that
// relies on bloom completeness -- in particular replayWAL.
func (s *CacheSnapshotter) runBloomTaskSync(store dal.RecoveryReader, reason string, loadFn func(context.Context, dal.PebbleReader) error) error {
	s.bloomExecutor.Interrupt()

	s.logger.WithFields(map[string]any{
		"reason": reason,
	}).Infof("Bloom sync task starting")

	epoch := s.bloomFilters.Epoch()

	return s.runBloomTaskBody(context.Background(), store, reason, epoch, true, loadFn)
}

// hasPersistedBloomBlocks reports whether any persisted bloom block keys exist
// in Pebble. It returns an error on any read/iterator failure: a probe failure
// must never be silently converted into "no blocks" (first-boot), which would
// let recovery republish a ready bloom filter from an unreadable database and
// mask corruption (EN-1527).
func (s *CacheSnapshotter) hasPersistedBloomBlocks(store dal.RecoveryReader) (bool, error) {
	handle, err := store.NewDirectReadHandle()
	if err != nil {
		return false, fmt.Errorf("creating read handle to probe persisted bloom blocks: %w", err)
	}

	defer func() { _ = handle.Close() }()

	lower := []byte{dal.ZoneClusterPersistent, dal.SubGlobBloom}
	upper := []byte{dal.ZoneClusterPersistent, dal.SubGlobBloom + 1}

	iter, err := handle.NewIter(&pebble.IterOptions{
		LowerBound: lower,
		UpperBound: upper,
	})
	if err != nil {
		return false, fmt.Errorf("creating iterator to probe persisted bloom blocks: %w", err)
	}

	defer func() { _ = iter.Close() }()

	present := iter.First()
	if err := iter.Error(); err != nil {
		return false, fmt.Errorf("probing persisted bloom blocks: %w", err)
	}

	return present, nil
}

// replayBloomFromCache adds canonical-keyed cache slots from gen0 and gen1
// to the Bloom filters, filling gaps since the last rotation flush. Volume
// and account-metadata slots use birth-scoped IDs and are excluded: their
// canonical blocks are persisted with each successful proposal.
// Adding duplicates is harmless for a bloom filter.
//
// The filter snapshot is captured once so that all attribute types are resolved
// from the same snapshot. Without this, a concurrent Rebuild could swap the
// pointer between slots, causing some replays to target the old snapshot and
// others the new one.
//
// The context is checked periodically so that Interrupt() can cancel the
// replay quickly without blocking the FSM goroutine.
func (s *CacheSnapshotter) replayBloomFromCache(ctx context.Context) error {
	snap := s.bloomFilters.Snapshot()

	for _, slot := range s.slots {
		if slot.CacheType() == dal.SubAttrVolume || slot.CacheType() == dal.SubAttrMetadata {
			// These keys include the incarnation birth, whereas Bloom uses
			// canonical address-based hashes. Their complete canonical Bloom
			// blocks commit with each successful proposal, before the seal advances.
			continue
		}
		f := snap.FilterForAttrType(slot.CacheType())
		if f == nil {
			continue
		}

		for _, genIndex := range []int{0, 1} {
			for u128 := range slot.IterKeys(genIndex) {
				if err := ctx.Err(); err != nil {
					return err
				}

				f.Add(u128)
			}
		}
	}

	return nil
}

// Pause stops the current bloom task and rejects new starts until Resume.
// It is used while a checkpoint replaces the Pebble contents.
func (s *CacheSnapshotter) Pause() {
	s.bloomMu.Lock()
	s.bloomPaused = true
	if s.bloomFilters != nil && s.bloomFilters.Enabled() && !s.bloomFilters.IsReady() {
		// A not-ready filter may have an active population that Interrupt stops.
		// Preserve the work request so an early sync failure can resume it against
		// the still-current store instead of leaving acceleration disabled.
		s.bloomPopulatePending = true
		s.bloomPopulateReason = "resume Bloom population interrupted by follower sync"
	}
	s.bloomExecutor.Interrupt()
	s.bloomMu.Unlock()
}

// Resume reopens a snapshotter paused for checkpoint replacement and starts
// one full population when RestoreFromStore requested it during the pause.
// The reader is supplied by Recovery and is captured only by the task.
func (s *CacheSnapshotter) Resume(store dal.RecoveryReader) {
	s.bloomMu.Lock()
	defer s.bloomMu.Unlock()

	if s.bloomStopped {
		return
	}

	s.bloomPaused = false
	if !s.bloomPopulatePending {
		return
	}

	reason := s.bloomPopulateReason
	s.bloomPopulatePending = false
	s.bloomPopulateReason = ""
	if s.bloomFilters == nil || !s.bloomFilters.Enabled() {
		return
	}
	s.runBloomTask(store, reason, s.bloomFilters.PopulateFromStore)
}

// Stop permanently closes the snapshotter's background-work ownership.
func (s *CacheSnapshotter) Stop() {
	s.bloomMu.Lock()
	s.bloomStopped = true
	s.bloomPopulatePending = false
	s.bloomPopulateReason = ""
	s.bloomExecutor.Interrupt()
	s.bloomMu.Unlock()
}
