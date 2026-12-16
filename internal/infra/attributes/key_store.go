package attributes

import (
	"errors"
	"fmt"

	"github.com/zeebo/xxh3"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/pkg/kv"
)

type ErrCollisionDetected struct {
	Bytes       []byte
	OriginalTag uint64
	NewTag      uint64
}

func (e *ErrCollisionDetected) Error() string {
	return fmt.Sprintf("collision detected, bytes: %02X, original_tag: %d, new_tag: %d", e.Bytes, e.OriginalTag, e.NewTag)
}

func newErrCollisionDetected(bytes []byte, originalTag, newTag uint64) *ErrCollisionDetected {
	return &ErrCollisionDetected{
		Bytes:       bytes,
		OriginalTag: originalTag,
		NewTag:      newTag,
	}
}

// KeyHasher computes (U128, tag64) from canonical bytes using unseeded XXH3.
// The cache U128 layer does not need per-cluster keying — see
// processing.HashGenerator for the structure that does.
type KeyHasher struct{}

// NewKeyHasher creates a new KeyHasher.
func NewKeyHasher() *KeyHasher {
	return &KeyHasher{}
}

// MakeKey computes (U128, tag64) from canonical bytes using XXH3.
// Lock-free: XXH3 functions are stateless.
func (kh *KeyHasher) MakeKey(canonical []byte) (U128, uint64) {
	u := xxh3.Hash128(canonical)
	tag := xxh3.Hash(canonical)

	return NewU128(u.Hi, u.Lo), tag
}

// Store is a thin wrapper around map[U128]Entry[T] that enforces
// the (u128, tag64) collision check on Get/Put.
type KeyStore[K Key, T any] struct {
	hasher  *KeyHasher
	M       kv.KV[U128, Entry[T]]
	scratch []byte // reusable buffer for GetKey — single-goroutine use only
}

func NewKeyStore[K Key, T any](m kv.KV[U128, Entry[T]]) *KeyStore[K, T] {
	return &KeyStore[K, T]{
		hasher: NewKeyHasher(),
		M:      m,
	}
}

// GetKey retrieves a value by typed key, reusing an internal scratch buffer
// to avoid allocating canonical bytes on every call.
// Not safe for concurrent use.
func (s *KeyStore[K, T]) GetKey(key K) (value T, id U128, err error) {
	s.scratch = key.AppendBytes(s.scratch[:0])

	return s.Get(s.scratch)
}

// Put inserts or overwrites the entry for canonical key.
// If an entry already exists under the same U128 but with a different tag,
// ErrCollisionDetected is returned and the store is left unchanged.
// Returns the old value (if any) and the new ID+tag.
func (s *KeyStore[K, T]) Put(canonical []byte, value T) (oldValue kv.Optional[T], idWithTag IDWithTag, err error) {
	id, tag := s.hasher.MakeKey(canonical)

	return s.PutWithID(canonical, IDWithTag{ID: id, Tag: tag}, value)
}

// PutWithID writes to an explicitly selected cache slot. Account attributes
// use this with an incarnation-scoped ID while their primary Pebble key stays
// canonical. The caller must derive the ID from the same canonical key and
// birth token used by admission's plan resolver.
func (s *KeyStore[K, T]) PutWithID(canonical []byte, identity IDWithTag, value T) (oldValue kv.Optional[T], idWithTag IDWithTag, err error) {
	id, tag := identity.ID, identity.Tag

	newEntry := Entry[T]{Tag: tag, Data: value}

	// The FSM is the sole writer; admission may read concurrently. Check the
	// visible entry before publishing, so a rejected collision is never seen
	// by admission between a write and a rollback.
	existing, existed := s.M.Get(id)
	if existed && existing.Tag != tag {
		return kv.None[T](), IDWithTag{}, newErrCollisionDetected(canonical, existing.Tag, tag)
	}

	s.M.Put(id, newEntry)
	if existed {
		if existing.Deleted {
			// Matching tombstone: revive without an old value.
			return kv.None[T](), IDWithTag{
				ID:  id,
				Tag: tag,
			}, nil
		}

		return kv.Some(existing.Data), IDWithTag{
			ID:  id,
			Tag: tag,
		}, nil
	}

	return kv.None[T](), IDWithTag{
		ID:  id,
		Tag: tag,
	}, nil
}

// Get retrieves a value by canonical key.
// Tombstoned entries (Deleted=true) are treated as not found.
// If U128 exists but tag mismatches, collision is detected locally.
func (s *KeyStore[K, T]) Get(canonical []byte) (value T, id U128, err error) {
	id, tag := s.hasher.MakeKey(canonical)

	return s.GetWithID(canonical, IDWithTag{ID: id, Tag: tag})
}

// GetWithID reads the incarnation-scoped cache slot. It does not consult the
// canonical slot, so an old account lifetime cannot satisfy a new one's read.
func (s *KeyStore[K, T]) GetWithID(canonical []byte, identity IDWithTag) (value T, id U128, err error) {
	id, tag := identity.ID, identity.Tag

	entry, ok := s.M.Get(id)
	if !ok {
		var zero T

		return zero, id, domain.ErrNotFound
	}

	if entry.Tag != tag {
		var zero T

		return zero, id, newErrCollisionDetected(canonical, entry.Tag, tag)
	}
	if entry.Deleted {
		var zero T

		return zero, id, domain.ErrNotFound
	}

	return entry.Data, id, nil
}

// GetEntry returns the raw Entry for canonical key, including the
// Deleted tombstone flag. Unlike Get, it does NOT treat tombstones as
// absent — that distinction lets callers skip keys deleted between scan and
// apply without also skipping cache-evicted keys (#359).
//
// Returns (entry, true) when the key is in the underlying map AND the
// stored tag matches the canonical key. A tag mismatch (U128 collision
// with a different canonical key) returns (zero, false) — treating it
// as "not in cache for this key" is the only safe answer: returning the
// other entry would let the caller make a decision against unrelated
// data (paul-nicolas review on #359). Mirrors the collision handling in Get.
func (s *KeyStore[K, T]) GetEntry(canonical []byte) (Entry[T], bool) {
	id, tag := s.hasher.MakeKey(canonical)

	entry, ok := s.M.Get(id)
	if !ok {
		return Entry[T]{}, false
	}

	if entry.Tag != tag {
		return Entry[T]{}, false
	}

	return entry, true
}

// Tombstone records the entry as deleted in the current generation without
// removing it from the underlying store. On the dual-generation
// AttributeCache, Put writes the tombstone to Gen0. Any pre-existing Gen1
// entry is left untouched: the Gen0 tombstone shadows it on every read, and
// the stale Gen1 row is purged on the next rotation. This mirrors the
// single-byte writeCacheTombstone the FSM issues in the same batch, keeping
// the in-memory cache equal to disk for the same applied index (invariant #1).
//
// Returns domain.ErrNotFound only when the key is absent from both
// generations. The caller (DerivedKeyStore.Merge) treats this as an
// idempotent no-op — legitimate for mirror-ingest paths that apply Delete
// logs without a prior existence check, and safe under invariant #1 (no
// downstream tombstone is written, so cache and disk stay aligned).
//
// Tombstones age out naturally via rotation. They remain cache-resident until
// then, so an admission-side CacheHit remains valid for in-flight proposals.
func (s *KeyStore[K, T]) Tombstone(canonical []byte) (id U128, tag uint64, err error) {
	id, tag = s.hasher.MakeKey(canonical)

	return s.TombstoneWithID(canonical, IDWithTag{ID: id, Tag: tag})
}

// TombstoneWithID marks one incarnation's cache slot absent without touching
// any older lifetime's slot. The old slot ages out through cache rotation.
func (s *KeyStore[K, T]) TombstoneWithID(canonical []byte, identity IDWithTag) (id U128, tag uint64, err error) {
	id, tag = identity.ID, identity.Tag

	entry, ok := s.M.Get(id)
	if !ok {
		return id, tag, domain.ErrNotFound
	}

	if entry.Tag != tag {
		return id, tag, newErrCollisionDetected(canonical, entry.Tag, tag)
	}

	var zero T
	s.M.Put(id, Entry[T]{Tag: tag, Data: zero, Deleted: true})

	return id, tag, nil
}

type Entry[T any] struct {
	Tag     uint64
	Data    T
	Deleted bool
}

// DerivedKeyStore overlays a local map of writes/deletions on top of a
// ParentReader for reads and a *KeyStore for the eventual Merge writes.
//
// The two roles are split so the read side can be wrapped by the
// coverage gate (state.gatedScope) without touching the writer path.
// Writes always go through the concrete *KeyStore: Merge mutates the
// parent registry directly, not via the interface.
type DerivedKeyStore[K Key, T any] struct {
	parent ParentReader[K, T]
	writer *KeyStore[K, T]

	operationPrevious map[K]overlayPrevious[T]
	values            map[K]T
	deletions         map[K]struct{}
	scratch           []byte // reusable buffer for Get — single-goroutine use only
	// cacheIdentity selects an incarnation-scoped cache slot. A false result
	// means no incarnation exists: reads bypass the parent cache, while a
	// write can still use the canonical slot for transient absence markers.
	cacheIdentity func(K) (IDWithTag, bool, error)
}

// SetCacheIdentityResolver configures account-lifetime cache addressing.
// Install it only on account-scoped attribute stores, before proposal use.
func (s *DerivedKeyStore[K, T]) SetCacheIdentityResolver(resolve func(K) (IDWithTag, bool, error)) {
	s.cacheIdentity = resolve
}

func (s *DerivedKeyStore[K, T]) Put(canonical K, value T) {
	s.recordOperation(canonical)
	delete(s.deletions, canonical)
	s.values[canonical] = value
}

// Get returns a value from local writes, or falls back to the parent
// KeyStore. A key deleted in this batch returns ErrNotFound, like a
// committed tombstone in the parent store. The returned value MUST NOT
// be mutated in place — use AsReader()/Mutate() on the proto type to
// obtain a safe mutable clone.
//
// The coverage gate is enforced one layer up (state.gatedScope wrapping
// the WriteSet that owns this DerivedKeyStore), so the read here does
// not double-check coverage. parent is the underlying KeyStore — a
// fallthrough miss returns the bare ErrNotFound, not *ErrCoverageMiss.
func (s *DerivedKeyStore[K, T]) Get(canonical K) (value T, err error) {
	if _, ok := s.deletions[canonical]; ok {
		var zero T

		return zero, domain.ErrNotFound
	}

	if localV, ok := s.values[canonical]; ok {
		return localV, nil
	}

	return s.GetBase(canonical)
}

// GetBase reads the parent cache with incarnation addressing while ignoring
// this proposal's local overlay. Callers must check coverage before using it.
func (s *DerivedKeyStore[K, T]) GetBase(canonical K) (value T, err error) {
	s.scratch = canonical.AppendBytes(s.scratch[:0])
	if s.cacheIdentity != nil {
		identity, present, identityErr := s.cacheIdentity(canonical)
		if identityErr != nil {
			var zero T

			return zero, identityErr
		}
		if !present {
			var zero T

			return zero, domain.ErrNotFound
		}
		v, _, err := s.writer.GetWithID(s.scratch, identity)

		return v, err
	}

	v, _, err := s.parent.Get(s.scratch)

	return v, err
}

func (s *DerivedKeyStore[K, T]) Delete(canonical K) {
	s.recordOperation(canonical)
	delete(s.values, canonical)
	s.deletions[canonical] = struct{}{}
}

// writeIdentity retains the canonical fallback for transient absence markers.
// Reads must instead treat an absent incarnation as not found.
func (s *DerivedKeyStore[K, T]) writeIdentity(key K, canonical []byte) (IDWithTag, error) {
	if s.cacheIdentity != nil {
		identity, present, err := s.cacheIdentity(key)
		if err != nil || present {
			return identity, err
		}
	}

	return KeyIdentity(canonical), nil
}

func (s *DerivedKeyStore[K, T]) Merge() ([]Update[K, T], []Deletion[K], error) {
	// Reuse scratch for serializing canonical keys during Put/Delete,
	// but allocate independent copies for each Update.CanonicalKey.
	// The scratch buffer is shared with Get(), which may overwrite it
	// when processing a subsequent entry in the same PrepareEntries batch.

	touched := make([]Update[K, T], 0, len(s.values))
	for k, v := range s.values {
		s.scratch = k.AppendBytes(s.scratch[:0])
		canonical := append([]byte(nil), s.scratch...)

		identity, err := s.writeIdentity(k, canonical)
		if err != nil {
			return nil, nil, err
		}
		overwrite, idWithTag, err := s.writer.PutWithID(canonical, identity, v)
		if err != nil {
			return nil, nil, err
		}

		touched = append(touched, Update[K, T]{
			Key:          k,
			ID:           idWithTag.ID,
			Tag:          idWithTag.Tag,
			CanonicalKey: canonical,
			Old:          overwrite,
			New:          v,
		})
	}

	deletions := make([]Deletion[K], 0, len(s.deletions))
	for k := range s.deletions {
		s.scratch = k.AppendBytes(s.scratch[:0])
		canonical := append([]byte(nil), s.scratch...)

		identity, err := s.writeIdentity(k, canonical)
		if err != nil {
			return nil, nil, err
		}
		id, tag, err := s.writer.TombstoneWithID(canonical, identity)
		if err != nil {
			// Genuinely absent: writer.Tombstone returns ErrNotFound when the
			// underlying AttributeCache misses on the key in BOTH generations
			// (Get uses a gen0→gen1 fallback, so ErrNotFound here is a "not
			// anywhere" signal). Skip the deletion entirely — writing a
			// downstream disk tombstone would drift the persisted state past
			// the in-memory cache (invariant #1). Legitimate for mirror-
			// ingest paths that apply Delete logs without a prior existence
			// check; handlers that do a Get-first business check surface
			// their own domain error before Delete is queued here.
			if errors.Is(err, domain.ErrNotFound) {
				continue
			}

			return nil, nil, err
		}

		deletions = append(deletions, Deletion[K]{
			Key:          k,
			ID:           id,
			Tag:          tag,
			CanonicalKey: canonical,
		})
	}

	return touched, deletions, nil
}

// DirtyValues returns the uncommitted local values written during the current batch.
func (s *DerivedKeyStore[K, T]) DirtyValues() map[K]T {
	return s.values
}

// DirtyDeletions returns keys deleted during the current batch. A key written
// and then deleted appears here only, so callers observe the final write set.
func (s *DerivedKeyStore[K, T]) DirtyDeletions() map[K]struct{} {
	return s.deletions
}

// Parent returns the read-side parent of this overlay. May be a *KeyStore
// (recovery/sync) or a preload.View sub-reader (FSM hot path).
func (s *DerivedKeyStore[K, T]) Parent() ParentReader[K, T] {
	return s.parent
}

// NewDerivedKeyStore builds a DerivedKeyStore whose read-side parent is the
// underlying KeyStore directly. The coverage gate is enforced one layer up
// (state.gatedScope) rather than threaded through the parent, so the
// DerivedKeyStore stays a pure in-batch overlay that falls through to the
// underlying store on miss.
func NewDerivedKeyStore[K Key, T any](store *KeyStore[K, T]) *DerivedKeyStore[K, T] {
	return &DerivedKeyStore[K, T]{
		parent:    store,
		writer:    store,
		values:    make(map[K]T),
		deletions: make(map[K]struct{}),
	}
}

// Reset clears the local overlay for reuse without reallocating maps.
func (s *DerivedKeyStore[K, T]) Reset() {
	s.operationPrevious = nil
	clear(s.values)
	clear(s.deletions)
}

type Update[K Key, T any] struct {
	Key          K
	ID           U128
	Tag          uint64
	CanonicalKey []byte
	Old          kv.Optional[T]
	New          T
}

type Deletion[K Key] struct {
	Key          K
	ID           U128
	Tag          uint64
	CanonicalKey []byte
}

// overlayPrevious retains an operation's first local state without reading the parent.
type overlayPrevious[T any] struct {
	value            T
	present, deleted bool
}

// BeginOperation starts a bounded journal of subsequent overlay mutations.
func (s *DerivedKeyStore[K, T]) BeginOperation() {
	s.operationPrevious = make(map[K]overlayPrevious[T])
}
func (s *DerivedKeyStore[K, T]) recordOperation(key K) {
	if s.operationPrevious == nil {
		return
	}
	if _, exists := s.operationPrevious[key]; exists {
		return
	}
	value, present := s.values[key]
	_, deleted := s.deletions[key]
	s.operationPrevious[key] = overlayPrevious[T]{value: value, present: present, deleted: deleted}
}

// OperationPrevious returns the local state at operation start. Parent reads remain the caller's responsibility.
func (s *DerivedKeyStore[K, T]) OperationPrevious(key K) (T, bool, bool) {
	previous := s.operationPrevious[key]

	return previous.value, previous.present, previous.deleted
}

// OperationOverlay selects only keys mutated by the current operation.
func (s *DerivedKeyStore[K, T]) OperationOverlay() (map[K]T, map[K]struct{}) {
	values := make(map[K]T)
	deletions := make(map[K]struct{})
	for key := range s.operationPrevious {
		if value, exists := s.values[key]; exists {
			values[key] = value
		}
		if _, exists := s.deletions[key]; exists {
			deletions[key] = struct{}{}
		}
	}

	return values, deletions
}

// ExchangeOverlay swaps local overlays without publishing to the parent cache.
func (s *DerivedKeyStore[K, T]) ExchangeOverlay(values map[K]T, deletions map[K]struct{}) (map[K]T, map[K]struct{}) {
	oldValues, oldDeletions := s.values, s.deletions
	s.values, s.deletions = values, deletions

	return oldValues, oldDeletions
}
