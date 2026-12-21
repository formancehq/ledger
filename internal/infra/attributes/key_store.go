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
func (s *KeyStore[K, T]) Put(canonical []byte, value T) (kv.Optional[T], IDWithTag, error) {
	return s.PutForBirth(canonical, value, kv.None[uint64]())
}

// PutForBirth updates the canonical slot and returns the previous live value
// of the same account birth. Volume counting sees a reopened cell as new.
func (s *KeyStore[K, T]) PutForBirth(canonical []byte, value T, birth kv.Optional[uint64]) (kv.Optional[T], IDWithTag, error) {
	key := KeyIdentity(canonical)
	existing, found, err := s.lookup(canonical, key, birth)
	if err != nil {
		return kv.None[T](), IDWithTag{}, err
	}

	s.M.Put(key.ID, Entry[T]{Tag: key.Tag, Data: value, BirthSequence: birth.Value(), HasBirth: birth.IsDefined()})
	if found && !existing.Deleted {
		return kv.Some(existing.Data), key, nil
	}

	return kv.None[T](), key, nil
}

// Get retrieves a value by canonical key. Tombstones are treated as absent.
func (s *KeyStore[K, T]) Get(canonical []byte) (value T, id U128, err error) {
	return s.GetForBirth(canonical, kv.None[uint64]())
}

// GetForBirth returns only the account birth selected by the covered owner read.
func (s *KeyStore[K, T]) GetForBirth(canonical []byte, birth kv.Optional[uint64]) (value T, id U128, err error) {
	key := KeyIdentity(canonical)
	entry, found, err := s.lookup(canonical, key, birth)
	if err != nil {
		return value, key.ID, err
	}
	if !found || entry.Deleted {
		return value, key.ID, domain.ErrNotFound
	}

	return entry.Data, key.ID, nil
}

func (s *KeyStore[K, T]) lookup(canonical []byte, key IDWithTag, birth kv.Optional[uint64]) (Entry[T], bool, error) {
	var entry Entry[T]
	var found bool
	if birth.IsDefined() {
		// Keep collisions visible to the caller even when the colliding
		// entry belongs to a different birth.
		match := func(entry Entry[T]) bool {
			return entry.Tag != key.Tag || entry.MatchesBirth(birth.Value())
		}
		if source, ok := s.M.(interface {
			GetMatching(U128, func(Entry[T]) bool) (Entry[T], bool)
		}); ok {
			entry, found = source.GetMatching(key.ID, match)
		} else {
			entry, found = s.M.Get(key.ID)
			found = found && match(entry)
		}
	} else {
		entry, found = s.M.Get(key.ID)
	}
	if found && entry.Tag != key.Tag {
		return Entry[T]{}, false, newErrCollisionDetected(canonical, entry.Tag, key.Tag)
	}

	return entry, found && (birth.IsDefined() || !entry.HasBirth), nil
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
// data (paul-nicolas review on #359). Mirrors Get's collision handling.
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
	return s.TombstoneForBirth(canonical, kv.None[uint64]())
}

// TombstoneForBirth records absence at the canonical key for the selected birth.
func (s *KeyStore[K, T]) TombstoneForBirth(canonical []byte, birth kv.Optional[uint64]) (id U128, tag uint64, err error) {
	key := KeyIdentity(canonical)
	_, found, err := s.lookup(canonical, key, birth)
	if err != nil {
		return key.ID, key.Tag, err
	}
	if !found {
		return key.ID, key.Tag, domain.ErrNotFound
	}

	s.M.Put(key.ID, Entry[T]{Tag: key.Tag, BirthSequence: birth.Value(), HasBirth: birth.IsDefined(), Deleted: true})

	return key.ID, key.Tag, nil
}

type Entry[T any] struct {
	Tag           uint64
	Data          T
	BirthSequence uint64
	HasBirth      bool
	Deleted       bool
}

func (e Entry[T]) MatchesBirth(birth uint64) bool {
	return e.HasBirth && e.BirthSequence == birth
}

func (e Entry[T]) Birth() kv.Optional[uint64] {
	if e.HasBirth {
		return kv.Some(e.BirthSequence)
	}

	return kv.None[uint64]()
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

	values    map[K]T
	deletions map[K]struct{}
	scratch   []byte // reusable buffer for Get — single-goroutine use only
	// accountBirth selects the covered lifetime. An absent owner bypasses
	// the parent on reads. Transient absence markers are unbound.
	accountBirth func(K) (kv.Optional[uint64], error)
}

// SetAccountBirthResolver configures lifetime checks for account attributes.
func (s *DerivedKeyStore[K, T]) SetAccountBirthResolver(resolve func(K) (kv.Optional[uint64], error)) {
	s.accountBirth = resolve
}

func (s *DerivedKeyStore[K, T]) Put(canonical K, value T) {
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

// GetBase reads the parent cache for the covered account birth while ignoring
// this proposal's local overlay. Callers must check coverage before using it.
func (s *DerivedKeyStore[K, T]) GetBase(canonical K) (value T, err error) {
	s.scratch = canonical.AppendBytes(s.scratch[:0])
	if s.accountBirth != nil {
		birth, birthErr := s.accountBirth(canonical)
		if birthErr != nil {
			var zero T

			return zero, birthErr
		}
		if !birth.IsDefined() {
			var zero T

			return zero, domain.ErrNotFound
		}
		v, _, err := s.writer.GetForBirth(s.scratch, birth)

		return v, err
	}

	v, _, err := s.parent.Get(s.scratch)

	return v, err
}

func (s *DerivedKeyStore[K, T]) Delete(canonical K) {
	delete(s.values, canonical)
	s.deletions[canonical] = struct{}{}
}

func (s *DerivedKeyStore[K, T]) writeBirth(key K) (kv.Optional[uint64], error) {
	if s.accountBirth != nil {
		return s.accountBirth(key)
	}

	return kv.None[uint64](), nil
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

		birth, err := s.writeBirth(k)
		if err != nil {
			return nil, nil, err
		}
		overwrite, idWithTag, err := s.writer.PutForBirth(canonical, v, birth)
		if err != nil {
			return nil, nil, err
		}

		touched = append(touched, Update[K, T]{
			Key:          k,
			ID:           idWithTag.ID,
			Tag:          idWithTag.Tag,
			CanonicalKey: canonical,
			Birth:        birth,
			Old:          overwrite,
			New:          v,
		})
	}

	deletions := make([]Deletion[K], 0, len(s.deletions))
	for k := range s.deletions {
		s.scratch = k.AppendBytes(s.scratch[:0])
		canonical := append([]byte(nil), s.scratch...)

		birth, err := s.writeBirth(k)
		if err != nil {
			return nil, nil, err
		}
		id, tag, err := s.writer.TombstoneForBirth(canonical, birth)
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
			Birth:        birth,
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
	clear(s.values)
	clear(s.deletions)
}

type Update[K Key, T any] struct {
	Key          K
	ID           U128
	Tag          uint64
	CanonicalKey []byte
	Birth        kv.Optional[uint64]
	Old          kv.Optional[T]
	New          T
}

type Deletion[K Key] struct {
	Key          K
	ID           U128
	Tag          uint64
	CanonicalKey []byte
	Birth        kv.Optional[uint64]
}
