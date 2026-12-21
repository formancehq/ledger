package attributes

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/pkg/kv"
)

// testKey is a Key implementation for testing.
type testKey struct {
	name string
}

func (k testKey) AppendBytes(dst []byte) []byte { return append(dst, k.name...) }

// newTestKV creates a simple KV store for tests using ShardedMap with a hash function for U128.
func newTestKV[V any]() kv.KV[U128, V] {
	return kv.NewShardedMap[U128, V](func(k U128) uint64 { return k.Hi() })
}

func newTestKeyStore() *KeyStore[testKey, string] {
	return NewKeyStore[testKey, string](newTestKV[Entry[string]]())
}

func BenchmarkKeyStorePutExisting(b *testing.B) {
	store := newTestKeyStore()
	canonical := []byte("benchmark-key")
	if _, _, err := store.Put(canonical, "value"); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, _, err := store.Put(canonical, "value"); err != nil {
			b.Fatal(err)
		}
	}
}

type publishBarrierKV struct {
	kv.KV[U128, Entry[string]]

	candidateTag uint64
	published    chan struct{}
	release      chan struct{}
}

func (m *publishBarrierKV) Put(id U128, entry Entry[string]) {
	m.KV.Put(id, entry)
	m.pauseAfterCandidate(entry)
}

// GetAndPut also traps the original publish-before-validation path. It is
// deliberately present even though the current KV interface no longer uses it.
func (m *publishBarrierKV) GetAndPut(id U128, entry Entry[string]) (Entry[string], bool) {
	old, existed := m.Get(id)
	m.KV.Put(id, entry)
	m.pauseAfterCandidate(entry)

	return old, existed
}

func (m *publishBarrierKV) pauseAfterCandidate(entry Entry[string]) {
	if entry.Tag != m.candidateTag {
		return
	}
	close(m.published)
	<-m.release
}

func TestKeyStorePutRejectsBeforePublication(t *testing.T) {
	t.Parallel()
	canonical := []byte("publication-window")
	id, tag := MakeKey(canonical)
	raw := newTestKV[Entry[string]]()
	raw.Put(id, Entry[string]{Tag: tag + 1, Data: "original"})
	barrier := &publishBarrierKV{
		KV:           raw,
		candidateTag: tag,
		published:    make(chan struct{}),
		release:      make(chan struct{}),
	}
	store := NewKeyStore[testKey, string](barrier)
	done := make(chan error, 1)
	go func() {
		_, _, err := store.Put(canonical, "candidate")
		done <- err
	}()

	var observedCandidate bool
	var err error
	select {
	case <-barrier.published:
		entry, _ := raw.Get(id)
		observedCandidate = entry.Tag == tag
		close(barrier.release)
		err = <-done
	case err = <-done:
	}
	var collision *ErrCollisionDetected
	require.ErrorAs(t, err, &collision)
	require.False(t, observedCandidate, "a rejected value was visible before rollback")
	entry, ok := raw.Get(id)
	require.True(t, ok)
	require.Equal(t, tag+1, entry.Tag)
}

func TestKeyStorePut(t *testing.T) {
	t.Parallel()

	t.Run("new key returns no old value", func(t *testing.T) {
		t.Parallel()

		store := newTestKeyStore()

		oldVal, idWithTag, err := store.Put([]byte("account:alice"), "balance-1000")
		require.NoError(t, err)
		require.False(t, oldVal.IsDefined())
		require.NotEqual(t, U128{}, idWithTag.ID)
		require.NotEqual(t, uint64(0), idWithTag.Tag)
	})

	t.Run("overwrite returns old value", func(t *testing.T) {
		t.Parallel()

		store := newTestKeyStore()

		_, _, err := store.Put([]byte("account:alice"), "old-value")
		require.NoError(t, err)

		oldVal, _, err := store.Put([]byte("account:alice"), "new-value")
		require.NoError(t, err)
		require.True(t, oldVal.IsDefined())
		require.Equal(t, "old-value", oldVal.Value())
	})

	t.Run("different keys produce different IDs", func(t *testing.T) {
		t.Parallel()

		store := newTestKeyStore()

		_, id1, err := store.Put([]byte("account:alice"), "val-a")
		require.NoError(t, err)
		_, id2, err := store.Put([]byte("account:bob"), "val-b")
		require.NoError(t, err)

		require.NotEqual(t, id1.ID, id2.ID)
	})
}

func TestKeyStoreGet(t *testing.T) {
	t.Parallel()

	t.Run("existing key", func(t *testing.T) {
		t.Parallel()

		store := newTestKeyStore()

		_, _, err := store.Put([]byte("my-key"), "my-value")
		require.NoError(t, err)

		val, id, err := store.Get([]byte("my-key"))
		require.NoError(t, err)
		require.Equal(t, "my-value", val)
		require.NotEqual(t, U128{}, id)
	})

	t.Run("non-existent key returns ErrNotFound", func(t *testing.T) {
		t.Parallel()

		store := newTestKeyStore()

		_, _, err := store.Get([]byte("missing-key"))
		require.ErrorIs(t, err, domain.ErrNotFound)
	})

	t.Run("overwritten value returns latest", func(t *testing.T) {
		t.Parallel()

		store := newTestKeyStore()

		_, _, err := store.Put([]byte("key"), "first")
		require.NoError(t, err)
		_, _, err = store.Put([]byte("key"), "second")
		require.NoError(t, err)

		val, _, err := store.Get([]byte("key"))
		require.NoError(t, err)
		require.Equal(t, "second", val)
	})
}

func TestKeyStoreTombstone(t *testing.T) {
	t.Parallel()

	t.Run("existing key", func(t *testing.T) {
		t.Parallel()

		store := newTestKeyStore()

		_, _, err := store.Put([]byte("to-delete"), "some-value")
		require.NoError(t, err)

		id, _, err := store.Tombstone([]byte("to-delete"))
		require.NoError(t, err)
		require.NotEqual(t, U128{}, id)

		// Should not be found after deletion
		_, _, err = store.Get([]byte("to-delete"))
		require.ErrorIs(t, err, domain.ErrNotFound)
	})

	t.Run("non-existent key returns ErrNotFound", func(t *testing.T) {
		t.Parallel()

		store := newTestKeyStore()

		_, _, err := store.Tombstone([]byte("never-existed"))
		require.ErrorIs(t, err, domain.ErrNotFound)
	})
}

func TestErrCollisionDetected(t *testing.T) {
	t.Parallel()

	err := newErrCollisionDetected([]byte{0xAB, 0xCD}, 111, 222)
	require.Error(t, err)
	require.Contains(t, err.Error(), "collision detected")
	require.Contains(t, err.Error(), "ABCD")
	require.Contains(t, err.Error(), "111")
	require.Contains(t, err.Error(), "222")
	require.Equal(t, []byte{0xAB, 0xCD}, err.Bytes)
	require.Equal(t, uint64(111), err.OriginalTag)
	require.Equal(t, uint64(222), err.NewTag)
}

func TestKeyHasherMakeKey(t *testing.T) {
	t.Parallel()

	kh := NewKeyHasher()

	t.Run("deterministic", func(t *testing.T) {
		t.Parallel()

		id1, tag1 := kh.MakeKey([]byte("test"))
		id2, tag2 := kh.MakeKey([]byte("test"))
		require.Equal(t, id1, id2)
		require.Equal(t, tag1, tag2)
	})

	t.Run("different inputs", func(t *testing.T) {
		t.Parallel()

		id1, tag1 := kh.MakeKey([]byte("alpha"))
		id2, tag2 := kh.MakeKey([]byte("beta"))
		require.NotEqual(t, id1, id2)
		require.NotEqual(t, tag1, tag2)
	})
}

func TestDerivedKeyStorePutGetDelete(t *testing.T) {
	t.Parallel()

	t.Run("put and get local value", func(t *testing.T) {
		t.Parallel()

		store := newTestKeyStore()
		derived := NewDerivedKeyStore[testKey, string](store)

		derived.Put(testKey{name: "key1"}, "value1")
		val, err := derived.Get(testKey{name: "key1"})
		require.NoError(t, err)
		require.Equal(t, "value1", val)
	})

	t.Run("get falls back to underlying store", func(t *testing.T) {
		t.Parallel()

		store := newTestKeyStore()
		_, _, err := store.Put([]byte("key2"), "from-store")
		require.NoError(t, err)

		derived := NewDerivedKeyStore[testKey, string](store)
		val, err := derived.Get(testKey{name: "key2"})
		require.NoError(t, err)
		require.Equal(t, "from-store", val)
	})

	t.Run("get returns ErrNotFound for deleted key", func(t *testing.T) {
		t.Parallel()

		store := newTestKeyStore()
		_, _, err := store.Put([]byte("key3"), "exists")
		require.NoError(t, err)

		derived := NewDerivedKeyStore[testKey, string](store)
		derived.Delete(testKey{name: "key3"})

		// A deleted key reads as absent (ErrNotFound), like a committed tombstone.
		_, err = derived.Get(testKey{name: "key3"})
		require.ErrorIs(t, err, domain.ErrNotFound)
	})

	t.Run("get returns a present zero value without error", func(t *testing.T) {
		t.Parallel()

		store := newTestKeyStore()
		derived := NewDerivedKeyStore[testKey, string](store)

		// A staged write of the zero value is present: Get returns it with no error.
		derived.Put(testKey{name: "z"}, "")
		val, err := derived.Get(testKey{name: "z"})
		require.NoError(t, err)
		require.Empty(t, val)
	})

	t.Run("put after delete restores the value", func(t *testing.T) {
		t.Parallel()

		store := newTestKeyStore()
		derived := NewDerivedKeyStore[testKey, string](store)

		derived.Put(testKey{name: "k"}, "first")
		derived.Delete(testKey{name: "k"})

		_, err := derived.Get(testKey{name: "k"})
		require.ErrorIs(t, err, domain.ErrNotFound)

		derived.Put(testKey{name: "k"}, "restored")
		val, err := derived.Get(testKey{name: "k"})
		require.NoError(t, err)
		require.Equal(t, "restored", val)
	})

	t.Run("local value shadows underlying store", func(t *testing.T) {
		t.Parallel()

		store := newTestKeyStore()
		_, _, err := store.Put([]byte("shadow-key"), "original")
		require.NoError(t, err)

		derived := NewDerivedKeyStore[testKey, string](store)
		derived.Put(testKey{name: "shadow-key"}, "override")

		val, err := derived.Get(testKey{name: "shadow-key"})
		require.NoError(t, err)
		require.Equal(t, "override", val)
	})
}

func TestDerivedKeyStoreMerge(t *testing.T) {
	t.Parallel()

	t.Run("merge puts into underlying store", func(t *testing.T) {
		t.Parallel()

		store := newTestKeyStore()
		derived := NewDerivedKeyStore[testKey, string](store)

		derived.Put(testKey{name: "a"}, "alpha")
		derived.Put(testKey{name: "b"}, "beta")

		updates, deletions, err := derived.Merge()
		require.NoError(t, err)
		require.Len(t, updates, 2)
		require.Empty(t, deletions)

		// Verify underlying store has the values
		val, _, err := store.Get([]byte("a"))
		require.NoError(t, err)
		require.Equal(t, "alpha", val)

		val, _, err = store.Get([]byte("b"))
		require.NoError(t, err)
		require.Equal(t, "beta", val)
	})

	t.Run("merge with overwrite reports old value and old base index", func(t *testing.T) {
		t.Parallel()

		store := newTestKeyStore()
		_, _, err := store.Put([]byte("existing"), "old")
		require.NoError(t, err)

		derived := NewDerivedKeyStore[testKey, string](store)
		derived.Put(testKey{name: "existing"}, "new")

		updates, _, err := derived.Merge()
		require.NoError(t, err)
		require.Len(t, updates, 1)
		require.True(t, updates[0].Old.IsDefined())
		require.Equal(t, "old", updates[0].Old.Value())
		require.Equal(t, "new", updates[0].New)
	})

	t.Run("merge deletions", func(t *testing.T) {
		t.Parallel()

		store := newTestKeyStore()
		_, _, err := store.Put([]byte("to-remove"), "value")
		require.NoError(t, err)

		derived := NewDerivedKeyStore[testKey, string](store)
		derived.Delete(testKey{name: "to-remove"})

		updates, deletions, err := derived.Merge()
		require.NoError(t, err)
		require.Empty(t, updates)
		require.Len(t, deletions, 1)
		require.Equal(t, testKey{name: "to-remove"}, deletions[0].Key)

		// Verify the key is removed from the underlying store
		_, _, err = store.Get([]byte("to-remove"))
		require.ErrorIs(t, err, domain.ErrNotFound)
	})

	t.Run("merge deletion of non-existent key is dropped", func(t *testing.T) {
		t.Parallel()

		store := newTestKeyStore()
		derived := NewDerivedKeyStore[testKey, string](store)

		derived.Delete(testKey{name: "ghost"})

		// Ghost deletions must NOT surface as a Deletion entry — otherwise
		// flushAttributeAndCache would write an on-disk tombstone for a
		// key the in-memory cache has no matching entry for, breaking the
		// cache/disk equality invariant. See DerivedKeyStore.Merge.
		updates, deletions, err := derived.Merge()
		require.NoError(t, err)
		require.Empty(t, updates)
		require.Empty(t, deletions)
	})
}

func TestAbsentIncarnationUsesProposalOverlayButNotOldCache(t *testing.T) {
	t.Parallel()
	store := newTestKeyStore()
	key := testKey{name: "transient:a"}
	_, _, err := store.Put([]byte(key.name), "old-canonical-slot")
	require.NoError(t, err)
	derived := NewDerivedKeyStore(store)
	derived.SetAccountBirthResolver(func(testKey) (kv.Optional[uint64], error) {
		return kv.None[uint64](), nil
	})
	_, err = derived.Get(key)
	require.ErrorIs(t, err, domain.ErrNotFound)
	derived.Put(key, "in-proposal")
	value, err := derived.Get(key)
	require.NoError(t, err)
	require.Equal(t, "in-proposal", value)
	derived.Reset()
	_, err = derived.Get(key)
	require.ErrorIs(t, err, domain.ErrNotFound)

	derived.Put(key, "absence-marker")
	updates, _, err := derived.Merge()
	require.NoError(t, err)
	require.Equal(t, KeyIdentity([]byte(key.name)).ID, updates[0].ID)
	derived.Reset()
	_, err = derived.Get(key)
	require.ErrorIs(t, err, domain.ErrNotFound, "canonical writes must remain unreachable without an incarnation")
	derived.Delete(key)
	_, deletions, err := derived.Merge()
	require.NoError(t, err)
	require.Len(t, deletions, 1, "absence markers must still be tombstoned in the canonical slot")
	_, _, err = store.Get([]byte(key.name))
	require.ErrorIs(t, err, domain.ErrNotFound)
}

func TestKeyStoreReplacesAccountBirthInCanonicalSlot(t *testing.T) {
	t.Parallel()
	store := newTestKeyStore()
	canonical := []byte("ledger/account\x01status")
	key := KeyIdentity(canonical)
	oldBirth, newBirth := kv.Some(uint64(41)), kv.Some(uint64(42))

	_, written, err := store.PutForBirth(canonical, "old", oldBirth)
	require.NoError(t, err)
	require.Equal(t, key, written)
	_, _, err = store.GetForBirth(canonical, newBirth)
	require.ErrorIs(t, err, domain.ErrNotFound)

	prior, written, err := store.PutForBirth(canonical, "new", newBirth)
	require.NoError(t, err)
	require.Equal(t, key, written)
	require.False(t, prior.IsDefined())
	value, _, err := store.GetForBirth(canonical, newBirth)
	require.NoError(t, err)
	require.Equal(t, "new", value)
	_, _, err = store.GetForBirth(canonical, oldBirth)
	require.ErrorIs(t, err, domain.ErrNotFound)

	_, _, err = store.TombstoneForBirth(canonical, newBirth)
	require.NoError(t, err)
	entry, ok := store.GetEntry(canonical)
	require.True(t, ok)
	require.True(t, entry.Deleted)
	require.Equal(t, newBirth, entry.Birth())
}
