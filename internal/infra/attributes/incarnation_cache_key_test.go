package attributes

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/pkg/kv"
)

func TestLegacyIncarnationCacheKeySeparatesBirthsFromPrimaryIdentity(t *testing.T) {
	t.Parallel()
	canonical := []byte("ledger/account\x01status")

	primary := append([]byte(nil), canonical...)
	first := LegacyIncarnationCacheKey(KeyIdentity(canonical), 41)
	second := LegacyIncarnationCacheKey(KeyIdentity(canonical), 42)
	primaryID, _ := MakeKey(canonical)

	require.NotEqual(t, first.ID, second.ID)
	require.NotEqual(t, first.ID, primaryID)
	require.NotEqual(t, second.ID, primaryID)
	require.Equal(t, first, LegacyIncarnationCacheKey(KeyIdentity(canonical), 41))
	require.Equal(t, primary, canonical, "cache identity must not modify the primary or Bloom key")
	require.NotEqual(t, primaryID, LegacyIncarnationCacheKey(KeyIdentity(canonical), 0).ID)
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
