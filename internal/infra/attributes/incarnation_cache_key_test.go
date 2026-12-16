package attributes

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
)

func TestIncarnationCacheKeySeparatesBirthsFromPrimaryIdentity(t *testing.T) {
	t.Parallel()
	canonical := []byte("ledger/account\x01status")

	primary := append([]byte(nil), canonical...)
	first := MakeIncarnationCacheKey(KeyIdentity(canonical), 41)
	second := MakeIncarnationCacheKey(KeyIdentity(canonical), 42)
	primaryID, _ := MakeKey(canonical)

	require.NotEqual(t, first.ID, second.ID)
	require.NotEqual(t, first.ID, primaryID)
	require.NotEqual(t, second.ID, primaryID)
	require.Equal(t, first, MakeIncarnationCacheKey(KeyIdentity(canonical), 41))
	require.Equal(t, primary, canonical, "cache identity must not modify the primary or Bloom key")
	require.NotEqual(t, primaryID, MakeIncarnationCacheKey(KeyIdentity(canonical), 0).ID)
}

func TestAbsentIncarnationUsesProposalOverlayButNotOldCache(t *testing.T) {
	t.Parallel()
	store := newTestKeyStore()
	key := testKey{name: "transient:a"}
	_, _, err := store.Put([]byte(key.name), "old-canonical-slot")
	require.NoError(t, err)
	derived := NewDerivedKeyStore(store)
	derived.SetCacheIdentityResolver(func(testKey) (IDWithTag, bool, error) {
		return IDWithTag{}, false, nil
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

func TestKeyStoreExplicitIncarnationSlots(t *testing.T) {
	t.Parallel()
	store := newTestKeyStore()
	canonical := []byte("ledger/account\x01status")

	oldBirth := MakeIncarnationCacheKey(KeyIdentity(canonical), 41)
	newBirth := MakeIncarnationCacheKey(KeyIdentity(canonical), 42)
	_, written, err := store.PutWithID(canonical, oldBirth, "old")
	require.NoError(t, err)
	require.Equal(t, oldBirth, written)
	_, _, err = store.GetWithID(canonical, newBirth)
	require.Error(t, err)
	_, _, err = store.PutWithID(canonical, newBirth, "new")
	require.NoError(t, err)
	value, _, err := store.GetWithID(canonical, newBirth)
	require.NoError(t, err)
	require.Equal(t, "new", value)
	_, _, err = store.TombstoneWithID(canonical, newBirth)
	require.NoError(t, err)
	_, _, err = store.GetWithID(canonical, newBirth)
	require.Error(t, err)
	value, _, err = store.GetWithID(canonical, oldBirth)
	require.NoError(t, err)
	require.Equal(t, "old", value)
}
