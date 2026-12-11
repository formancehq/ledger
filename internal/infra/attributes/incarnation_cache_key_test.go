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
	first := MakeIncarnationCacheKey(canonical, 41)
	second := MakeIncarnationCacheKey(canonical, 42)
	primaryID, _ := MakeKey(canonical)

	require.NotEqual(t, first.ID, second.ID)
	require.NotEqual(t, first.ID, primaryID)
	require.NotEqual(t, second.ID, primaryID)
	require.Equal(t, first, MakeIncarnationCacheKey(canonical, 41))
	require.Equal(t, primary, canonical, "cache identity must not modify the primary or Bloom key")
	require.Equal(t, IDWithTag{ID: primaryID, Tag: Tag64(canonical)}, MakeIncarnationCacheKey(canonical, 0))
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
}

func TestKeyStoreExplicitIncarnationSlots(t *testing.T) {
	t.Parallel()
	store := newTestKeyStore()
	canonical := []byte("ledger/account\x01status")
	oldBirth := MakeIncarnationCacheKey(canonical, 41)
	newBirth := MakeIncarnationCacheKey(canonical, 42)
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
