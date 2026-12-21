package state

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/pkg/kv"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func TestAbsentIncarnationUsesProposalOverlayButNotOldCache(t *testing.T) {
	t.Parallel()
	fsm, _, _ := newTestMachine(t)
	account := fsm.Registry.AccountMetadata
	store := account.KeyStore()
	key := domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: "ledger", Account: "transient:a"}, Key: "status"}
	_, _, err := store.Put(key.Bytes(), &raftcmdpb.AccountMetadataValue{Payload: commonpb.NewStringValue("old-canonical-slot")})
	require.NoError(t, err)
	derived := account.derive(func(domain.MetadataKey) (kv.Optional[uint64], error) {
		return kv.None[uint64](), nil
	})
	_, err = derived.Get(key)
	require.ErrorIs(t, err, domain.ErrNotFound)
	derived.Put(key, commonpb.NewStringValue("in-proposal"))
	value, err := derived.Get(key)
	require.NoError(t, err)
	require.Equal(t, "in-proposal", value.GetStringValue())
	derived.Reset()
	_, err = derived.Get(key)
	require.ErrorIs(t, err, domain.ErrNotFound)

	derived.Put(key, commonpb.NewStringValue("absence-marker"))
	updates, _, err := derived.Merge()
	require.NoError(t, err)
	require.Equal(t, attributes.KeyIdentity(key.Bytes()).ID, updates[0].ID)
	derived.Reset()
	_, err = derived.Get(key)
	require.ErrorIs(t, err, domain.ErrNotFound, "canonical writes must remain unreachable without an incarnation")
	derived.Delete(key)
	_, deletions, err := derived.Merge()
	require.NoError(t, err)
	require.Len(t, deletions, 1, "absence markers must still be tombstoned in the canonical slot")
	_, _, err = store.Get(key.Bytes())
	require.ErrorIs(t, err, domain.ErrNotFound)
}

func TestAccountCacheEntryReplacesBirthInCanonicalSlot(t *testing.T) {
	t.Parallel()
	fsm, _, _ := newTestMachine(t)
	account := fsm.Registry.AccountMetadata
	key := domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: "ledger", Account: "alice"}, Key: "status"}
	canonical := attributes.KeyIdentity(key.Bytes())
	birth := kv.Some(uint64(41))
	derived := account.derive(func(domain.MetadataKey) (kv.Optional[uint64], error) {
		return birth, nil
	})
	derived.Put(key, commonpb.NewStringValue("old"))
	updates, _, err := derived.Merge()
	require.NoError(t, err)
	require.Len(t, updates, 1)
	require.Equal(t, canonical.ID, updates[0].ID)
	derived.Reset()

	birth = kv.Some(uint64(42))
	_, err = derived.Get(key)
	require.ErrorIs(t, err, domain.ErrNotFound)
	derived.Put(key, commonpb.NewStringValue("new"))
	updates, _, err = derived.Merge()
	require.NoError(t, err)
	require.Len(t, updates, 1)
	require.Equal(t, canonical.ID, updates[0].ID)
	require.False(t, updates[0].Old.IsDefined())
	derived.Reset()

	value, err := derived.Get(key)
	require.NoError(t, err)
	require.Equal(t, "new", value.GetStringValue())
	birth = kv.Some(uint64(41))
	_, err = derived.Get(key)
	require.ErrorIs(t, err, domain.ErrNotFound)

	birth = kv.Some(uint64(42))
	derived.Delete(key)
	_, deletions, err := derived.Merge()
	require.NoError(t, err)
	require.Len(t, deletions, 1)
	entry, ok := account.KeyStore().GetEntry(key.Bytes())
	require.True(t, ok)
	require.True(t, entry.Deleted)
	require.NotNil(t, entry.Data.BirthSequence)
	require.Equal(t, birth.Value(), entry.Data.GetBirthSequence())
	require.Nil(t, entry.Data.GetPayload())
}

func TestAccountCacheEntryFindsCandidateBeforeResolvingBirth(t *testing.T) {
	t.Parallel()
	fsm, _, _ := newTestMachine(t)
	account := fsm.Registry.AccountMetadata
	key := domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: "ledger", Account: "alice"}, Key: "status"}
	id := attributes.KeyIdentity(key.Bytes())
	calls := 0
	derived := account.derive(func(domain.MetadataKey) (kv.Optional[uint64], error) {
		calls++

		return kv.Some(uint64(42)), nil
	})

	_, err := derived.Get(key)
	require.ErrorIs(t, err, domain.ErrNotFound)
	require.Zero(t, calls, "an empty canonical slot needs no owner read")

	cache := fsm.Registry.Cache.AccountMetadata
	cache.Gen0().Put(id.ID, attributes.Entry[*raftcmdpb.AccountMetadataValue]{
		Tag: id.Tag, Data: &raftcmdpb.AccountMetadataValue{BirthSequence: new(uint64(42))}, Deleted: true,
	})
	_, err = derived.Get(key)
	require.ErrorIs(t, err, domain.ErrNotFound)
	require.Zero(t, calls, "a tombstone with no live fallback needs no owner read")

	cache.Gen0().Put(id.ID, attributes.Entry[*raftcmdpb.AccountMetadataValue]{Tag: id.Tag ^ 1})
	derived.Put(key, commonpb.NewStringValue("new"))
	_, _, err = derived.Merge()
	var collision *attributes.ErrCollisionDetected
	require.ErrorAs(t, err, &collision)
	require.Zero(t, calls, "write must check the canonical slot before reading the owner")

	empty := domain.MetadataKey{AccountKey: key.AccountKey, Key: "fresh"}
	derived.Reset()
	derived.Put(empty, commonpb.NewStringValue("first"))
	updates, _, err := derived.Merge()
	require.NoError(t, err)
	require.Len(t, updates, 1)
	require.False(t, updates[0].Old.IsDefined())
	require.Equal(t, 1, calls, "a cold write still needs a birth for the new value")
	entry, found := account.KeyStore().GetEntry(empty.Bytes())
	require.True(t, found)
	require.Equal(t, uint64(42), entry.Data.GetBirthSequence())
}

func TestAccountCacheEntryKeepsMatchingGen1Fallback(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		deleted bool
	}{
		{name: "live"},
		{name: "tombstone", deleted: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			fsm, _, _ := newTestMachine(t)
			key := domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: "ledger", Account: "alice"}, Key: "status"}
			id := attributes.KeyIdentity(key.Bytes())
			cache := fsm.Registry.Cache.AccountMetadata
			prior := commonpb.NewStringValue("current Gen1")
			cache.Gen1().Put(id.ID, attributes.Entry[*raftcmdpb.AccountMetadataValue]{
				Tag: id.Tag, Data: accountMetadataValue(prior, new(uint64(42))),
			})
			var old *commonpb.MetadataValue
			if !test.deleted {
				old = commonpb.NewStringValue("old Gen0")
			}
			cache.Gen0().Put(id.ID, attributes.Entry[*raftcmdpb.AccountMetadataValue]{
				Tag: id.Tag, Data: accountMetadataValue(old, new(uint64(41))), Deleted: test.deleted,
			})
			reads := 0
			derived := fsm.Registry.AccountMetadata.derive(func(domain.MetadataKey) (kv.Optional[uint64], error) {
				reads++

				return kv.Some(uint64(42)), nil
			})
			value, err := derived.Get(key)
			require.NoError(t, err)
			require.Equal(t, prior, value)
			require.Equal(t, 1, reads)

			derived.Put(key, commonpb.NewStringValue("new"))
			updates, _, err := derived.Merge()
			require.NoError(t, err)
			require.Len(t, updates, 1)
			require.Equal(t, kv.Some(prior), updates[0].Old)
			require.Equal(t, 2, reads)

			// Restore the stale Gen0 entry so deletion must find the current Gen1 value.
			cache.Gen0().Put(id.ID, attributes.Entry[*raftcmdpb.AccountMetadataValue]{
				Tag: id.Tag, Data: accountMetadataValue(old, new(uint64(41))), Deleted: test.deleted,
			})
			derived.Reset()
			derived.Delete(key)
			_, deletions, err := derived.Merge()
			require.NoError(t, err)
			require.Len(t, deletions, 1)
			require.Equal(t, id.ID, deletions[0].ID)
			require.Equal(t, id.Tag, deletions[0].Tag)

			derived.Reset()
			_, err = derived.Get(key)
			require.ErrorIs(t, err, domain.ErrNotFound, "the current Gen0 tombstone shadows Gen1")
			gen1, found := cache.Gen1().Get(id.ID)
			require.True(t, found)
			require.Equal(t, prior, gen1.Data.GetPayload())

			// An unrelated Gen1 entry remains a collision even when its birth differs.
			cache.Gen0().Put(id.ID, attributes.Entry[*raftcmdpb.AccountMetadataValue]{
				Tag: id.Tag, Data: accountMetadataValue(old, new(uint64(41))), Deleted: test.deleted,
			})
			gen1.Tag ^= 1
			gen1.Data = accountMetadataValue(prior, new(uint64(43)))
			cache.Gen1().Put(id.ID, gen1)
			_, err = derived.Get(key)
			var collision *attributes.ErrCollisionDetected
			require.ErrorAs(t, err, &collision)
			require.Equal(t, gen1.Tag, collision.OriginalTag)
			require.Equal(t, id.Tag, collision.NewTag)
		})
	}
}
