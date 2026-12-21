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
