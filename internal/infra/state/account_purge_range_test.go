package state

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func TestDeleteAccountCurrentAttributesKeepsNeighborAddress(t *testing.T) {
	t.Parallel()
	_, store, attrs := newTestMachine(t)
	account := domain.AccountKey{LedgerName: "ledger", Account: "a"}
	neighbor := domain.AccountKey{LedgerName: "ledger", Account: "ab"}
	batch := store.OpenWriteSession()
	for _, key := range []domain.AccountKey{account, neighbor} {
		_, err := attrs.Metadata.Set(batch, (domain.MetadataKey{AccountKey: key, Key: "owner"}).Bytes(), commonpb.NewStringValue(key.Account))
		require.NoError(t, err)
		for _, color := range []string{"", "RED"} {
			_, err = attrs.Volume.Set(batch, domain.NewVolumeKey(key.LedgerName, key.Account, "USD/2", color).Bytes(), &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(1)})
			require.NoError(t, err)
		}
	}
	require.NoError(t, batch.Commit())

	batch = store.OpenWriteSession()
	require.NoError(t, deleteAccountCurrentAttributes(batch, account))
	require.NoError(t, batch.Commit())

	for _, color := range []string{"", "RED"} {
		value, err := attrs.Volume.Get(store, domain.NewVolumeKey(account.LedgerName, account.Account, "USD/2", color).Bytes())
		require.NoError(t, err)
		require.Nil(t, value)
		value, err = attrs.Volume.Get(store, domain.NewVolumeKey(neighbor.LedgerName, neighbor.Account, "USD/2", color).Bytes())
		require.NoError(t, err)
		require.NotNil(t, value)
	}
	value, err := attrs.Metadata.Get(store, (domain.MetadataKey{AccountKey: account, Key: "owner"}).Bytes())
	require.NoError(t, err)
	require.Nil(t, value)
	value, err = attrs.Metadata.Get(store, (domain.MetadataKey{AccountKey: neighbor, Key: "owner"}).Bytes())
	require.NoError(t, err)
	require.NotNil(t, value)
}
