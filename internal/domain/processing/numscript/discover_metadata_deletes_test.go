package numscript

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
)

// TestMetadataDeletes pins the overlay keys built from a script's deletions,
// and that a script deleting nothing leaves the overlay field nil.
func TestMetadataDeletes(t *testing.T) {
	t.Parallel()

	require.Nil(t, metadataDeletes("ledger", nil))

	key := func(account, key string) domain.MetadataKey {
		return domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: "ledger", Account: account}, Key: key}
	}
	require.Equal(t, map[domain.MetadataKey]struct{}{
		key("users:001", "a"): {},
		key("users:002", "b"): {},
	}, metadataDeletes("ledger", []AccountMetadataDeletion{
		{Account: "users:001", Key: "a"},
		{Account: "users:002", Key: "b"},
	}))
}
