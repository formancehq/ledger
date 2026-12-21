package cache

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

func TestAccountCacheMatchesBirthWithinPredictedHorizon(t *testing.T) {
	t.Parallel()
	c, err := New(100, nil)
	require.NoError(t, err)
	key := attributes.KeyIdentity([]byte("ledger/account\x01status"))
	oldValue := commonpb.NewStringValue("old")
	c.AccountMetadata.Put(key.ID, attributes.Entry[*commonpb.MetadataValue]{Tag: key.Tag, Data: oldValue, BirthSequence: 41, HasBirth: true})
	c.AccountMetadata.Rotate()

	require.Equal(t, CacheHit, c.AccountMetadata.CheckAccountCache(1, key, 41, true))
	require.Equal(t, CacheMiss, c.AccountMetadata.CheckAccountCache(101, key, 41, true))
	require.Equal(t, CacheMiss, c.AccountMetadata.CheckAccountCache(1, key, 42, true))
	require.Equal(t, CacheMiss, c.AccountMetadata.CheckAccountCache(1, key, 41, false))
	require.Equal(t, CacheUnreachable, c.AccountMetadata.CheckAccountCache(201, key, 41, false))

	newValue := commonpb.NewStringValue("new")
	c.AccountMetadata.Put(key.ID, attributes.Entry[*commonpb.MetadataValue]{Tag: key.Tag, Data: newValue, BirthSequence: 42, HasBirth: true})
	got, _, found := c.AccountMetadata.GetAccountEntry(key, 42)
	require.True(t, found)
	require.Same(t, newValue, got.Data)
	require.Equal(t, CacheHit, c.AccountMetadata.CheckAccountCache(101, key, 42, true))
}
