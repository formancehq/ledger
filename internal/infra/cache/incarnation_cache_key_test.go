package cache

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

func TestIncarnationCacheKeyDoesNotExposePreviousBirth(t *testing.T) {
	t.Parallel()
	c, err := New(100, nil)
	require.NoError(t, err)
	canonical := []byte("ledger/account\x01status")
	owner := attributes.KeyIdentity([]byte("ledger/account"))
	oldBirth := attributes.MakeIncarnationCacheKey(owner, 41, attributes.KeyIdentity(canonical))
	newBirth := attributes.MakeIncarnationCacheKey(owner, 42, attributes.KeyIdentity(canonical))
	oldValue := commonpb.NewStringValue("old")
	c.AccountMetadata.Gen0().Put(oldBirth.ID, attributes.Entry[*commonpb.MetadataValue]{Tag: oldBirth.Tag, Data: oldValue})

	// The same U128 slots are the ones persisted under 0xFF and restored into
	// a generation. Rotating the old entry to Gen1 must not expose it under
	// the new incarnation's cache identity.
	c.AccountMetadata.Rotate()
	_, oldFound := c.AccountMetadata.Get(oldBirth.ID)
	_, newFound := c.AccountMetadata.Get(newBirth.ID)
	require.True(t, oldFound)
	require.False(t, newFound)

	newValue := commonpb.NewStringValue("new")
	c.AccountMetadata.Put(newBirth.ID, attributes.Entry[*commonpb.MetadataValue]{Tag: newBirth.Tag, Data: newValue})
	got, found := c.AccountMetadata.Get(newBirth.ID)
	require.True(t, found)
	require.Same(t, newValue, got.Data)
}
