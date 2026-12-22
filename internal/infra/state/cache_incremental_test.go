package state

import (
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestFlushAttributeStagesIndependentCacheValues(t *testing.T) {
	t.Parallel()

	store := newTestStore(t)
	batch := store.OpenWriteSession()
	attr := attributes.New().Ledger
	update := func(name string, id uint32) attributes.Update[domain.LedgerKey, *commonpb.LedgerInfo] {
		key := (domain.LedgerKey{Name: name}).Bytes()

		return attributes.Update[domain.LedgerKey, *commonpb.LedgerInfo]{
			CanonicalKey: key,
			ID:           attributes.HashU128(key),
			Tag:          uint64(id),
			New:          &commonpb.LedgerInfo{Id: id, Name: name},
		}
	}
	first, second, removed := update("first", 1), update("other", 2), update("stale", 3)
	deletions := []attributes.Deletion[domain.LedgerKey]{
		{CanonicalKey: removed.CanonicalKey, ID: removed.ID, Tag: removed.Tag},
	}

	var staged cacheWrites
	require.NoError(t, flushAttribute(attr, batch, &staged, 1, dal.SubAttrLedger,
		[]attributes.Update[domain.LedgerKey, *commonpb.LedgerInfo]{first, second, removed},
		deletions, nil, "ledgers"))
	attributeBytes := batch.BufferedBytes()
	require.NoError(t, staged.flush(batch))
	require.Greater(t, batch.BufferedBytes(), attributeBytes)
	require.NoError(t, batch.Commit())

	for _, u := range []attributes.Update[domain.LedgerKey, *commonpb.LedgerInfo]{first, second} {
		key := fillCacheKey(1, dal.SubAttrLedger, u.ID)
		cached, closer, err := store.Get(key[:])
		require.NoError(t, err)
		persisted, err := attr.Get(store, u.CanonicalKey)
		require.NoError(t, err)
		want, err := u.New.MarshalVT()
		require.NoError(t, err)
		require.Equal(t, u.New, persisted)
		require.Equal(t, u.Tag, binary.LittleEndian.Uint64(cached))
		require.Equal(t, cacheValueFlagLive, cached[8])
		require.Equal(t, want, cached[cacheValueHeaderLen:])
		require.NoError(t, closer.Close())
	}

	persisted, err := attr.Get(store, removed.CanonicalKey)
	require.NoError(t, err)
	require.Nil(t, persisted)
	key := fillCacheKey(1, dal.SubAttrLedger, removed.ID)
	cached, closer, err := store.Get(key[:])
	require.NoError(t, err)
	require.Len(t, cached, cacheValueHeaderLen)
	require.Equal(t, removed.Tag, binary.LittleEndian.Uint64(cached))
	require.Equal(t, cacheValueFlagTombstone, cached[8])
	require.NoError(t, closer.Close())
}
