package usagestore_test

import (
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/usagestore"
)

func TestAccountVolumeCountsLifecycle(t *testing.T) {
	t.Parallel()
	s := newTestStore(t)
	count, err := s.GetAccountVolumeCount("ledger", "alice")
	require.NoError(t, err)
	require.Zero(t, count)
	batch := s.NewBatch()
	require.NoError(t, s.PutAccountVolumeCount(batch, "ledger", "alice", 3))
	require.NoError(t, s.PutAccountVolumeCount(batch, "ledger", "alice:child", 4))
	require.NoError(t, s.PutAccountVolumeCount(batch, "other", "alice", 5))
	require.NoError(t, s.WriteProgress(batch, 7))
	require.NoError(t, batch.Commit())
	count, err = s.GetAccountVolumeCount("ledger", "alice")
	require.NoError(t, err)
	require.Equal(t, uint64(3), count)
	batch = s.NewBatch()
	require.NoError(t, s.PutAccountVolumeCount(batch, "ledger", "alice", 0))
	require.NoError(t, batch.Commit())
	_, closer, err := s.DB().Get(usagestore.AccountVolumeCountKey(dal.NewKeyBuilder(), "ledger", "alice"))
	if closer != nil {
		require.NoError(t, closer.Close())
	}
	require.ErrorIs(t, err, pebble.ErrNotFound)
	batch = s.NewBatch()
	require.NoError(t, usagestore.DeleteLedger(batch, "ledger"))
	require.NoError(t, batch.Commit())
	count, err = s.GetAccountVolumeCount("ledger", "alice:child")
	require.NoError(t, err)
	require.Zero(t, count)
	count, err = s.GetAccountVolumeCount("other", "alice")
	require.NoError(t, err)
	require.Equal(t, uint64(5), count)
	require.NoError(t, s.Reset())
	count, err = s.GetAccountVolumeCount("other", "alice")
	require.NoError(t, err)
	require.Zero(t, count)
}

func TestAccountVolumeCountsReopenAndLegacyRebuild(t *testing.T) {
	t.Parallel()
	for _, legacy := range []bool{false, true} {
		t.Run(map[bool]string{false: "current", true: "legacy"}[legacy], func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			s, err := usagestore.New(dir, logging.NopZap(), usagestore.DefaultConfig())
			require.NoError(t, err)
			batch := s.NewBatch()
			require.NoError(t, s.PutAccountVolumeCount(batch, "ledger", "alice", 8))
			require.NoError(t, s.PutCounter(batch, "ledger", usagestore.CounterVolume, 8))
			require.NoError(t, s.WriteProgress(batch, 19))
			if legacy {
				require.NoError(t, batch.DeleteKey([]byte{usagestore.PrefixInternal, usagestore.SubInternalProjectionVersion}))
			}
			require.NoError(t, batch.Commit())
			require.NoError(t, s.Close())
			s, err = usagestore.New(dir, logging.NopZap(), usagestore.DefaultConfig())
			require.NoError(t, err)
			defer func() { require.NoError(t, s.Close()) }()
			wantCount, wantCursor := uint64(8), uint64(19)
			if legacy {
				wantCount, wantCursor = 0, 0
			}
			count, err := s.GetAccountVolumeCount("ledger", "alice")
			require.NoError(t, err)
			require.Equal(t, wantCount, count)
			count, err = s.GetCounter("ledger", usagestore.CounterVolume)
			require.NoError(t, err)
			require.Equal(t, wantCount, count)
			cursor, err := s.ReadProgress()
			require.NoError(t, err)
			require.Equal(t, wantCursor, cursor)
		})
	}
}

func TestAccountVolumeCountRejectsCorruptValue(t *testing.T) {
	t.Parallel()
	s := newTestStore(t)
	batch := s.NewBatch()
	require.NoError(t, batch.SetBytes(usagestore.AccountVolumeCountKey(batch.KeyBuilder, "ledger", "alice"), []byte{1}))
	require.NoError(t, batch.Commit())
	_, err := s.GetAccountVolumeCount("ledger", "alice")
	require.ErrorContains(t, err, "corrupt account volume count")
}
