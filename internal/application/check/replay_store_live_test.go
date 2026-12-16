package check

import (
	"math/big"
	"strconv"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
)

func TestReplayAccountLivenessDoesNotScanRetainedCells(t *testing.T) {
	t.Parallel()
	for _, cells := range []int{1, 1024} {
		t.Run(strconv.Itoa(cells), func(t *testing.T) {
			t.Parallel()
			replay := newTestReplayStore(t)
			account := domain.AccountKey{LedgerName: "ledger", Account: "users:alice"}
			for color := range cells {
				key := domain.NewVolumeKey("ledger", account.Account, "USD", strconv.Itoa(color)).Bytes()
				require.NoError(t, replay.AddVolumeDelta(key, big.NewInt(1), big.NewInt(1)))
			}
			liveKey := domain.NewVolumeKey("ledger", account.Account, "USD", "zzz").Bytes()
			require.NoError(t, replay.AddVolumeDelta(liveKey, big.NewInt(1), big.NewInt(0)))
			live, err := replay.hasLiveAccountVolume(account)
			require.NoError(t, err)
			require.True(t, live)
			// Poison an untouched zero cell only after the proposal's postings have
			// been reduced. Metadata-only checks must not revisit retained cells.
			zeroKey := domain.NewVolumeKey("ledger", account.Account, "USD", "0").Bytes()
			require.NoError(t, replay.db.Set(replayKey(replayPrefixVolume, zeroKey), []byte{0xff}, pebble.NoSync))
			for range 3 {
				live, err = replay.hasLiveAccountVolume(account)
				require.NoError(t, err)
				require.True(t, live)
			}
		})
	}
}

func TestReplayLiveVolumeMembershipFollowsLifecycle(t *testing.T) {
	t.Parallel()
	replay := newTestReplayStore(t)
	account := domain.AccountKey{LedgerName: "ledger", Account: "users:alice"}
	other := domain.AccountKey{LedgerName: "other", Account: account.Account}
	red := domain.NewVolumeKey(account.LedgerName, account.Account, "USD", "red").Bytes()
	blue := domain.NewVolumeKey(account.LedgerName, account.Account, "USD", "blue").Bytes()
	otherKey := domain.NewVolumeKey(other.LedgerName, other.Account, "USD", "red").Bytes()
	assertLive := func(key domain.AccountKey, want bool) {
		t.Helper()
		got, err := replay.hasLiveAccountVolume(key)
		require.NoError(t, err)
		require.Equal(t, want, got)
		require.Empty(t, replay.pendingLiveVolumes)
	}
	add := func(key []byte, input, output int64) {
		t.Helper()
		require.NoError(t, replay.AddVolumeDelta(key, big.NewInt(input), big.NewInt(output)))
	}
	add(red, 5, 0)
	add(red, 0, 5)
	add(blue, 7, 0)
	require.Len(t, replay.pendingLiveVolumes, 2, "repeated postings must share one pending cell")
	assertLive(account, true)
	add(blue, 0, 7)
	assertLive(account, false)
	// Re-funding a retained zero cell makes it live again.
	add(red, 2, 0)
	assertLive(account, true)
	require.NoError(t, replay.MoveVolume(red, otherKey))
	assertLive(account, false)
	assertLive(other, true)
	// A pending cell followed by account purge must not resurrect membership.
	add(blue, 3, 0)
	require.NoError(t, replay.purgeAccount(account))
	assertLive(account, false)
	add(red, 4, 0)
	assertLive(account, true)
	require.NoError(t, replay.DeleteVolume(red))
	assertLive(account, false)
	add(red, 9, 0)
	require.NoError(t, replay.deleteLedgerData(account.LedgerName))
	assertLive(account, false)
	assertLive(other, true)
	add(red, 1, 0)
	assertLive(account, true)
}
