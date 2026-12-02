package readstore

import (
	"fmt"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestAccountAssetEventsPinAndLeaseGC(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	kb := dal.NewKeyBuilder()
	prefix := AccountByAssetPrefix(kb, "ledger", "USD", 2)
	for _, seq := range []uint64{10, 5} { // backfill arrives after the live fold
		require.NoError(t, store.DB().Set(AccountByAssetEventKey(kb, "ledger", "USD", 2, "accounts:a", seq), nil, pebble.NoSync))
	}
	read := func(pin uint64) []string {
		t.Helper()
		it, err := NewEventResolveIterator(store.DB(), prefix, pin)
		require.NoError(t, err)
		defer it.Close()
		var got []string
		for it.Next() {
			got = append(got, string(it.Current()))
		}
		require.NoError(t, it.Err())

		return got
	}
	require.Empty(t, read(4))
	require.Equal(t, []string{"accounts:a"}, read(5))
	lease, ok := store.Leases().Pin(7)
	require.True(t, ok)
	watermark := store.Leases().BeginGC(11)
	require.Equal(t, uint64(7), watermark)
	pruned, _, err := GCEventZone(store.DB(), PrefixAccountByAsset, nil, watermark, 100)
	require.NoError(t, err)
	require.Zero(t, pruned)
	require.Equal(t, []string{"accounts:a"}, read(7))
	lease.Release()
	watermark = store.Leases().BeginGC(11)
	require.Equal(t, uint64(11), watermark)
	pruned, _, err = GCEventZone(store.DB(), PrefixAccountByAsset, nil, watermark, 100)
	require.NoError(t, err)
	require.Equal(t, 1, pruned)
	require.Equal(t, []string{"accounts:a"}, read(11))
}

func TestAccountAssetHotGroupPinAndNestedAccount(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	kb := dal.NewKeyBuilder()
	prefix := AccountByAssetPrefix(kb, "ledger", "USD", 2)
	batch := store.DB().NewBatch()
	for seq := uint64(1); seq <= 1000; seq++ {
		require.NoError(t, batch.Set(AccountByAssetEventKey(kb, "ledger", "USD", 2, "accounts:a", seq), nil, nil))
	}
	require.NoError(t, batch.Set(AccountByAssetEventKey(kb, "ledger", "USD", 2, "accounts:a:child", 900), nil, nil))
	require.NoError(t, batch.Set(AccountByAssetEventKey(kb, "ledger", "USD", 2, "accounts:b", 3), nil, nil))
	require.NoError(t, batch.Commit(pebble.NoSync))
	require.NoError(t, batch.Close())

	for _, tc := range []struct {
		pin  uint64
		want []string
	}{
		{2, []string{"accounts:a"}},
		{500, []string{"accounts:a", "accounts:b"}},
		{900, []string{"accounts:a", "accounts:a:child", "accounts:b"}},
	} {
		forward, err := NewEventResolveIterator(store.DB(), prefix, tc.pin)
		require.NoError(t, err)
		var got []string
		for forward.Next() {
			got = append(got, string(forward.Current()))
		}
		require.NoError(t, forward.Err())
		require.Less(t, forward.iter.Stats().ForwardStepCount[pebble.InterfaceCall], 20, "hot account history must be skipped")
		forward.Close()
		require.Equal(t, tc.want, got)

		reverse, err := NewReverseEventResolveIterator(store.DB(), prefix, tc.pin)
		require.NoError(t, err)
		got = nil
		for reverse.Next() {
			got = append(got, string(reverse.Current()))
		}
		require.NoError(t, reverse.Err())
		require.Less(t, reverse.iter.Stats().ReverseStepCount[pebble.InterfaceCall], 20, "hot account history must be skipped")
		reverse.Close()
		for i, j := 0, len(tc.want)-1; i < j; i, j = i+1, j-1 {
			tc.want[i], tc.want[j] = tc.want[j], tc.want[i]
		}
		require.Equal(t, tc.want, got)
	}
}

// One asset slice of the review workload: 1,000 accounts, five assets, and
// one million total touches means 200,000 event keys for this asset. The
// benchmark includes pin resolution and iteration but excludes fixture setup.
func BenchmarkAccountAssetPinnedQueryHotGroups(b *testing.B) {
	store := newTestStore(b)
	kb := dal.NewKeyBuilder()
	prefix := AccountByAssetPrefix(kb, "ledger", "USD", 2)
	batch := store.DB().NewBatch()
	for account := range 1000 {
		name := fmt.Sprintf("accounts:%04d", account)
		for touch := range 200 {
			seq := uint64(account*200 + touch + 1)
			if err := batch.Set(AccountByAssetEventKey(kb, "ledger", "USD", 2, name, seq), nil, nil); err != nil {
				b.Fatal(err)
			}
		}
	}
	if err := batch.Commit(pebble.NoSync); err != nil {
		b.Fatal(err)
	}
	if err := batch.Close(); err != nil {
		b.Fatal(err)
	}
	if err := store.DB().Flush(); err != nil {
		b.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		pin  uint64
		want int
	}{
		{"current", 200_000, 1000},
		{"historical", 100_000, 500},
	} {
		b.Run("forward/"+tc.name, func(b *testing.B) {
			for b.Loop() {
				it, err := NewEventResolveIterator(store.DB(), prefix, tc.pin)
				if err != nil {
					b.Fatal(err)
				}
				count := 0
				for it.Next() {
					count++
				}
				if err := it.Err(); err != nil {
					b.Fatal(err)
				}
				it.Close()
				if count != tc.want {
					b.Fatalf("got %d accounts, want %d", count, tc.want)
				}
			}
		})
		b.Run("reverse/"+tc.name, func(b *testing.B) {
			for b.Loop() {
				it, err := NewReverseEventResolveIterator(store.DB(), prefix, tc.pin)
				if err != nil {
					b.Fatal(err)
				}
				count := 0
				for it.Next() {
					count++
				}
				if err := it.Err(); err != nil {
					b.Fatal(err)
				}
				it.Close()
				if count != tc.want {
					b.Fatalf("got %d accounts, want %d", count, tc.want)
				}
			}
		})
	}
}
