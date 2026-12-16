package readstore

import (
	"fmt"
	"math"
	"slices"
	"strings"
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
		require.NoError(t, store.DB().Set(AccountByAssetEventKey(kb, "ledger", "USD", 2, "accounts:a", "", seq, IndexEventAdd), nil, pebble.NoSync))
	}
	read := func(pin uint64) []string {
		t.Helper()
		it, err := NewAccountAssetResolveIterator(store.DB(), prefix, pin)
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

func TestAssetByAccountReverseEventsIncludeBatchAndRespectPin(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	kb := dal.NewKeyBuilder()
	wb := NewWriteBatch()
	wb.Init(store.NewBatch())
	wb.SetEventSequence(10)
	require.NoError(t, wb.WriteAccountByAssetIndex(kb, "ledger", "accounts:a", "", "USD", 2, IndexEventAdd))
	require.NoError(t, wb.WriteAccountByAssetIndex(kb, "ledger", "accounts:a", "RED", "USD", 2, IndexEventAdd))
	require.NoError(t, wb.WriteAccountByAssetIndex(kb, "ledger", "accounts:b", "", "EUR", 2, IndexEventAdd))
	require.True(t, wb.EventZones().Has(PrefixAccountByAsset))
	require.True(t, wb.EventZones().Has(PrefixAssetByAccount))
	require.Empty(t, mustLiveCells(t, wb, store, "accounts:a", 9))
	require.Equal(t, []AccountAssetCell{{AssetBase: "USD", Precision: 2}, {AssetBase: "USD", Precision: 2, Color: "RED"}}, mustLiveCells(t, wb, store, "accounts:a", 10))
	require.NoError(t, wb.Flush())
	wb.Init(store.NewBatch())
	wb.SetEventSequence(20)
	require.NoError(t, wb.WriteAccountByAssetIndex(kb, "ledger", "accounts:a", "", "USD", 2, IndexEventDel))
	require.Equal(t, []AccountAssetCell{{AssetBase: "USD", Precision: 2, Color: "RED"}}, mustLiveCells(t, wb, store, "accounts:a", 20))
	require.Equal(t, []AccountAssetCell{{AssetBase: "USD", Precision: 2}, {AssetBase: "USD", Precision: 2, Color: "RED"}}, mustLiveCells(t, wb, store, "accounts:a", 19))
	require.NoError(t, wb.Flush())
	changed, _, err := GCEventZone(store.DB(), PrefixAssetByAccount, nil, 21, 100)
	require.NoError(t, err)
	require.Positive(t, changed)
	require.Equal(t, []AccountAssetCell{{AssetBase: "USD", Precision: 2, Color: "RED"}}, mustLiveCells(t, wb, store, "accounts:a", 21))
}

func mustLiveCells(t *testing.T, wb *WriteBatch, store *Store, account string, pin uint64) []AccountAssetCell {
	t.Helper()
	cells, err := wb.LiveAssetCells(store.DB(), "ledger", account, pin)
	require.NoError(t, err)

	return cells
}

func TestAccountAssetHotCellsResolveWithoutWalkingHistory(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	kb := dal.NewKeyBuilder()
	prefix := AccountByAssetPrefix(kb, "ledger", "USD", 2)
	batch := store.DB().NewBatch()
	put := func(account, color string, seq uint64, op byte) {
		t.Helper()
		require.NoError(t, batch.Set(AccountByAssetEventKey(kb, "ledger", "USD", 2, account, color, seq, op), nil, nil))
	}
	for seq := uint64(1); seq <= 1000; seq++ {
		put("accounts:a", "", seq, IndexEventAdd)
	}
	put("accounts:a:child", "", 900, IndexEventAdd)
	put("accounts:b", "", 3, IndexEventAdd)
	// Held through a long history, then evicted.
	for seq := uint64(1); seq <= 600; seq++ {
		put("accounts:c", "", seq, IndexEventAdd)
	}
	put("accounts:c", "", 601, IndexEventDel)
	// One cell evicted, another held later.
	for seq := uint64(1); seq <= 400; seq++ {
		put("accounts:d", "RED", seq, IndexEventAdd)
	}
	put("accounts:d", "RED", 401, IndexEventDel)
	put("accounts:d", "BLUE", 450, IndexEventAdd)
	// Evicted, then held again through a long history.
	put("accounts:e", "", 10, IndexEventAdd)
	put("accounts:e", "", 11, IndexEventDel)
	for seq := uint64(700); seq <= 1000; seq++ {
		put("accounts:e", "", seq, IndexEventAdd)
	}
	require.NoError(t, batch.Commit(pebble.NoSync))
	require.NoError(t, batch.Close())

	for _, tc := range []struct {
		pin  uint64
		want []string
	}{
		{2, []string{"accounts:a", "accounts:c", "accounts:d"}},
		{10, []string{"accounts:a", "accounts:b", "accounts:c", "accounts:d", "accounts:e"}},
		{420, []string{"accounts:a", "accounts:b", "accounts:c"}},
		{500, []string{"accounts:a", "accounts:b", "accounts:c", "accounts:d"}},
		{601, []string{"accounts:a", "accounts:b", "accounts:d"}},
		{900, []string{"accounts:a", "accounts:a:child", "accounts:b", "accounts:d", "accounts:e"}},
		{math.MaxUint64, []string{"accounts:a", "accounts:a:child", "accounts:b", "accounts:d", "accounts:e"}},
	} {
		forward, err := NewAccountAssetResolveIterator(store.DB(), prefix, tc.pin)
		require.NoError(t, err)
		var got []string
		for forward.Next() {
			got = append(got, string(forward.Current()))
		}
		require.NoError(t, forward.Err())
		require.Less(t, forward.iter.Stats().ForwardStepCount[pebble.InterfaceCall], 20, "pin %d: cell history must be skipped", tc.pin)
		forward.Close()
		require.Equal(t, tc.want, got, "forward at pin %d", tc.pin)

		reverse, err := NewReverseAccountAssetResolveIterator(store.DB(), prefix, tc.pin)
		require.NoError(t, err)
		got = nil
		for reverse.Next() {
			got = append(got, string(reverse.Current()))
		}
		require.NoError(t, reverse.Err())
		require.Less(t, reverse.iter.Stats().ReverseStepCount[pebble.InterfaceCall], 20, "pin %d: cell history must be skipped", tc.pin)
		reverse.Close()
		slices.Reverse(tc.want)
		require.Equal(t, tc.want, got, "reverse at pin %d", tc.pin)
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
			if err := batch.Set(AccountByAssetEventKey(kb, "ledger", "USD", 2, name, "", seq, IndexEventAdd), nil, nil); err != nil {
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
				it, err := NewAccountAssetResolveIterator(store.DB(), prefix, tc.pin)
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
				it, err := NewReverseAccountAssetResolveIterator(store.DB(), prefix, tc.pin)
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

// Catch-up can retain thousands of funding/draining events for one cell before
// GC runs. Terminal purge resolution must allocate and visit by distinct cells,
// rather than decoding every retained event on each account closure.
func TestAssetByAccountPurgeLookupSkipsRetainedHistory(t *testing.T) {
	// AllocsPerRun requires isolation from parallel tests.
	store := newTestStore(t)
	kb := dal.NewKeyBuilder()
	batch := store.DB().NewBatch()
	for seq := uint64(1); seq <= 2000; seq++ {
		op := IndexEventAdd
		if seq%2 == 0 {
			op = IndexEventDel
		}
		require.NoError(t, batch.Set(AssetByAccountEventKey(kb, "ledger", "accounts:a", "USD", 2, "", seq, op), nil, nil))
	}
	// Adjacent cell names and precisions must not be skipped with the history.
	for _, cell := range []AccountAssetCell{{"USD", 2, "RED"}, {"USD", 2, "REDDER"}, {"USD", 3, ""}, {"EUR", 2, ""}} {
		require.NoError(t, batch.Set(AssetByAccountEventKey(kb, "ledger", "accounts:a", cell.AssetBase, cell.Precision, cell.Color, 5, IndexEventAdd), nil, nil))
	}
	require.NoError(t, batch.Commit(pebble.NoSync))
	require.NoError(t, batch.Close())
	wb := NewWriteBatch()
	for _, pin := range []uint64{0, 4, 5, 1999, 2000, math.MaxUint64} {
		var cells []AccountAssetCell
		var err error
		allocations := testing.AllocsPerRun(1, func() {
			cells, err = wb.LiveAssetCells(store.DB(), "ledger", "accounts:a", pin)
		})
		require.NoError(t, err)
		require.Less(t, allocations, float64(200), "pin %d: lookup allocations must not grow with retained cell history", pin)
		want := []AccountAssetCell{}
		if pin >= 5 {
			want = append(want, AccountAssetCell{"EUR", 2, ""}, AccountAssetCell{"USD", 2, "RED"}, AccountAssetCell{"USD", 2, "REDDER"}, AccountAssetCell{"USD", 3, ""})
		}
		if pin > 0 && pin < 2000 && pin%2 == 1 {
			want = append(want, AccountAssetCell{"USD", 2, ""})
			slices.SortFunc(want, func(a, b AccountAssetCell) int {
				if n := strings.Compare(a.AssetBase, b.AssetBase); n != 0 {
					return n
				}
				if a.Precision != b.Precision {
					return int(a.Precision) - int(b.Precision)
				}

				return strings.Compare(a.Color, b.Color)
			})
		}
		require.Equal(t, want, cells, "pin %d", pin)
	}
}

func TestAssetByAccountBufferedHistoryResolvesOutOfOrderPins(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	wb := NewWriteBatch()
	wb.Init(store.NewBatch())
	t.Cleanup(func() { require.NoError(t, wb.Batch().Cancel()) })
	kb := dal.NewKeyBuilder()
	for _, seq := range []uint64{1000, 500, 1500, 1, 2000, 500} {
		wb.SetEventSequence(seq)
		op := IndexEventAdd
		if seq == 500 || seq == 2000 {
			op = IndexEventDel
		}
		require.NoError(t, wb.WriteAccountByAssetIndex(kb, "ledger", "accounts:a", "", "USD", 2, op))
	}
	// Same-sequence ADD wins, independent of buffered insertion order.
	wb.SetEventSequence(1000)
	require.NoError(t, wb.WriteAccountByAssetIndex(kb, "ledger", "accounts:a", "", "USD", 2, IndexEventDel))
	for _, tc := range []struct {
		pin  uint64
		live bool
	}{{0, false}, {1, true}, {499, true}, {500, false}, {999, false}, {1000, true}, {1999, true}, {2000, false}} {
		cells := mustLiveCells(t, wb, store, "accounts:a", tc.pin)
		if tc.live {
			require.Equal(t, []AccountAssetCell{{"USD", 2, ""}}, cells)
		} else {
			require.Empty(t, cells)
		}
	}
}

func TestAssetByAccountPruningPreservesFutureAndBatchOrder(t *testing.T) {
	t.Parallel()
	for _, committed := range []bool{false, true} {
		t.Run(fmt.Sprintf("committed=%t", committed), func(t *testing.T) {
			store := newTestStore(t)
			wb := NewWriteBatch()
			wb.Init(store.NewBatch())
			kb := dal.NewKeyBuilder()
			write := func(seq uint64, color string, op byte) {
				t.Helper()
				wb.SetEventSequence(seq)
				require.NoError(t, wb.WriteAccountByAssetIndex(kb, "ledger", "accounts:a", color, "USD", 2, op))
			}
			write(10, "FUTURE", IndexEventAdd)
			write(11, "FUTURE", IndexEventDel)
			write(20, "FUTURE", IndexEventAdd)
			if committed {
				require.NoError(t, wb.Flush())
				wb.Init(store.NewBatch())
			}
			// Historical backfill runs behind the live fold. Its closure must only
			// remove the past prefix of each cell, including a reused future cell.
			write(1, "OLD", IndexEventAdd)
			write(1, "FUTURE", IndexEventAdd)
			require.Len(t, mustLiveCells(t, wb, store, "accounts:a", 1), 2)
			require.NoError(t, wb.PruneAssetCells(store.DB(), "ledger", "accounts:a", 2))
			require.Empty(t, mustLiveCells(t, wb, store, "accounts:a", 2))
			require.Equal(t, []AccountAssetCell{{"USD", 2, "FUTURE"}}, mustLiveCells(t, wb, store, "accounts:a", 10))
			require.Empty(t, mustLiveCells(t, wb, store, "accounts:a", 11))
			require.Equal(t, []AccountAssetCell{{"USD", 2, "FUTURE"}}, mustLiveCells(t, wb, store, "accounts:a", 20))
			// A write following the tombstone remains visible even at an older seq.
			write(1, "LATE", IndexEventAdd)
			require.Contains(t, mustLiveCells(t, wb, store, "accounts:a", 2), AccountAssetCell{"USD", 2, "LATE"})
			require.NoError(t, wb.PruneAssetCells(store.DB(), "ledger", "accounts:a", 3))
			require.NoError(t, wb.Flush())
			wb.Init(store.NewBatch())
			require.Equal(t, []AccountAssetCell{{"USD", 2, "FUTURE"}}, mustLiveCells(t, wb, store, "accounts:a", 20))
			require.NoError(t, wb.PruneAssetCells(store.DB(), "ledger", "accounts:a", 21))
			require.Empty(t, wb.assetCellEvents["ledger"]["accounts:a"])
			require.True(t, wb.assetCellPrunes["ledger"]["accounts:a"].all)
			require.NoError(t, wb.Batch().Cancel())
			// Canceled tombstones and masks must not survive rebinding the batch.
			wb.Init(store.NewBatch())
			require.Equal(t, []AccountAssetCell{{"USD", 2, "FUTURE"}}, mustLiveCells(t, wb, store, "accounts:a", 20))
			require.NoError(t, wb.Batch().Cancel())
		})
	}
}

func TestAssetByAccountPruningBoundsBufferedLifetimes(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	wb := NewWriteBatch()
	wb.Init(store.NewBatch())
	kb := dal.NewKeyBuilder()
	// Committed closed history stays visible to the reader until Flush. The
	// first prune must mask it for every later closure in this batch.
	wb.SetEventSequence(1)
	require.NoError(t, wb.WriteAccountByAssetIndex(kb, "ledger", "accounts:a", "COMMITTED", "USD", 2, IndexEventDel))
	require.NoError(t, wb.Flush())
	wb.Init(store.NewBatch())
	for lifetime := range 256 {
		seq := uint64(lifetime*2 + 3)
		color := fmt.Sprintf("COLOR%c%c", 'A'+rune(lifetime/26), 'A'+rune(lifetime%26))
		wb.SetEventSequence(seq)
		require.NoError(t, wb.WriteAccountByAssetIndex(kb, "ledger", "accounts:a", color, "USD", 2, IndexEventAdd))
		require.Len(t, mustLiveCells(t, wb, store, "accounts:a", seq), 1)
		require.NoError(t, wb.PruneAssetCells(store.DB(), "ledger", "accounts:a", seq+1))
		require.Empty(t, wb.assetCellEvents["ledger"]["accounts:a"], "lookup work must not grow with closed lifetimes")
		require.True(t, wb.assetCellPrunes["ledger"]["accounts:a"].all, "committed groups must not be revisited")
	}
	require.NoError(t, wb.Batch().Cancel())
}

// One operation funds and terminally closes a fresh colored cell, committing
// each lifetime without event GC as startup catch-up does across batches.
func BenchmarkAssetByAccountClosedLifetimes(b *testing.B) {
	store := newTestStore(b)
	wb := NewWriteBatch()
	kb := dal.NewKeyBuilder()
	seq := uint64(1)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		var color []byte
		for value := seq; value != 0; value /= 26 {
			color = append(color, 'A'+byte(value%26))
		}
		wb.Init(store.NewBatch())
		wb.SetEventSequence(seq)
		if err := wb.WriteAccountByAssetIndex(kb, "ledger", "accounts:a", string(color), "USD", 2, IndexEventAdd); err != nil {
			b.Fatal(err)
		}
		cells, err := wb.LiveAssetCells(store.DB(), "ledger", "accounts:a", seq)
		if err != nil {
			b.Fatal(err)
		}
		if len(cells) != 1 {
			b.Fatalf("got %d cells, want one", len(cells))
		}
		if err := wb.PruneAssetCells(store.DB(), "ledger", "accounts:a", seq+1); err != nil {
			b.Fatal(err)
		}
		if err := wb.Flush(); err != nil {
			b.Fatal(err)
		}
		seq += 2
	}
}
