package readstore

import (
	"bytes"
	"math/big"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestBalanceEncodingNumericOrder(t *testing.T) {
	t.Parallel()
	huge := new(big.Int).Lsh(big.NewInt(1), 512)
	values := []*big.Int{new(big.Int).Neg(huge), big.NewInt(-256), big.NewInt(-255), big.NewInt(-1), big.NewInt(0), big.NewInt(1), big.NewInt(255), big.NewInt(256), huge}
	var previous []byte
	for _, v := range values {
		encoded := EncodeBalance(nil, v)
		actual, err := DecodeBalance(encoded)
		require.NoError(t, err)
		require.Zero(t, v.Cmp(actual))
		if previous != nil {
			require.Negative(t, bytes.Compare(previous, encoded))
		}
		previous = encoded
	}
	for _, bad := range [][]byte{nil, []byte("S00000000000000000\x00"), []byte("S1000000000000000100\x00")} {
		_, err := DecodeBalance(bad)
		require.Error(t, err)
	}
}

func BenchmarkBalanceEncoding(b *testing.B) {
	value := new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 256), big.NewInt(1))
	b.ReportAllocs()
	for b.Loop() {
		EncodeBalance(nil, value)
	}
}

func TestBalanceEventsPreservePinnedMembershipThroughGC(t *testing.T) {
	t.Parallel()
	s := newTestStore(t)
	kb := dal.NewKeyBuilder()
	field := BalanceIndexField("USD", 2, "blue")
	huge := new(big.Int).Lsh(big.NewInt(1), 512)
	negative := new(big.Int).Neg(huge)
	write := func(seq uint64, account string, old, next *big.Int) {
		t.Helper()
		oldCopy, nextCopy := new(big.Int).Set(old), new(big.Int).Set(next)
		batch := s.NewBatch()
		wb := NewWriteBatch()
		wb.Init(batch)
		wb.SetEventSequence(seq)
		require.NoError(t, wb.WriteBalanceIndexV(kb, "main", account, field, 1, old, next))
		require.Equal(t, oldCopy, old, "previous balance is immutable")
		require.Equal(t, nextCopy, next, "post-commit balance is immutable")
		require.NoError(t, batch.Commit())
	}
	zero := big.NewInt(0)
	write(10, "fresh", zero, huge)
	write(10, "zero", zero, zero)
	write(20, "fresh", huge, zero)
	write(20, "zero", zero, zero)
	write(30, "fresh", zero, negative)
	write(40, "fresh", negative, huge)
	balancePrefix := func(value *big.Int) []byte {
		return EncodeBalance(BalanceIndexPrefixV(kb, "main", "USD", 2, "blue", 1), value)
	}
	for _, tc := range []struct {
		pin   uint64
		value *big.Int
		want  []string
	}{
		{9, zero, nil}, {9, huge, nil},
		{10, zero, []string{"zero"}}, {10, huge, []string{"fresh"}},
		{20, zero, []string{"fresh", "zero"}}, {20, huge, nil},
		{30, zero, []string{"zero"}}, {30, negative, []string{"fresh"}},
		{40, huge, []string{"fresh"}}, {40, negative, nil},
	} {
		require.Equal(t, tc.want, collect(t, s, balancePrefix(tc.value), tc.pin), "pin %d value %s", tc.pin, tc.value)
	}
	exists := bytes.Clone(EntityExistsNonNullPrefixV(kb, "main", NamespaceBalance, field, 1))
	require.Empty(t, collect(t, s, exists, 9))
	require.Equal(t, []string{"fresh", "zero"}, collect(t, s, exists, 10))
	for _, zone := range []byte{PrefixMetadataIndex, PrefixEntityExists} {
		changed, next, err := GCEventZone(s.DB(), zone, nil, 30, 1<<20)
		require.NoError(t, err)
		require.Positive(t, changed)
		require.Nil(t, next)
	}
	for _, pin := range []uint64{30, 35, 40, 50} {
		require.Equal(t, []string{"zero"}, collect(t, s, balancePrefix(zero), pin))
		require.Equal(t, []string{"fresh", "zero"}, collect(t, s, exists, pin))
		if pin < 40 {
			require.Equal(t, []string{"fresh"}, collect(t, s, balancePrefix(negative), pin))
			require.Empty(t, collect(t, s, balancePrefix(huge), pin))
		} else {
			require.Equal(t, []string{"fresh"}, collect(t, s, balancePrefix(huge), pin))
			require.Empty(t, collect(t, s, balancePrefix(negative), pin))
		}
	}
}

func TestBalanceEventWriteShape(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name             string
		old, next        int64
		metadata, exists int
	}{
		{"fresh nonzero", 0, 7, 2, 1},
		{"zero touch", 0, 0, 1, 1},
		{"unchanged positive", 7, 7, 0, 0},
		{"unchanged negative", -7, -7, 0, 0},
		{"drain", 7, 0, 2, 0},
		{"sign crossing", 7, -3, 2, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := newTestStore(t)
			batch := s.NewBatch()
			wb := NewWriteBatch()
			wb.Init(batch)
			wb.SetEventSequence(10)
			kb := dal.NewKeyBuilder()
			field := BalanceIndexField("USD", 2, "")
			require.NoError(t, wb.WriteBalanceIndexV(kb, "main", "alice", field, 1, big.NewInt(tc.old), big.NewInt(tc.next)))
			require.Equal(t, tc.metadata > 0, wb.EventZones().Has(PrefixMetadataIndex))
			require.Equal(t, tc.exists > 0, wb.EventZones().Has(PrefixEntityExists))
			require.NoError(t, batch.Commit())
			for _, zone := range []struct {
				prefix byte
				want   int
			}{{PrefixMetadataIndex, tc.metadata}, {PrefixEntityExists, tc.exists}, {PrefixReverseMap, 0}} {
				it, err := s.DB().NewIter(&pebble.IterOptions{LowerBound: []byte{zone.prefix}, UpperBound: []byte{zone.prefix + 1}})
				require.NoError(t, err)
				count := 0
				for it.First(); it.Valid(); it.Next() {
					count++
				}
				require.NoError(t, it.Error())
				require.NoError(t, it.Close())
				require.Equal(t, zone.want, count, "zone %x", zone.prefix)
			}
			if tc.old == 0 && tc.next != 0 {
				key := MetadataIndexEventKeyV(kb, "main", NamespaceBalance, field, 1, EncodeBalance(nil, big.NewInt(0)), []byte("alice"), 10, IndexEventDel)
				_, closer, err := s.DB().Get(key)
				require.NoError(t, err, "fresh nonzero emits an orphan zero DEL")
				require.NoError(t, closer.Close())
				changed, next, err := GCEventZone(s.DB(), PrefixMetadataIndex, nil, 11, 100)
				require.NoError(t, err)
				require.Equal(t, 1, changed)
				require.Nil(t, next)
				_, _, err = s.DB().Get(key)
				require.ErrorIs(t, err, pebble.ErrNotFound)
			}
		})
	}
}
