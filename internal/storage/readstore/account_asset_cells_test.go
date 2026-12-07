package readstore

import (
	"slices"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

type assetCellEvent struct {
	account, color string
	seq            uint64
	op             byte
}

func writeAssetCellEvents(t *testing.T, s *Store, events []assetCellEvent) {
	t.Helper()
	kb := dal.NewKeyBuilder()
	for _, e := range events {
		require.NoError(t, s.DB().Set(AccountByAssetEventKey(kb, "ledger", "USD", 2, e.account, e.color, e.seq, e.op), nil, pebble.NoSync))
	}
}

func readAssetMembers(t *testing.T, s *Store, pin uint64) (forward, reverse []string) {
	t.Helper()
	prefix := AccountByAssetPrefix(dal.NewKeyBuilder(), "ledger", "USD", 2)
	fwd, err := NewAccountAssetResolveIterator(s.DB(), prefix, pin)
	require.NoError(t, err)
	defer fwd.Close()
	for fwd.Next() {
		forward = append(forward, string(fwd.Current()))
	}
	require.NoError(t, fwd.Err())
	rev, err := NewReverseAccountAssetResolveIterator(s.DB(), prefix, pin)
	require.NoError(t, err)
	defer rev.Close()
	for rev.Next() {
		reverse = append(reverse, string(rev.Current()))
	}
	require.NoError(t, rev.Err())

	return forward, reverse
}

// An account matches while any of its cells for the asset is held; an evicted
// cell does not hide another color of the same account.
func TestAccountAssetCellsResolvePerAccount(t *testing.T) {
	t.Parallel()
	s := newTestStore(t)
	writeAssetCellEvents(t, s, []assetCellEvent{
		{"a", "RED", 5, IndexEventAdd},
		{"a", "", 6, IndexEventAdd},
		{"b", "", 5, IndexEventAdd},
		{"b", "", 8, IndexEventDel},
		{"c", "RED", 5, IndexEventAdd},
		{"c", "RED", 7, IndexEventDel},
		{"c", "BLUE", 9, IndexEventAdd},
		{"d", "", 4, IndexEventDel},
	})

	for _, tc := range []struct {
		pin  uint64
		want []string
	}{
		{4, nil},
		{6, []string{"a", "b", "c"}},
		{7, []string{"a", "b"}},
		{8, []string{"a"}},
		{9, []string{"a", "c"}},
	} {
		fwd, rev := readAssetMembers(t, s, tc.pin)
		require.Equal(t, tc.want, fwd, "forward at pin %d", tc.pin)
		var wantRev []string
		for _, v := range slices.Backward(tc.want) {
			wantRev = append(wantRev, v)
		}
		require.Equal(t, wantRev, rev, "reverse at pin %d", tc.pin)
	}

	prefix := AccountByAssetPrefix(dal.NewKeyBuilder(), "ledger", "USD", 2)
	fwd, err := NewAccountAssetResolveIterator(s.DB(), prefix, 9)
	require.NoError(t, err)
	require.True(t, fwd.Seek([]byte("b")))
	require.Equal(t, "c", string(fwd.Current()))
	require.True(t, fwd.Seek([]byte("a")))
	require.Equal(t, "a", string(fwd.Current()))
	require.True(t, fwd.Next())
	require.Equal(t, "c", string(fwd.Current()))
	require.False(t, fwd.Next())
	require.NoError(t, fwd.Err())
	fwd.Close()

	rev, err := NewReverseAccountAssetResolveIterator(s.DB(), prefix, 9)
	require.NoError(t, err)
	require.True(t, rev.Seek([]byte("b")))
	require.Equal(t, "a", string(rev.Current()))
	require.True(t, rev.Seek([]byte("c")))
	require.Equal(t, "c", string(rev.Current()))
	require.True(t, rev.Next())
	require.Equal(t, "a", string(rev.Current()))
	require.False(t, rev.Next())
	require.NoError(t, rev.Err())
	rev.Close()

	// Below the watermark, dead cells are reclaimed whole and live ones keep
	// their latest ADD, so the index shrinks to held cells.
	changed, next, err := GCEventZone(s.DB(), PrefixAccountByAsset, nil, 10, 100)
	require.NoError(t, err)
	require.Nil(t, next)
	require.Equal(t, 5, changed)
	fwdAfter, revAfter := readAssetMembers(t, s, 10)
	require.Equal(t, []string{"a", "c"}, fwdAfter)
	require.Equal(t, []string{"c", "a"}, revAfter)
	iter, err := s.DB().NewIter(&pebble.IterOptions{LowerBound: []byte{PrefixAccountByAsset}, UpperBound: []byte{PrefixAccountByAsset + 1}})
	require.NoError(t, err)
	remaining := 0
	for iter.First(); iter.Valid(); iter.Next() {
		remaining++
	}
	require.NoError(t, iter.Close())
	require.Equal(t, 3, remaining)
}

// A group without the color separator is not a per-cell event: readers fail
// instead of serving it.
func TestAccountAssetColorlessGroupFails(t *testing.T) {
	t.Parallel()
	s := newTestStore(t)
	prefix := AccountByAssetPrefix(dal.NewKeyBuilder(), "ledger", "USD", 2)
	require.NoError(t, s.DB().Set(eventKey(prefix, []byte("a"), 5, IndexEventAdd), nil, pebble.NoSync))

	fwd, err := NewAccountAssetResolveIterator(s.DB(), prefix, 10)
	require.NoError(t, err)
	require.False(t, fwd.Next())
	require.ErrorContains(t, fwd.Err(), "malformed account-asset event group")
	fwd.Close()

	rev, err := NewReverseAccountAssetResolveIterator(s.DB(), prefix, 10)
	require.NoError(t, err)
	require.False(t, rev.Next())
	require.ErrorContains(t, rev.Err(), "malformed account-asset event group")
	rev.Close()
}

// Opening a read store brings it to the per-cell format: a new store only gets
// the marker, and a store from before the format has its zone cleared and its
// live account-asset indexes returned to an initial build at a fresh version.
func TestNewUpgradesAccountAssetFormat(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	open := func() *Store {
		s, err := New(dir, logging.NopZap(), DefaultConfig())
		require.NoError(t, err)

		return s
	}
	requireMarked := func(s *Store) {
		t.Helper()
		format, marked, err := ReadAccountAssetFormat(s.DB())
		require.NoError(t, err)
		require.True(t, marked)
		require.Equal(t, AccountAssetFormatCells, format)
	}

	s := open()
	requireMarked(s)

	asset := indexes.Canonical(indexes.AccountBuiltinID(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_ASSET))
	other := indexes.Canonical(indexes.MetadataID(commonpb.TargetType_TARGET_TYPE_ACCOUNT, "role"))
	cursor := BackfillBuiltinKey("live", BackfillKindAcctBuiltin, byte(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_ASSET))
	legacy := dal.NewKeyBuilder().PutByte(PrefixAccountByAsset).PutLedgerNameFixed("live").
		PutStringNull("USD").PutByte(2).PutStringNull("alice").PutUint64(1).PutByte(IndexEventAdd).Build()
	ready := IndexVersionState{CurrentVersion: 3, HighWater: 3}
	tombstone := IndexVersionState{HighWater: 4}

	seed := s.NewBatch()
	require.NoError(t, seed.DeleteKey(AccountAssetFormatKey()))
	require.NoError(t, seed.SetBytes(legacy, nil))
	require.NoError(t, s.WriteIndexVersionState(seed, "live", asset, ready))
	require.NoError(t, s.WriteIndexVersionState(seed, "live", other, ready))
	require.NoError(t, s.WriteIndexVersionState(seed, "dropped", asset, tombstone))
	require.NoError(t, s.WriteBackfillProgress(seed, cursor, 6))
	require.NoError(t, seed.Commit())
	// The read store runs without a WAL: only flushed writes survive Close.
	require.NoError(t, s.DB().Flush())
	require.NoError(t, s.Close())

	requireUpgraded := func(s *Store) {
		t.Helper()
		requireMarked(s)
		_, closer, err := s.DB().Get(legacy)
		require.ErrorIs(t, err, pebble.ErrNotFound)
		if closer != nil {
			require.NoError(t, closer.Close())
		}
		_, hasCursor := s.ReadBackfillProgress(cursor)
		require.False(t, hasCursor)

		state, ok, err := s.ReadIndexVersionState("live", asset)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, uint32(4), state.PendingVersion)
		require.Equal(t, uint32(4), state.HighWater)
		require.Zero(t, state.CurrentVersion)
		require.Zero(t, state.PreviousVersion)
		require.Zero(t, state.ActivationSequence)

		state, ok, err = s.ReadIndexVersionState("live", other)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, ready.CurrentVersion, state.CurrentVersion)
		require.Zero(t, state.PendingVersion)

		state, ok, err = s.ReadIndexVersionState("dropped", asset)
		require.NoError(t, err)
		require.True(t, ok)
		require.True(t, state.Tombstoned())
		require.Equal(t, tombstone.HighWater, state.HighWater)
	}

	s = open()
	requireUpgraded(s)
	require.NoError(t, s.DB().Flush())
	require.NoError(t, s.Close())

	// A second open finds the marker and allocates no further version.
	s = open()
	defer func() { require.NoError(t, s.Close()) }()
	requireUpgraded(s)
}
