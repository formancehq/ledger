package readstore

import (
	"slices"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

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

// A new read store starts in the per-cell format. A store that already holds
// keys is left unmarked for the index builder to rebuild.
func TestAccountAssetFormatMarkedOnlyOnEmptyStore(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s, err := New(dir, logging.NopZap(), DefaultConfig())
	require.NoError(t, err)
	format, marked, err := ReadAccountAssetFormat(s.DB())
	require.NoError(t, err)
	require.True(t, marked)
	require.Equal(t, AccountAssetFormatCells, format)

	require.NoError(t, s.DB().Delete(AccountAssetFormatKey(), pebble.NoSync))
	require.NoError(t, s.DB().Set(ProgressKey(), make([]byte, 8), pebble.NoSync))
	// The read store runs without a WAL: only flushed writes survive Close.
	require.NoError(t, s.DB().Flush())
	require.NoError(t, s.Close())

	reopened, err := New(dir, logging.NopZap(), DefaultConfig())
	require.NoError(t, err)
	defer func() { require.NoError(t, reopened.Close()) }()
	_, marked, err = ReadAccountAssetFormat(reopened.DB())
	require.NoError(t, err)
	require.False(t, marked)
}
