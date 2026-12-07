package scratch

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestJournalPublishesInOrderOnlyOnCommit(t *testing.T) {
	t.Parallel()
	for _, limit := range []int{64, 4096} {
		t.Run(map[bool]string{true: "spill", false: "inline"}[limit == 64], func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			tree, err := Open(t.Context(), dir)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, tree.Close()) })
			require.NoError(t, tree.Set([]byte("row-0"), []byte("original")))
			require.NoError(t, tree.Set([]byte("row-1"), nil))
			require.NoError(t, tree.Set([]byte("row-2"), nil))
			journal := NewJournal(tree, dir, limit)
			b := journal.NewBatch()
			require.NoError(t, b.Set([]byte("row-0"), bytes.Repeat([]byte{1}, 64)))
			value, err := os.ReadDir(dir)
			require.NoError(t, err)
			if limit == 64 {
				require.Len(t, value, 2)
			} else {
				require.Len(t, value, 1)
			}
			require.NoError(t, b.DeleteRange([]byte("row-0"), []byte("row-2")))
			require.NoError(t, b.Set([]byte("row-0"), []byte("committed")))
			got, found, err := tree.Get([]byte("row-0"))
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, "original", string(got))
			require.NoError(t, b.Commit())
			require.NoError(t, b.Close())
			got, found, err = tree.Get([]byte("row-0"))
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, "committed", string(got))
			found, err = tree.Has([]byte("row-1"))
			require.NoError(t, err)
			require.False(t, found)
			found, err = tree.Has([]byte("row-2"))
			require.NoError(t, err)
			require.True(t, found)
			files, err := filepath.Glob(filepath.Join(dir, "mutations-*"))
			require.NoError(t, err)
			require.Empty(t, files)

			b = journal.NewBatch()
			require.NoError(t, b.Delete([]byte("row-0")))
			require.NoError(t, b.Close())
			got, _, err = tree.Get([]byte("row-0"))
			require.NoError(t, err)
			require.Equal(t, "committed", string(got))
		})
	}
}

func TestJournalInvalidatesPartiallyAppliedTree(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	tree, err := Open(t.Context(), dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, tree.Close()) })
	require.NoError(t, tree.Set([]byte("a"), []byte("original")))
	positioned := tree.Iter(nil, nil)
	require.True(t, positioned.First())
	batch := NewJournal(tree, dir, 1).NewBatch()
	require.NoError(t, batch.Set([]byte("a"), []byte("potentially applied")))
	require.NoError(t, batch.Set([]byte("b"), []byte("truncated")))
	require.NoError(t, batch.file.Truncate(int64(batch.Len()-1)))
	require.ErrorIs(t, batch.Commit(), io.ErrUnexpectedEOF)
	node, err := tree.load(tree.root)
	require.NoError(t, err)
	require.Equal(t, len("potentially applied"), int(node.valueLen), "the first write preceded the read failure")
	_, err = positioned.ValueAndErr()
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	_, _, err = tree.Get([]byte("a"))
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	iter := tree.Iter(nil, nil)
	require.False(t, iter.First())
	require.ErrorIs(t, iter.Close(), io.ErrUnexpectedEOF)
	require.NoError(t, batch.Close())
}
