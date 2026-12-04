package scratch

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTreeMatchesOrderedMap(t *testing.T) {
	t.Parallel()
	tree, err := Open(t.Context(), t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, tree.Close()) })
	random := rand.New(rand.NewPCG(723, 41))
	want := make(map[string]string)
	for i := range 12_000 {
		key := fmt.Sprintf("%04d", random.IntN(1_500))
		switch op := random.IntN(12); {
		case op == 0:
			require.NoError(t, tree.Delete([]byte(key)))
			delete(want, key)
		case op == 1:
			upper := fmt.Sprintf("%04d", random.IntN(1_500))
			require.NoError(t, tree.DeleteRange([]byte(key), []byte(upper)))
			maps.DeleteFunc(want, func(k, _ string) bool { return k >= key && k < upper })
		case op <= 3:
			got, ok, err := tree.Get([]byte(key))
			require.NoError(t, err)
			value, found := want[key]
			require.Equal(t, found, ok, key)
			require.Equal(t, value, string(got), key)
		default:
			value := strings.Repeat("x", random.IntN(64))
			require.NoError(t, tree.Set([]byte(key), []byte(value)))
			want[key] = value
		}
		if i%93 == 0 {
			checkTreeRows(t, tree, want)
			checkTreeDepth(t, tree, tree.root)
		}
	}
	checkTreeRows(t, tree, want)
}

func checkTreeDepth(t *testing.T, tree *Tree, root int64) int {
	t.Helper()
	if root == 0 {
		return 0
	}
	n, err := tree.load(root)
	require.NoError(t, err)
	l, r := checkTreeDepth(t, tree, n.left), checkTreeDepth(t, tree, n.right)
	require.InDelta(t, l, r, 1)
	require.Equal(t, max(l, r)+1, int(n.height))

	return int(n.height)
}

func checkTreeRows(t *testing.T, tree *Tree, want map[string]string) {
	t.Helper()
	keys := slices.Sorted(maps.Keys(want))
	iter := tree.Iter(nil, nil)
	ok := iter.First()
	for _, key := range keys {
		require.True(t, ok)
		require.Equal(t, key, string(iter.Key()))
		value, err := iter.ValueAndErr()
		require.NoError(t, err)
		require.Equal(t, want[key], string(value))
		ok = iter.Next()
	}
	require.False(t, ok)
	require.NoError(t, iter.Close())
}

func TestTreeSeekBoundsAndMutation(t *testing.T) {
	t.Parallel()
	tree, err := Open(t.Context(), t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, tree.Close()) })
	for _, k := range []string{"", "a", "b", "d", "f", "g"} {
		require.NoError(t, tree.Set([]byte(k), nil))
	}
	empty, ok, err := tree.Get(nil)
	require.NoError(t, err)
	require.True(t, ok)
	require.Empty(t, empty)

	iter := tree.Iter([]byte("b"), []byte("g"))
	require.True(t, iter.SeekLT([]byte("z")))
	require.Equal(t, "f", string(iter.Key()))
	require.False(t, iter.SeekLT([]byte("b")))
	require.True(t, iter.SeekGE([]byte("a")))
	require.Equal(t, "b", string(iter.Key()))
	require.NoError(t, tree.Delete([]byte("b")))
	require.NoError(t, tree.Set([]byte("c"), []byte("after")))
	require.True(t, iter.Next())
	require.Equal(t, "c", string(iter.Key()))
	require.True(t, iter.SeekGE([]byte("e")))
	require.Equal(t, "f", string(iter.Key()))
	require.False(t, iter.Next())
	require.NoError(t, iter.Close())
}

func TestTreePayloadAcrossPages(t *testing.T) {
	t.Parallel()
	tree, err := Open(t.Context(), t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, tree.Close()) })
	// Force node, key and value reads on both sides of page boundaries,
	// including pages displaced from the fixed cache.
	for i := range 3_000 {
		key := fmt.Appendf(nil, "%08d", i)
		value := strings.Repeat("x", 1537+i%17)
		require.NoError(t, tree.Set(key, []byte(value)))
	}
	for i := range 3_000 {
		n := (i * 1709) % 3_000
		key := fmt.Appendf(nil, "%08d", n)
		expected := strings.Repeat("x", 1537+n%17)
		found, ok, err := tree.Get(key)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, expected, string(found))
		require.NoError(t, tree.Set(key, []byte(strings.Repeat("y", len(expected)))))
		found, ok, err = tree.Get(key)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, strings.Repeat("y", len(expected)), string(found))
	}
	key := []byte("larger than a page")
	large := []byte(strings.Repeat("123456789", 1000))
	require.NoError(t, tree.Set(key, large))
	found, ok, err := tree.Get(key)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, large, found)
}
