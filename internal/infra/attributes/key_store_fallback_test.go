package attributes

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
)

func TestKeyStoreFallbackLoaderAndBloom(t *testing.T) {
	t.Parallel()

	backing := map[string]string{}
	fallbackCalls := 0

	kvStore := newTestKV[Entry[string]]()
	ks := NewKeyStore[testKey, string](kvStore)
	ks.SetFallbackLoader(func(canonical []byte) (string, bool, error) {
		fallbackCalls++
		v, ok := backing[string(canonical)]

		return v, ok, nil
	}, true, 1024)

	// Never-written key is filtered by Bloom and never hits the fallback loader.
	_, _, err := ks.Get([]byte("never-written"))
	require.ErrorIs(t, err, domain.ErrNotFound)
	require.Equal(t, 0, fallbackCalls)

	// Write through Put (records in Bloom + cache), persist to backing, then
	// simulate cache eviction by replacing the underlying KV.
	_, _, err = ks.Put([]byte("k1"), "v1")
	require.NoError(t, err)
	backing["k1"] = "v1"

	ks.M = newTestKV[Entry[string]]()

	// Get misses cache, passes Bloom, reloads from backing, and repopulates cache.
	got, _, err := ks.Get([]byte("k1"))
	require.NoError(t, err)
	require.Equal(t, "v1", got)
	require.Equal(t, 1, fallbackCalls)

	// Second Get hits cache directly.
	got, _, err = ks.Get([]byte("k1"))
	require.NoError(t, err)
	require.Equal(t, "v1", got)
	require.Equal(t, 1, fallbackCalls)

	// Evict again and call Put: loadOldOnPut reloads "v1" as oldValue.
	ks.M = newTestKV[Entry[string]]()
	old, _, err := ks.Put([]byte("k1"), "v2")
	require.NoError(t, err)
	require.True(t, old.IsDefined())
	require.Equal(t, "v1", old.Value())
	require.Equal(t, 2, fallbackCalls)
	backing["k1"] = "v2"

	// Evict again and Tombstone: reloads existence and records tombstone.
	ks.M = newTestKV[Entry[string]]()
	_, _, err = ks.Tombstone([]byte("k1"))
	require.NoError(t, err)
	require.Equal(t, 3, fallbackCalls)

	_, _, err = ks.Get([]byte("k1"))
	require.ErrorIs(t, err, domain.ErrNotFound)
}
