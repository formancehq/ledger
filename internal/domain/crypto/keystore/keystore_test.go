package keystore

import (
	"crypto/ed25519"
	"crypto/rand"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/signaturepb"
)

func mustKeyBytes(t *testing.T, ks *KeyStore, keyID string) ed25519.PublicKey {
	t.Helper()
	key, ok := ks.GetKey(keyID)
	require.True(t, ok)
	require.Equal(t, signaturepb.Algorithm_ALGORITHM_ED25519, key.Algorithm)

	return ed25519.PublicKey(key.Bytes)
}

func TestNewKeyStoreEmpty(t *testing.T) {
	t.Parallel()

	ks := NewKeyStore()
	require.False(t, ks.HasKeys())
	require.False(t, ks.HasKey("nonexistent"))
}

func TestAddAndGetKey(t *testing.T) {
	t.Parallel()

	pub, _, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)

	ks := NewKeyStore()
	ks.AddKey("admin-key", PublicKey{Bytes: pub}, "")

	require.True(t, ks.HasKeys())
	require.Equal(t, pub, mustKeyBytes(t, ks, "admin-key"))
	require.False(t, ks.HasKey("nonexistent"))
}

func TestRemovePublicKey(t *testing.T) {
	t.Parallel()

	pub, _, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)

	ks := NewKeyStore()
	ks.AddKey("key-1", PublicKey{Bytes: pub}, "")
	require.True(t, ks.HasKeys())

	ks.RemovePublicKey("key-1")
	require.False(t, ks.HasKeys())
	require.False(t, ks.HasKey("key-1"))
}

func TestReset(t *testing.T) {
	t.Parallel()

	pub, _, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)

	ks := NewKeyStore()
	ks.AddKey("key-1", PublicKey{Bytes: pub}, "")

	require.True(t, ks.HasKeys())

	ks.Reset()

	require.False(t, ks.HasKeys())
	require.False(t, ks.HasKey("key-1"))
}

func TestGetChildren_WithParent(t *testing.T) {
	t.Parallel()

	pub1, _, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	pub2, _, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	pub3, _, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)

	ks := NewKeyStore()
	ks.AddKey("root", PublicKey{Bytes: pub1}, "")
	ks.AddKey("child-1", PublicKey{Bytes: pub2}, "root")
	ks.AddKey("child-2", PublicKey{Bytes: pub3}, "root")

	children := ks.GetChildren("root")
	require.Len(t, children, 2)
	require.ElementsMatch(t, []string{"child-1", "child-2"}, children)

	// No children for a leaf key
	require.Empty(t, ks.GetChildren("child-1"))

	// No children for nonexistent key
	require.Empty(t, ks.GetChildren("nonexistent"))
}

// TestGetChildren_SortedDeterministic pins EN-1521: GetChildren feeds signing
// cascade revocation (RevokedSigningKeyLog.cascadedKeyIds + BFS order), which is
// chain-bound FSM output, so it must return children in a canonical order
// independent of the underlying map's iteration order (invariant #2). The keys
// are registered in a non-sorted order to prove the returned slice is sorted,
// not merely insertion-ordered.
func TestGetChildren_SortedDeterministic(t *testing.T) {
	t.Parallel()

	pub := func() ed25519.PublicKey {
		p, _, err := ed25519.GenerateKey(rand.Reader)
		require.NoError(t, err)

		return p
	}

	ks := NewKeyStore()
	ks.AddKey("root", PublicKey{Bytes: pub()}, "")
	for _, child := range []string{"child-m", "child-a", "child-z", "child-b"} {
		ks.AddKey(child, PublicKey{Bytes: pub()}, "root")
	}

	want := []string{"child-a", "child-b", "child-m", "child-z"}
	// Repeat: Go randomizes map iteration order per range, so a raw map range
	// would eventually return an unsorted slice.
	for range 32 {
		require.Equal(t, want, ks.GetChildren("root"),
			"GetChildren must return a canonically-sorted, deterministic slice")
	}
}

func TestRemovePublicKey_ClearsParent(t *testing.T) {
	t.Parallel()

	pub1, _, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	pub2, _, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)

	ks := NewKeyStore()
	ks.AddKey("root", PublicKey{Bytes: pub1}, "")
	ks.AddKey("child", PublicKey{Bytes: pub2}, "root")

	require.Len(t, ks.GetChildren("root"), 1)

	ks.RemovePublicKey("child")
	require.Empty(t, ks.GetChildren("root"))
}

func TestAddKey_WithParent(t *testing.T) {
	t.Parallel()

	pub, _, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)

	ks := NewKeyStore()
	ks.AddKey("child-key", PublicKey{Bytes: pub}, "parent-key")

	require.True(t, ks.HasKeys())
	require.Equal(t, pub, mustKeyBytes(t, ks, "child-key"))
	children := ks.GetChildren("parent-key")
	require.Len(t, children, 1)
	require.Equal(t, "child-key", children[0])
}

// TestAddKey_ReregistrationAsRootClearsParent pins the empty-parent branch
// of the upsert: re-registering an existing key ID with no parent must drop the
// previous edge, not keep it.
//
// The FSM rejects no duplicate key ID, so the sequence is reachable, and this map
// is what the revocation cascade walks. A retained edge would only survive until
// the next restart — recovery rebuilds the store from the persisted rows, which
// carry no parent — so the cascade would depend on whether a replica had restarted
// since the re-registration.
func TestAddKey_ReregistrationAsRootClearsParent(t *testing.T) {
	t.Parallel()

	parent, _, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	child, _, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	replacement, _, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)

	ks := NewKeyStore()
	ks.AddKey("parent-key", PublicKey{Bytes: parent}, "")
	ks.AddKey("child-key", PublicKey{Bytes: child}, "parent-key")

	require.Equal(t, []string{"child-key"}, ks.GetChildren("parent-key"))

	ks.AddKey("child-key", PublicKey{Bytes: replacement}, "")

	require.Empty(t, ks.GetChildren("parent-key"),
		"re-registering a key as a root must clear its previous parent edge")
	require.Equal(t, replacement, mustKeyBytes(t, ks, "child-key"),
		"the re-registration must still replace the key material")
}

// TestAddKey_ReregistrationMovesParent covers the non-empty counterpart: the
// edge follows the new parent instead of accumulating on both.
func TestAddKey_ReregistrationMovesParent(t *testing.T) {
	t.Parallel()

	pub, _, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)

	ks := NewKeyStore()
	ks.AddKey("first-parent", PublicKey{Bytes: pub}, "")
	ks.AddKey("second-parent", PublicKey{Bytes: pub}, "")
	ks.AddKey("child-key", PublicKey{Bytes: pub}, "first-parent")
	ks.AddKey("child-key", PublicKey{Bytes: pub}, "second-parent")

	require.Empty(t, ks.GetChildren("first-parent"))
	require.Equal(t, []string{"child-key"}, ks.GetChildren("second-parent"))
}

func TestMultipleKeys(t *testing.T) {
	t.Parallel()

	pub1, _, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	pub2, _, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)

	ks := NewKeyStore()
	ks.AddKey("key-1", PublicKey{Bytes: pub1}, "")
	ks.AddKey("key-2", PublicKey{Bytes: pub2}, "")

	require.True(t, ks.HasKeys())
	require.Equal(t, pub1, mustKeyBytes(t, ks, "key-1"))
	require.Equal(t, pub2, mustKeyBytes(t, ks, "key-2"))

	// Remove one key, the other should still be there
	ks.RemovePublicKey("key-1")
	require.True(t, ks.HasKeys())
	require.False(t, ks.HasKey("key-1"))
	require.Equal(t, pub2, mustKeyBytes(t, ks, "key-2"))
}
