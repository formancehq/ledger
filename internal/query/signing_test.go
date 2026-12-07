package query_test

import (
	"bytes"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/cockroachdb/pebble/v2/vfs/errorfs"
	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain/crypto/keystore"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/signaturepb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestReadSigningKeysPropagatesIteratorPositioningError(t *testing.T) {
	t.Parallel()
	toggle := &errorfs.Toggle{Injector: errorfs.ErrInjected.If(errorfs.Reads)}
	db, err := pebble.Open("test", &pebble.Options{FS: errorfs.Wrap(vfs.NewMem(), toggle)})
	require.NoError(t, err)
	defer func() {
		toggle.Off()
		require.NoError(t, db.Close())
	}()
	require.NoError(t, db.Set([]byte{dal.ZoneGlobal, dal.SubGlobSigningKey, 'k'}, bytes.Repeat([]byte{0x11}, 32), pebble.Sync))
	require.NoError(t, db.Flush())
	toggle.On()
	keys, malformed, err := query.ReadSigningKeys(db)
	require.ErrorContains(t, err, "iterating signing keys")
	require.ErrorContains(t, err, "injected error")
	require.Nil(t, keys)
	require.Nil(t, malformed)
}

func TestReadVersionedSigningKeyPreservesAlgorithmAndLargeKey(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	key := keystore.PublicKey{Algorithm: signaturepb.Algorithm(1), Bytes: bytes.Repeat([]byte{0xa5}, 2048)}
	batch := store.OpenWriteSession()
	require.NoError(t, state.SaveVersionedSigningKey(batch, "future-key", key, "parent"))
	require.NoError(t, batch.Commit())

	handle, err := store.NewDirectReadHandle()
	require.NoError(t, err)
	defer func() { _ = handle.Close() }()
	keys, malformed, err := query.ReadSigningKeys(handle)
	require.NoError(t, err)
	require.Empty(t, malformed)
	require.Equal(t, signaturepb.Algorithm(1), keys["future-key"].Algorithm)
	require.Equal(t, key.Bytes, keys["future-key"].PublicKey)
	require.Equal(t, "parent", keys["future-key"].ParentKeyID)
}

func TestReadSigningKeysRejectsCrossFormatDuplicate(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	batch := store.OpenWriteSession()
	require.NoError(t, state.SaveSigningKey(batch, "same-id", bytes.Repeat([]byte{0x11}, 32), ""))
	versionedRow, err := keystore.EncodeVersionedRow(keystore.PublicKey{
		Algorithm: signaturepb.Algorithm(1), Bytes: bytes.Repeat([]byte{0x22}, 2048),
	}, "")
	require.NoError(t, err)
	require.NoError(t, batch.SetBytes(append([]byte{dal.ZoneGlobal, dal.SubGlobSigningKeyV2}, "same-id"...), versionedRow))
	require.NoError(t, batch.Commit())
	handle, err := store.NewDirectReadHandle()
	require.NoError(t, err)
	defer func() { _ = handle.Close() }()
	keys, malformed, err := query.ReadSigningKeys(handle)
	require.NoError(t, err)
	require.NotContains(t, keys, "same-id")
	require.Len(t, malformed, 1)
}

func deleteAllSigningKeys(b *dal.WriteSession) error {
	return b.DeleteRangeNoSync(
		[]byte{dal.ZoneGlobal, dal.SubGlobSigningKey},
		[]byte{dal.ZoneGlobal, dal.SubGlobSigningKey + 1},
	)
}

func TestReadSigningKeys(t *testing.T) {
	t.Parallel()
	s := newTestStore(t)

	handle, err := s.NewDirectReadHandle()
	require.NoError(t, err)
	defer func() { _ = handle.Close() }()

	t.Run("empty store has no signing keys", func(t *testing.T) {
		keys, malformed, err := query.ReadSigningKeys(handle)
		require.NoError(t, err)
		require.Empty(t, keys)
		require.Empty(t, malformed)

		requireSig, err := query.ReadSigningConfig(s)
		require.NoError(t, err)
		require.False(t, requireSig)
	})

	t.Run("save and load signing keys", func(t *testing.T) {
		pubKey1 := make([]byte, 32)
		pubKey2 := make([]byte, 32)

		for i := range pubKey1 {
			pubKey1[i] = byte(i)
			pubKey2[i] = byte(i + 100)
		}

		batch := s.OpenWriteSession()
		require.NoError(t, state.SaveSigningKey(batch, "key-1", pubKey1, ""))
		require.NoError(t, state.SaveSigningKey(batch, "key-2", pubKey2, ""))
		require.NoError(t, batch.Commit())

		keys, malformed, err := query.ReadSigningKeys(handle)
		require.NoError(t, err)
		require.Empty(t, malformed)
		require.Len(t, keys, 2)
		require.Equal(t, pubKey1, keys["key-1"].PublicKey)
		require.Equal(t, pubKey2, keys["key-2"].PublicKey)
	})

	t.Run("delete signing key", func(t *testing.T) {
		batch := s.OpenWriteSession()
		require.NoError(t, state.DeleteSigningKey(batch, "key-1"))
		require.NoError(t, batch.Commit())

		keys, malformed, err := query.ReadSigningKeys(handle)
		require.NoError(t, err)
		require.Empty(t, malformed)
		require.Len(t, keys, 1)
		_, hasKey1 := keys["key-1"]
		require.False(t, hasKey1)

		_, hasKey2 := keys["key-2"]
		require.True(t, hasKey2)
	})

	t.Run("save and load signing config", func(t *testing.T) {
		batch := s.OpenWriteSession()
		require.NoError(t, state.SaveSigningConfig(batch, true))
		require.NoError(t, batch.Commit())

		requireSig, err := query.ReadSigningConfig(s)
		require.NoError(t, err)
		require.True(t, requireSig)

		batch = s.OpenWriteSession()
		require.NoError(t, state.SaveSigningConfig(batch, false))
		require.NoError(t, batch.Commit())

		requireSig, err = query.ReadSigningConfig(s)
		require.NoError(t, err)
		require.False(t, requireSig)
	})

	t.Run("delete all signing keys", func(t *testing.T) {
		// Add some keys first
		batch := s.OpenWriteSession()
		require.NoError(t, state.SaveSigningKey(batch, "a", make([]byte, 32), ""))
		require.NoError(t, state.SaveSigningKey(batch, "b", make([]byte, 32), ""))
		require.NoError(t, state.SaveSigningKey(batch, "c", make([]byte, 32), ""))
		require.NoError(t, batch.Commit())

		keys, malformed, err := query.ReadSigningKeys(handle)
		require.NoError(t, err)
		require.Empty(t, malformed)
		require.Len(t, keys, 4) // key-2 from previous test + a, b, c

		batch = s.OpenWriteSession()
		require.NoError(t, deleteAllSigningKeys(batch))
		require.NoError(t, batch.Commit())

		keys, malformed, err = query.ReadSigningKeys(handle)
		require.NoError(t, err)
		require.Empty(t, malformed)
		require.Empty(t, keys)
	})
}

// TestReadSigningKeysMalformedRows pins the bounds check on the public-key slice:
// value[:32] is length-checked before copy runs, so a row shorter than an Ed25519
// public key is REPORTED as malformed rather than panicking the reader. The boot
// path calls this, so a panic here is a crash-loop one corrupt byte can trigger —
// and the row is Raft-replicated, so it would be a crash-loop on every replica.
func TestReadSigningKeysMalformedRows(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name        string
		valueLength int
	}{
		{name: "empty value", valueLength: 0},
		{name: "single byte value", valueLength: 1},
		{name: "one byte short of a public key", valueLength: 31},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			s := newTestStore(t)

			handle, err := s.NewDirectReadHandle()
			require.NoError(t, err)
			t.Cleanup(func() { _ = handle.Close() })

			key := append([]byte{dal.ZoneGlobal, dal.SubGlobSigningKey}, []byte("short-key")...)
			value := make([]byte, tc.valueLength)

			batch := s.OpenWriteSession()
			require.NoError(t, batch.SetBytes(key, value))
			require.NoError(t, batch.Commit())

			keys, malformed, err := query.ReadSigningKeys(handle)
			require.NoError(t, err)
			require.Empty(t, keys)
			require.Len(t, malformed, 1)
			require.Equal(t, "short-key", malformed[0].KeyID)
			require.Equal(t, tc.valueLength, malformed[0].ValueLength)
			require.Contains(t, malformed[0].Reason, "shorter than an Ed25519 public key")
		})
	}
}

// TestReadSigningKeysWellFormedRowsStillDecode guards against a regression
// where the malformed-row check would also reject well-formed rows.
func TestReadSigningKeysWellFormedRowsStillDecode(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)

	handle, err := s.NewDirectReadHandle()
	require.NoError(t, err)
	t.Cleanup(func() { _ = handle.Close() })

	rootPubKey := make([]byte, 32)
	childPubKey := make([]byte, 32)

	for i := range rootPubKey {
		rootPubKey[i] = byte(i)
		childPubKey[i] = byte(i + 1)
	}

	batch := s.OpenWriteSession()
	require.NoError(t, state.SaveSigningKey(batch, "root", rootPubKey, ""))
	require.NoError(t, state.SaveSigningKey(batch, "child", childPubKey, "root"))
	require.NoError(t, batch.Commit())

	keys, malformed, err := query.ReadSigningKeys(handle)
	require.NoError(t, err)
	require.Empty(t, malformed)
	require.Len(t, keys, 2)
	require.Equal(t, rootPubKey, keys["root"].PublicKey)
	require.Empty(t, keys["root"].ParentKeyID)
	require.Equal(t, childPubKey, keys["child"].PublicKey)
	require.Equal(t, "root", keys["child"].ParentKeyID)
}
