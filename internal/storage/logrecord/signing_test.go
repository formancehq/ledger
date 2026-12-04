package logrecord

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/signaturepb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func testSigningLog(count int) *commonpb.Log {
	revoked := &commonpb.RevokedSigningKeyLog{KeyId: "root"}
	for i := range count {
		revoked.CascadedKeyIds = append(revoked.CascadedKeyIds, fmt.Sprintf("key-%016x", i))
	}
	if count > 10 {
		revoked.CascadedKeyIds[10] = ""
	}
	revoked.ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 50, protowire.VarintType), 7))
	payload := &commonpb.LogPayload{Type: &commonpb.LogPayload_RevokeSigningKey{RevokeSigningKey: revoked}}
	payload.ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 50, protowire.VarintType), 9))
	log := &commonpb.Log{Sequence: 11, Payload: payload, ResponseSignature: &signaturepb.SignedLog{}}
	log.ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 50, protowire.VarintType), 11))

	return log
}

func TestSigningCascadeReadsBoundedFragmentsFromSST(t *testing.T) {
	t.Parallel()

	const physicalSequence = 12 // Preserve the key versus payload check.
	const count = 8192
	log := testSigningLog(count)
	want := log.MarshalDeterministicVT(nil)
	path := t.TempDir()
	opts := &pebble.Options{DisableWAL: true, Logger: dal.DiscardPebbleLogger()}
	db, err := pebble.Open(path, opts)
	require.NoError(t, err)
	var writes int
	marker, err := StageSigningCascade(physicalSequence, log, func(key, value []byte) error {
		require.NotEmpty(t, value)
		require.LessOrEqual(t, len(value), MaxSigningFieldBlock)
		require.Equal(t, signingFragmentKey(physicalSequence, uint64(writes)), key)
		writes++

		return db.Set(key, value, pebble.NoSync)
	})
	require.NoError(t, err)
	require.Greater(t, writes, 2)
	require.Equal(t, want, log.MarshalDeterministicVT(nil), "the caller's log must not be modified")
	require.NoError(t, db.Flush())
	require.NoError(t, db.Close())

	db, err = pebble.Open(path, opts)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	split, tagged, err := DecodeSigningCascade(marker)
	require.NoError(t, err)
	require.True(t, tagged)
	require.Equal(t, uint64(11), split.Shell().GetSequence())
	require.Empty(t, split.Shell().GetPayload().GetRevokeSigningKey().GetCascadedKeyIds())
	pos := 0
	err = split.VisitDescendants(t.Context(), db, physicalSequence, func(id []byte) error {
		require.Less(t, pos, count)
		require.Equal(t, log.GetPayload().GetRevokeSigningKey().GetCascadedKeyIds()[pos], string(id))
		pos++

		return nil
	})
	require.NoError(t, err)
	require.Equal(t, count, pos)
	restored, err := split.Materialize(t.Context(), db, physicalSequence)
	require.NoError(t, err)
	require.True(t, log.EqualVT(restored))
	require.Equal(t, want, restored.MarshalDeterministicVT(nil))

	split, tagged, err = DecodeSigningCascade(want)
	require.NoError(t, err)
	require.False(t, tagged)
	require.Nil(t, split)
}

func TestSigningCascadeRejectsDamagedFragments(t *testing.T) {
	t.Parallel()

	const seq = 11
	cases := []struct {
		name string
		edit func(*pebble.DB, uint64) error
		want string
	}{
		{name: "missing block", want: "missing or malformed fragment 1", edit: func(db *pebble.DB, _ uint64) error {
			return db.Delete(signingFragmentKey(seq, 1), pebble.NoSync)
		}},
		{name: "missing tail", want: "incomplete signing log", edit: func(db *pebble.DB, last uint64) error {
			return db.Delete(signingFragmentKey(seq, last), pebble.NoSync)
		}},
		{name: "oversized block", want: "size 16385", edit: func(db *pebble.DB, _ uint64) error {
			return db.Set(signingFragmentKey(seq, 1), make([]byte, MaxSigningFieldBlock+1), pebble.NoSync)
		}},
		{name: "wrong wire type", want: "invalid descendant field", edit: func(db *pebble.DB, _ uint64) error {
			return db.Set(signingFragmentKey(seq, 1), []byte{0x10, 0x00}, pebble.NoSync)
		}},
		{name: "surplus block", want: "surplus descendants", edit: func(db *pebble.DB, last uint64) error {
			extra := protowire.AppendString(protowire.AppendTag(nil, descendantField, protowire.BytesType), "extra")

			return db.Set(signingFragmentKey(seq, last+1), extra, pebble.NoSync)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			db, err := pebble.Open(t.TempDir(), &pebble.Options{DisableWAL: true, Logger: dal.DiscardPebbleLogger()})
			require.NoError(t, err)
			defer func() { require.NoError(t, db.Close()) }()
			var last uint64
			marker, err := StageSigningCascade(seq, testSigningLog(8192), func(key, value []byte) error {
				require.Equal(t, signingFragmentKey(seq, last), key)
				last++

				return db.Set(key, value, pebble.NoSync)
			})
			require.NoError(t, err)
			require.Greater(t, last, uint64(2), "test must edit an actual boundary")
			split, tagged, err := DecodeSigningCascade(marker)
			require.NoError(t, err)
			require.True(t, tagged)
			require.NoError(t, tc.edit(db, last-1))
			err = split.VisitDescendants(t.Context(), db, seq, func([]byte) error { return nil })
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestStageSigningCascadeDoesNotReturnManifestAfterWriteFailure(t *testing.T) {
	t.Parallel()

	log := testSigningLog(8192)
	writeErr := errors.New("fragment write failed")
	var calls int
	marker, err := StageSigningCascade(11, log, func(_, _ []byte) error {
		calls++
		if calls == 2 {
			return writeErr
		}

		return nil
	})
	require.ErrorIs(t, err, writeErr)
	require.Equal(t, 2, calls)
	require.Nil(t, marker)

	log.GetPayload().GetRevokeSigningKey().CascadedKeyIds[0] = strings.Repeat("x", MaxSigningFieldBlock)
	marker, err = StageSigningCascade(11, log, func(_, _ []byte) error {
		t.Fatal("an oversized descendant must not be staged")

		return nil
	})
	require.ErrorContains(t, err, "does not fit")
	require.Nil(t, marker)
}

func TestSigningFragmentScanFindsGroupsWithoutManifests(t *testing.T) {
	t.Parallel()

	db, err := pebble.Open(t.TempDir(), &pebble.Options{DisableWAL: true, Logger: dal.DiscardPebbleLogger()})
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	require.NoError(t, db.Set(signingFragmentKey(19, 0), []byte{1}, pebble.NoSync))
	require.NoError(t, db.Set(signingFragmentKey(11, 0), []byte{2}, pebble.NoSync))
	require.NoError(t, db.Set(signingFragmentKey(11, 1), []byte{3}, pebble.NoSync))
	var groups []uint64
	require.NoError(t, ScanSigningFragmentSequences(t.Context(), dal.OrderedPebble(db), func(sequence uint64) error {
		groups = append(groups, sequence)

		return nil
	}))
	require.Equal(t, []uint64{11, 19}, groups)
	require.NoError(t, db.Set(signingFragmentPrefix(20), nil, pebble.NoSync))
	require.ErrorContains(t, ScanSigningFragmentSequences(t.Context(), dal.OrderedPebble(db), func(uint64) error { return nil }), "malformed history log fragment key")
}
