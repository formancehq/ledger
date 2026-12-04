package check

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

func TestStoredSigningCascadeDecoderMatchesLegacySemantics(t *testing.T) {
	t.Parallel()

	ids := make([]string, 512)
	for i := range ids {
		ids[i] = fmt.Sprintf("key-%06d", i)
	}
	ids[13] = "" // Even an empty stored element occupies a position.
	revoke := &commonpb.RevokedSigningKeyLog{KeyId: "root", CascadedKeyIds: ids}
	revoke.ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 9, protowire.VarintType), 7))
	base := &commonpb.Log{Sequence: 4, Payload: &commonpb.LogPayload{
		Type: &commonpb.LogPayload_RevokeSigningKey{RevokeSigningKey: revoke},
	}}
	base.ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 12, protowire.VarintType), 99))
	canonical, err := base.MarshalVT()
	require.NoError(t, err)
	extra, err := (&commonpb.RevokedSigningKeyLog{KeyId: "updated", CascadedKeyIds: []string{"extra"}}).MarshalVT()
	require.NoError(t, err)
	extra = appendWireMessage(nil, 5, extra)

	payload, err := base.GetPayload().MarshalVT()
	require.NoError(t, err)
	revokeBytes, err := revoke.MarshalVT()
	require.NoError(t, err)
	malformedRevoke := protowire.AppendVarint(protowire.AppendTag(revokeBytes, 2, protowire.VarintType), 1)
	cases := []struct {
		name string
		raw  []byte
		fast bool
	}{
		{name: "canonical with unknown fields", raw: canonical, fast: true},
		{name: "merged log payload", raw: appendWireMessage(append([]byte(nil), canonical...), 2, extra)},
		{name: "merged revoke variant", raw: appendWireMessage(nil, 2, append(append([]byte(nil), payload...), extra...))},
		{name: "non-revoke wins the oneof", raw: appendWireMessage(nil, 2, appendWireMessage(append([]byte(nil), payload...), 4, nil))},
		{name: "truncated envelope", raw: canonical[:len(canonical)-1]},
		{name: "wrong descendant wire type", raw: appendWireMessage(nil, 2, appendWireMessage(nil, 5, malformedRevoke))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			legacy := new(commonpb.Log)
			legacyErr := legacy.UnmarshalVT(tc.raw)
			decoded, err := decodeStoredAuditLog(tc.raw)
			if legacyErr != nil {
				require.EqualError(t, err, legacyErr.Error())

				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.fast, decoded.cascadeWire != nil)
			replay := auditVerification{}
			equal, err := replay.equalLog(t.Context(), legacy.GetSequence(), decoded, legacy)
			require.NoError(t, err)
			require.True(t, equal)
			if !tc.fast {
				require.True(t, legacy.EqualVT(decoded.log))

				return
			}
			// Reconstruct only in this test to prove raw field order and the
			// rest of the decoded envelope match the legacy decoder exactly.
			actual := decoded.log.GetPayload().GetRevokeSigningKey()
			require.Empty(t, actual.GetCascadedKeyIds())
			stream := decoded.descendants()
			for {
				id, ok, err := stream.next()
				require.NoError(t, err)
				if !ok {
					break
				}
				actual.CascadedKeyIds = append(actual.CascadedKeyIds, string(id.wire))
			}
			require.True(t, legacy.EqualVT(decoded.log))
		})
	}
}

func appendWireMessage(dst []byte, number protowire.Number, message []byte) []byte {
	return protowire.AppendBytes(protowire.AppendTag(dst, number, protowire.BytesType), message)
}
