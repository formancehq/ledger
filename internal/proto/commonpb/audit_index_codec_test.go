package commonpb_test

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

func TestAuditIndexIDPreservesJSONEnum(t *testing.T) {
	t.Parallel()

	check := func(t *testing.T, field commonpb.AuditField, expected string) {
		t.Helper()
		id := &commonpb.IndexID{Kind: &commonpb.IndexID_Audit{Audit: field}}
		wire, err := json.Marshal(id)
		require.NoError(t, err)
		require.JSONEq(t, expected, string(wire))

		decoded := new(commonpb.IndexID)
		require.NoError(t, protojson.Unmarshal(wire, decoded))
		require.Equal(t, field, decoded.GetAudit())
		require.Equal(t, commonpb.IndexID_KindReaderCase_Audit, decoded.AsReader().WhichKind())
	}

	for value, name := range commonpb.AuditField_name {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			check(t, commonpb.AuditField(value), `{"audit":"`+name+`"}`)
		})
	}
	t.Run("future field", func(t *testing.T) {
		t.Parallel()
		check(t, commonpb.AuditField(127), `{"audit":127}`)
	})
}

func TestBucketIndexAuditLogEncoding(t *testing.T) {
	t.Parallel()
	const field = commonpb.AuditField_AUDIT_FIELD_TIMESTAMP
	id := &commonpb.IndexID{Kind: &commonpb.IndexID_Audit{Audit: field}}
	for _, tc := range []struct {
		name        string
		payload     *commonpb.LogPayload
		tag         byte
		readerCase  commonpb.LogPayload_TypeReaderCase
		readIndexID func(commonpb.LogPayloadReader) commonpb.IndexIDReader
	}{
		{"create", &commonpb.LogPayload{Type: &commonpb.LogPayload_CreateBucketIndex{
			CreateBucketIndex: &commonpb.CreatedIndexLog{Id: id},
		}}, 0xb2, commonpb.LogPayload_TypeReaderCase_CreateBucketIndex,
			func(r commonpb.LogPayloadReader) commonpb.IndexIDReader { return r.GetCreateBucketIndex().GetId() }},
		{"drop", &commonpb.LogPayload{Type: &commonpb.LogPayload_DropBucketIndex{
			DropBucketIndex: &commonpb.DroppedIndexLog{Id: id},
		}}, 0xba, commonpb.LogPayload_TypeReaderCase_DropBucketIndex,
			func(r commonpb.LogPayloadReader) commonpb.IndexIDReader { return r.GetDropBucketIndex().GetId() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			// Stable log tag, four-byte log payload and nested IndexID.audit.
			want := []byte{tc.tag, 1, 4, 0x0a, 2, 0x28, byte(field)}
			wire, err := tc.payload.MarshalVT()
			require.NoError(t, err)
			require.Equal(t, want, wire)
			require.Equal(t, want, tc.payload.MarshalDeterministicVT(nil))

			decoded := new(commonpb.LogPayload)
			require.NoError(t, decoded.UnmarshalVT(want))
			require.True(t, tc.payload.EqualVT(decoded))
			require.True(t, proto.Equal(tc.payload, decoded))
			clone := decoded.CloneVT()
			require.True(t, decoded.EqualVT(clone))
			reader := clone.AsReader()
			require.Equal(t, tc.readerCase, reader.WhichType())
			require.Equal(t, field, tc.readIndexID(reader).GetAudit())

			require.Error(t, new(commonpb.LogPayload).UnmarshalVT(want[:len(want)-1]))
		})
	}
}
