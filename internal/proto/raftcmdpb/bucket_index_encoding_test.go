package raftcmdpb_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func TestBucketIndexOrdersPreserveRaftEncoding(t *testing.T) {
	t.Parallel()
	const field = commonpb.AuditField_AUDIT_FIELD_IDEMPOTENCY_KEY
	id := &commonpb.IndexID{Kind: &commonpb.IndexID_Audit{Audit: field}}
	for _, tc := range []struct {
		name        string
		order       *raftcmdpb.SystemScopedOrder
		tag         byte
		readerCase  raftcmdpb.SystemScopedOrder_PayloadReaderCase
		readIndexID func(raftcmdpb.SystemScopedOrderReader) commonpb.IndexIDReader
	}{
		{"create", &raftcmdpb.SystemScopedOrder{Payload: &raftcmdpb.SystemScopedOrder_CreateBucketIndex{
			CreateBucketIndex: &raftcmdpb.CreateIndexOrder{Id: id},
		}}, 0x62, raftcmdpb.SystemScopedOrder_PayloadReaderCase_CreateBucketIndex,
			func(r raftcmdpb.SystemScopedOrderReader) commonpb.IndexIDReader {
				return r.GetCreateBucketIndex().GetId()
			}},
		{"drop", &raftcmdpb.SystemScopedOrder{Payload: &raftcmdpb.SystemScopedOrder_DropBucketIndex{
			DropBucketIndex: &raftcmdpb.DropIndexOrder{Id: id},
		}}, 0x6a, raftcmdpb.SystemScopedOrder_PayloadReaderCase_DropBucketIndex,
			func(r raftcmdpb.SystemScopedOrderReader) commonpb.IndexIDReader {
				return r.GetDropBucketIndex().GetId()
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			want := []byte{tc.tag, 4, 0x0a, 2, 0x28, byte(field)}
			wire, err := tc.order.MarshalVT()
			require.NoError(t, err)
			require.Equal(t, want, wire)

			decoded := new(raftcmdpb.SystemScopedOrder)
			require.NoError(t, decoded.UnmarshalVT(want))
			require.True(t, proto.Equal(tc.order, decoded))
			clone := decoded.CloneVT()
			require.True(t, decoded.EqualVT(clone))
			reader := clone.AsReader()
			require.Equal(t, tc.readerCase, reader.WhichPayload())
			require.Equal(t, field, tc.readIndexID(reader).GetAudit())

			var clonedID *commonpb.IndexID
			switch tc.readerCase {
			case raftcmdpb.SystemScopedOrder_PayloadReaderCase_CreateBucketIndex:
				require.Nil(t, reader.GetDropBucketIndex())
				require.Nil(t, clone.GetDropBucketIndex())
				clonedID = clone.GetCreateBucketIndex().GetId()
			case raftcmdpb.SystemScopedOrder_PayloadReaderCase_DropBucketIndex:
				require.Nil(t, reader.GetCreateBucketIndex())
				require.Nil(t, clone.GetCreateBucketIndex())
				clonedID = clone.GetDropBucketIndex().GetId()
			}
			require.NotNil(t, clonedID)
			clonedID.Kind = &commonpb.IndexID_Audit{Audit: commonpb.AuditField_AUDIT_FIELD_TIMESTAMP}
			require.False(t, decoded.EqualVT(clone))
			require.Equal(t, field, tc.readIndexID(decoded.AsReader()).GetAudit())

			require.Error(t, new(raftcmdpb.SystemScopedOrder).UnmarshalVT(want[:len(want)-1]))
		})
	}
}
