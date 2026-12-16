package check

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

func TestCheckerFSMVerifiesBucketAuditIndexCreationDate(t *testing.T) {
	t.Parallel()

	machine, store, attrs := newFSMPurgeMachine(t)
	id := indexes.AuditID(commonpb.AuditField_AUDIT_FIELD_TIMESTAMP)
	key := indexes.KeyFor("", id).Bytes()
	create := &raftcmdpb.Order{Type: &raftcmdpb.Order_SystemScoped{SystemScoped: &raftcmdpb.SystemScopedOrder{
		Payload: &raftcmdpb.SystemScopedOrder_CreateBucketIndex{CreateBucketIndex: &raftcmdpb.CreateIndexOrder{Id: id}},
	}}}
	drop := &raftcmdpb.Order{Type: &raftcmdpb.Order_SystemScoped{SystemScoped: &raftcmdpb.SystemScopedOrder{
		Payload: &raftcmdpb.SystemScopedOrder_DropBucketIndex{DropBucketIndex: &raftcmdpb.DropIndexOrder{Id: id}},
	}}}
	readRegistration := func() *commonpb.Index {
		t.Helper()
		reader, err := store.NewDirectReadHandle()
		require.NoError(t, err)
		defer func() { require.NoError(t, reader.Close()) }()
		row, err := attrs.Index.Get(reader, key)
		require.NoError(t, err)

		return row
	}

	applyFSMPurgeProposal(t, machine, store, attrs, 1, create.CloneVT())
	first := readRegistration()
	require.NotZero(t, first.GetCreatedAt().GetData())
	require.Empty(t, runFSMPurgeCheck(t, store, attrs))

	applyFSMPurgeProposal(t, machine, store, attrs, 2, drop)
	require.Nil(t, readRegistration())
	require.Empty(t, runFSMPurgeCheck(t, store, attrs))

	applyFSMPurgeProposal(t, machine, store, attrs, 3, create.CloneVT())
	current := readRegistration()
	recreatedAt := current.GetCreatedAt().GetData()
	require.Greater(t, recreatedAt, first.GetCreatedAt().GetData())
	require.Empty(t, runFSMPurgeCheck(t, store, attrs))

	for _, tc := range []struct {
		name string
		at   *commonpb.Timestamp
	}{
		{"missing", nil},
		{"zero", &commonpb.Timestamp{}},
		{"altered", &commonpb.Timestamp{Data: recreatedAt + 1}},
		{"previous incarnation", first.GetCreatedAt()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := current.CloneVT()
			row.CreatedAt = tc.at
			batch := store.OpenWriteSession()
			_, err := attrs.Index.Set(batch, key, row)
			require.NoError(t, err)
			require.NoError(t, batch.Commit())

			findings := runFSMPurgeCheck(t, store, attrs)
			require.Len(t, findings, 1, "only the registry timestamp was changed")
			require.Equal(t, servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INDEX_MISMATCH, findings[0].GetErrorType())
			require.Contains(t, findings[0].GetMessage(), `id "audit:timestamp"`)
			require.Contains(t, findings[0].GetMessage(), fmt.Sprintf("stored CreatedAt=%d (present=%t)", tc.at.GetData(), tc.at != nil))
			require.Contains(t, findings[0].GetMessage(), fmt.Sprintf("audit-derived CreatedAt=%d", recreatedAt))
		})
	}
}
