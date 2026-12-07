package check

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/query"
)

func TestCheckOversizedAuthenticatedProposal(t *testing.T) {
	t.Parallel()

	const ledger = "streamed"
	engine := newTestEngine(t)
	logs := engine.processAndCommit(createLedgerOrder(ledger),
		createTransactionOrder(ledger, true, &commonpb.Posting{
			Source: "world", Destination: "alice", Asset: "USD", Amount: commonpb.NewUint256FromUint64(100),
		}))
	require.Len(t, logs, 2)

	reader, err := engine.store.NewReadHandle()
	require.NoError(t, err)
	entry, err := query.ReadAuditEntry(t.Context(), reader, 1)
	require.NoError(t, err)
	items, err := query.ReadAuditItems(t.Context(), reader, 1)
	require.NoError(t, err)
	require.NoError(t, reader.Close())

	// Add valid unknown fields: they are bound by the chain but have no
	// ledger effect. Each row fits alone, and together they force the
	// authenticated second pass for a create followed by its dependent order.
	padding := bytes.Repeat([]byte{0x3f}, auditItemBufferBytes/2)
	orders := make([]*raftcmdpb.Order, len(items))
	for i, item := range items {
		item.SerializedOrder = protowire.AppendTag(item.GetSerializedOrder(), 190, protowire.BytesType)
		item.SerializedOrder = protowire.AppendBytes(item.GetSerializedOrder(), padding)
		require.Less(t, len(item.GetSerializedOrder()), auditItemBufferBytes)
		orders[i] = decodeAuditOrder(item)
		require.NotNil(t, orders[i])
	}
	require.Greater(t, len(items[0].GetSerializedOrder())+len(items[1].GetSerializedOrder()), auditItemBufferBytes)
	const key = "oversized-proposal"
	entry.Idempotency = &commonpb.Idempotency{Key: key}
	persistAuditEntry(t, engine.store, entry, items, engine.clusterID)
	writeIdempotencyEntry(t, engine.store, key, &commonpb.IdempotencyKeyValue{
		CreatedAt: entry.GetTimestamp().GetData(), Hash: processing.HashOrders(orders),
		FirstLogSequence: logs[0].GetSequence(), LogCount: 2,
	})

	require.Empty(t, collectCheckErrors(t, engine.store, engine.attrs))

	// A later bad row invalidates the whole group. If replay consumes rows
	// prematurely this malformed order would abort Check instead of reporting
	// the hash mismatch and continuing.
	items[1].SerializedOrder[0] = 0
	rewriteAuditEntry(t, engine.store, entry, items)
	findings := collectCheckErrors(t, engine.store, engine.attrs)
	require.NotEmpty(t, findings)
	require.Equal(t, servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_HASH_MISMATCH, findings[0].GetErrorType())
	require.Contains(t, findings[0].GetMessage(), "audit hash chain broken at sequence 1")
}
