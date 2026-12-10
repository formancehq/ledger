package indexes

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func initialCreationAuditFixture(t *testing.T) (*auditpb.AuditEntry, *commonpb.Index) {
	t.Helper()
	entry, index := creationAuditFixture(t)
	create := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Ledger: "main", Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{CreateLedger: &raftcmdpb.CreateLedgerOrder{}},
	}}}
	data, err := create.MarshalVT()
	require.NoError(t, err)
	entry.Idempotency.Key = "operator-ledger-create:uid:3"
	entry.OrderCount = 2
	entry.GetSuccess().MinLogSequence = 8
	entry.Items[0].OrderIndex = 1
	entry.Items = append([]*auditpb.AuditItem{{SerializedOrder: data, LogSequence: 8}}, entry.GetItems()...)

	return entry, index
}

func TestInitialCreationAttributionRequiresCompleteFreshBatch(t *testing.T) {
	t.Parallel()
	for _, mutation := range []string{"none", "wrong UID", "replaced", "missing items", "missing bytes", "nil item", "missing type", "replay", "wrong order", "wrong position", "wrong ledger", "failed"} {
		t.Run(mutation, func(t *testing.T) {
			t.Parallel()
			entry, row := initialCreationAuditFixture(t)
			switch mutation {
			case "wrong UID":
				entry.Idempotency.Key = "operator-ledger-create:other:3"
			case "replaced":
				row.CreatedAt = &commonpb.Timestamp{Data: 1235}
			case "missing items":
				entry.Items = entry.GetItems()[:1]
			case "missing bytes":
				entry.Items[1].SerializedOrder = nil
			case "nil item":
				entry.Items[1] = nil
			case "missing type":
				entry.Items[1].SerializedOrder = []byte{0x80, 0x06, 0x01} // A valid unknown field, without an order oneof.
			case "replay":
				for _, item := range entry.GetItems() {
					item.LogSequence = 0
				}
				entry.GetSuccess().MinLogSequence = 0
				entry.GetSuccess().MaxLogSequence = 0
			case "wrong order":
				entry.Items[0].SerializedOrder = entry.GetItems()[1].GetSerializedOrder()
			case "wrong position":
				entry.Items[1].OrderIndex = 3
			case "wrong ledger":
				entry.Ledgers = []string{"main", "other"}
				order := &raftcmdpb.Order{}
				require.NoError(t, order.UnmarshalVT(entry.GetItems()[1].GetSerializedOrder()))
				order.GetLedgerScoped().Ledger = "other"
				var err error
				entry.Items[1].SerializedOrder, err = order.MarshalVT()
				require.NoError(t, err)
			case "failed":
				entry.Outcome = &auditpb.AuditEntry_Failure{Failure: &auditpb.AuditFailure{}}
			}
			canonical := indexes.Canonical(row.GetId())
			owned, err := attributedInitialIndexes(entry, "main", "operator-ledger-create:uid:", map[string]*commonpb.Index{canonical: row})
			if mutation == "missing items" || mutation == "missing bytes" || mutation == "nil item" || mutation == "missing type" {
				require.ErrorContains(t, err, "incomplete order evidence")

				return
			}
			if mutation == "wrong position" {
				require.ErrorContains(t, err, "incomplete log evidence")
				require.Empty(t, owned)

				return
			}
			require.NoError(t, err)
			if mutation == "none" {
				require.True(t, owned[canonical])
			} else {
				require.Empty(t, owned)
			}
		})
	}
}

func TestAttributionExcludesCompleteUnexpectedBatchShapes(t *testing.T) {
	t.Parallel()
	entry, row := initialCreationAuditFixture(t)
	current := map[string]*commonpb.Index{indexes.Canonical(row.GetId()): row}
	got, err := attributedIndex(entry, "main", "operator-ledger-create:uid:", current)
	require.NoError(t, err)
	require.Empty(t, got)

	entry.OrderCount = 1
	entry.Items = entry.GetItems()[:1]
	entry.GetSuccess().MaxLogSequence = entry.GetSuccess().GetMinLogSequence()
	owned, err := attributedInitialIndexes(entry, "main", "operator-ledger-create:uid:", current)
	require.NoError(t, err)
	require.Empty(t, owned)
}

func TestAttributionValidatesLaterItemsBeforeRejectingBatchShape(t *testing.T) {
	t.Parallel()

	t.Run("singleton prefix with multiple orders", func(t *testing.T) {
		t.Parallel()
		entry, row := initialCreationAuditFixture(t)
		entry.Idempotency.Key = "operator/uid/attempt"
		current := map[string]*commonpb.Index{indexes.Canonical(row.GetId()): row}
		item := entry.GetItems()[1]
		serialized := item.GetSerializedOrder()
		item.SerializedOrder = nil

		got, err := attributedIndex(entry, "main", "operator/uid/", current)
		require.ErrorContains(t, err, "incomplete order evidence")
		require.Empty(t, got)

		item.SerializedOrder = serialized
		got, err = attributedIndex(entry, "main", "operator/uid/", current)
		require.NoError(t, err)
		require.Empty(t, got)
	})

	t.Run("initial prefix without leading ledger creation", func(t *testing.T) {
		t.Parallel()
		entry, row := initialCreationAuditFixture(t)
		current := map[string]*commonpb.Index{indexes.Canonical(row.GetId()): row}
		items := entry.GetItems()
		items[0].SerializedOrder = items[1].GetSerializedOrder()
		items[1].OrderIndex = 3

		got, err := attributedInitialIndexes(entry, "main", "operator-ledger-create:uid:", current)
		require.ErrorContains(t, err, "unexpected order position")
		require.Empty(t, got)

		items[1].OrderIndex = 1
		got, err = attributedInitialIndexes(entry, "main", "operator-ledger-create:uid:", current)
		require.NoError(t, err)
		require.Empty(t, got)
	})
}
