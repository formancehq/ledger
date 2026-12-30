package check

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

func TestSkipVerifierRetainsReconciledStateForBothDirections(t *testing.T) {
	t.Parallel()

	first := buildCreateTxWithTxMetadataItem(t, "L", "ref", "key", 2)
	duplicate := mustOrder(t, first)
	duplicate.GetLedgerScoped().GetApply().SkippableReasons = []commonpb.ErrorReason{
		commonpb.ErrorReason_ERROR_REASON_TRANSACTION_REFERENCE_CONFLICT,
	}
	items := []*auditpb.AuditItem{
		buildCreateLedgerItem(t, "L", 1), first, buildAuditItem(t, 3, duplicate),
	}
	verifier := newSkipVerifier()
	orders, err := verifier.observeAuditItems(items, 1, 3)
	require.NoError(t, err)
	conflictSkip := func(id string) *commonpb.LedgerLogPayload {
		return &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_OrderSkipped{
			OrderSkipped: &commonpb.OrderSkippedLog{Details: commonpb.MustFailureDetails("TRANSACTION_REFERENCE_CONFLICT",
				map[string]string{"ledger": "L", "reference": "ref", "existingTransactionId": id})},
		}}
	}
	validSkip := conflictSkip("1")
	verifier.reconcileReplay(items, orders, []*commonpb.Log{
		applyLog(2, &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_CreatedTransaction{
			CreatedTransaction: &commonpb.CreatedTransaction{Transaction: &commonpb.Transaction{
				Id: 1, Reference: "ref", Metadata: map[string]*commonpb.MetadataValue{"key": commonpb.NewStringValue("v")},
			}},
		}}),
		applyLog(3, validSkip),
	})
	var events []*servicepb.CheckStoreEvent
	record := func(event *servicepb.CheckStoreEvent) { events = append(events, event) }
	verifier.verifySkippedOrder("L", 3, validSkip, record)
	verifier.verifyElision(3, applyLog(3, validSkip), record)
	require.Empty(t, events)

	// The owner must retain the replay-confirmed transaction identity, rather
	// than accepting a context that only agrees with the order scan.
	forgedSkip := conflictSkip("2")
	verifier.verifySkippedOrder("L", 3, forgedSkip, record)
	requireInvalidSkipEvent(t, events, 3)
	require.Contains(t, events[0].GetError().GetMessage(), "context.existingTransactionId")

	// A malformed non-Apply projection still reaches the inverse check.
	events = nil
	verifier.verifyElision(3, &commonpb.Log{Payload: &commonpb.LogPayload{
		Type: &commonpb.LogPayload_DeleteLedger{},
	}}, record)
	requireInvalidSkipEvent(t, events, 3)
	require.Contains(t, events[0].GetError().GetMessage(), "not an OrderSkipped projection")

	// A second check cannot inherit authorization or timelines from this one.
	events = nil
	second := newSkipVerifier()
	second.verifySkippedOrder("L", 3, validSkip, record)
	requireInvalidSkipEvent(t, events, 3)
	require.Contains(t, events[0].GetError().GetMessage(), "did not authorise any skippable reason")
	events = nil
	_, err = second.observeAuditItems(items[2:], 3, 3)
	require.NoError(t, err)
	second.verifySkippedOrder("L", 3, validSkip, record)
	requireInvalidSkipEvent(t, events, 3)
	require.Contains(t, events[0].GetError().GetMessage(), "was not claimed on ledger")
}
