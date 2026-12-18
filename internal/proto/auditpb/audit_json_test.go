package auditpb

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	commonpb "github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// TestAuditEntryView_MarshalJSON_CamelCase guards the camelCase JSON invariant on
// the HTTP audit surface: the default sonic struct-tag encoding would emit
// snake_case (proposal_id, order_count, hash_version, log_sequence, …), which
// this hand-written codec must override.
func TestAuditEntryView_MarshalJSON_CamelCase(t *testing.T) {
	t.Parallel()

	entry := &AuditEntryView{
		Sequence:             7,
		Timestamp:            &commonpb.Timestamp{Data: 1700000000000000},
		ProposalId:           42,
		OrderCount:           1,
		Ledgers:              []string{"main"},
		HashVersion:          3,
		RequiredCapabilities: []uint32{7, 11},
		Hash:                 []byte{0xde, 0xad, 0xbe, 0xef},
		Outcome: &AuditEntryView_Success{Success: &AuditSuccess{
			MinLogSequence: 10,
			MaxLogSequence: 12,
		}},
		Items: []*AuditOrderView{
			{OrderIndex: 3, OrderType: "create_transaction", Ledger: "main", LogSequence: 11},
		},
	}

	data, err := entry.MarshalJSON()
	require.NoError(t, err)

	out := string(data)

	// camelCase keys present
	require.Contains(t, out, `"sequence":7`)
	require.Contains(t, out, `"proposalId":42`)
	require.Contains(t, out, `"orderCount":1`)
	require.Contains(t, out, `"hashVersion":3`)
	require.Contains(t, out, `"requiredCapabilities":[7,11]`)
	require.Contains(t, out, `"minLogSequence":10`)
	require.Contains(t, out, `"maxLogSequence":12`)
	require.Contains(t, out, `"orderIndex":3`)
	require.Contains(t, out, `"logSequence":11`)
	// typed-nil sub-messages are omitted, not rendered as "{}"
	require.NotContains(t, out, `"callerSnapshot"`)
	require.NotContains(t, out, `"idempotency"`)
	require.NotContains(t, out, `"signature"`)
	// The hash remains hex-encoded.
	require.Contains(t, out, `"hash":"deadbeef"`)
	require.Contains(t, out, `"orderType":"create_transaction"`)
	require.Contains(t, out, `"ledger":"main"`)
	require.NotContains(t, out, `"serializedOrder"`)

	// no snake_case leakage
	for _, snake := range []string{"proposal_id", "order_count", "hash_version", "min_log_sequence", "max_log_sequence", "order_index", "log_sequence", "serialized_order"} {
		require.Falsef(t, strings.Contains(out, snake), "must use camelCase, found %q", snake)
	}
}

// TestAuditEntryView_MarshalJSON_PreservesMeaningfulZeros guards against omitempty
// dropping numeric fields whose zero value is a real, documented state: the
// first audit entry (sequence 0), the first order of a proposal (orderIndex 0),
// an idempotent-replay/failed order (logSequence 0), and an all-idempotent
// success (minLogSequence == maxLogSequence == 0). A generated client iterating
// the documented list schema must see these keys, not have them silently absent.
func TestAuditEntryView_MarshalJSON_PreservesMeaningfulZeros(t *testing.T) {
	t.Parallel()

	entry := &AuditEntryView{
		Sequence:    0,
		ProposalId:  0,
		OrderCount:  0,
		HashVersion: 0,
		Outcome:     &AuditEntryView_Success{Success: &AuditSuccess{MinLogSequence: 0, MaxLogSequence: 0}},
		Items:       []*AuditOrderView{{OrderIndex: 0, LogSequence: 0}},
	}

	data, err := entry.MarshalJSON()
	require.NoError(t, err)

	out := string(data)
	require.Contains(t, out, `"sequence":0`)
	require.Contains(t, out, `"proposalId":0`)
	require.Contains(t, out, `"orderCount":0`)
	require.Contains(t, out, `"hashVersion":0`)
	require.Contains(t, out, `"minLogSequence":0`)
	require.Contains(t, out, `"maxLogSequence":0`)
	require.Contains(t, out, `"orderIndex":0`)
	require.Contains(t, out, `"logSequence":0`)
}

// TestAuditEntryView_MarshalJSON_PropagatesSubmessageError asserts that a protojson
// failure on a chain-bound submessage (here callerSnapshot, via an invalid-UTF8
// scope string) surfaces as an error rather than silently dropping the field —
// an incomplete audit record must never look valid (invariant #7).
func TestAuditEntryView_MarshalJSON_PropagatesSubmessageError(t *testing.T) {
	t.Parallel()

	entry := &AuditEntryView{
		Sequence: 7,
		CallerSnapshot: &commonpb.CallerSnapshot{
			Principal: &commonpb.CallerSnapshot_Anonymous{
				// Invalid UTF-8: protojson.Marshal rejects it.
				Anonymous: &commonpb.AnonymousCaller{Scopes: []string{"\xff\xfe"}},
			},
		},
	}

	_, err := entry.MarshalJSON()
	require.Error(t, err)
	require.Contains(t, err.Error(), "callerSnapshot")
}

// TestAuditFailure_MarshalJSON renders the reason enum as its string name.
func TestAuditFailure_MarshalJSON(t *testing.T) {
	t.Parallel()

	f := &AuditFailure{
		Details: commonpb.MustFailureDetails("INSUFFICIENT_FUNDS", map[string]string{"account": "bank", "asset": "USD", "amount": "10", "balance": "0", "color": ""}),
	}

	data, err := f.MarshalJSON()
	require.NoError(t, err)

	out := string(data)
	require.Contains(t, out, `"reason":"ERROR_REASON_INSUFFICIENT_FUNDS"`)
	require.Contains(t, out, `"code":"INSUFFICIENT_FUNDS"`)
	require.Contains(t, out, `"account":"bank"`)
	require.Contains(t, out, `"asset":"USD"`)
	require.NotContains(t, out, `"message"`)
}
