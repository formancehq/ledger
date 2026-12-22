package main

import (
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/pkg/actions"
	"github.com/formancehq/ledger/v3/tests/oracle"

	workloadinternal "github.com/formancehq/ledger/v3/tests/antithesis/workload/internal"
)

// Every client write the generator can send to a mirror ledger gets the
// outcome the oracle predicts from the documented contract.
func TestMirrorWritesAgainstServer(t *testing.T) {
	t.Parallel()
	ctx, client := skippableTestServer(t)
	state := oracle.NewGlobalState()
	apply := func(t *testing.T, req *servicepb.Request, want string) {
		t.Helper()
		bulk := oracle.Bulk{Requests: []*servicepb.Request{req}}
		predicted := state.Apply(bulk)
		require.Equal(t, want, predicted.Reason, "oracle prediction for %v", req)
		_, err := client.Apply(ctx, applyRequest(bulk))
		if predicted.OK {
			require.NoError(t, err)
			state = predicted.State
		} else {
			require.Equal(t, predicted.Reason, workloadinternal.ErrorReason(err), "server error: %v", err)
		}
	}
	mirror := func(name string, types map[string]*commonpb.AccountType) *servicepb.Request {
		return &servicepb.Request{Type: &servicepb.Request_CreateLedger{CreateLedger: &servicepb.CreateLedgerRequest{
			Name: name, Mode: commonpb.LedgerMode_LEDGER_MODE_MIRROR,
			MirrorSource: &commonpb.MirrorSourceConfig{LedgerName: "unused"},
			AccountTypes: types,
		}}}
	}

	inMirror := domain.ErrReasonLedgerInMirrorMode
	for _, tc := range []struct {
		req  *servicepb.Request
		want string
	}{
		{mirror("M", map[string]*commonpb.AccountType{"t-1": {Pattern: "t-1:{id}"}}), ""},
		{actions.AddAccountTypeAction("M", "t-3", "t-3:{id}"), ""},
		{actions.RemoveAccountTypeAction("M", "t-3"), ""},
		{actions.SaveLedgerMetadataAction("M", map[string]string{"region": "eu"}), ""},
		{actions.DeleteLedgerMetadataAction("M", "region"), ""},
		{actions.SetMetadataFieldTypeAction("M", commonpb.TargetType_TARGET_TYPE_ACCOUNT, "k", commonpb.MetadataType_METADATA_TYPE_STRING), ""},
		{actions.SaveNumscriptWithVersionAction("M", "s", "send [USD 1] (\n  source = @world\n  destination = @a\n)", "1.0.0"), ""},
		{actions.CreatePreparedQueryAction("q", "M", commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, nil), ""},
		{actions.DeletePreparedQueryAction("M", "q"), ""},
		{actions.CreateForceTransactionAction("M", []*commonpb.Posting{commonpb.NewPosting("world", "a:1", "USD", big.NewInt(1))}, nil), inMirror},
		{actions.SaveAccountMetadataAction("M", "a:1", map[string]string{"k": "v"}), inMirror},
		{actions.RevertTransactionAction("M", 1, false, false, nil), inMirror},
	} {
		apply(t, tc.req, tc.want)
	}
	// This mirror has no observed source head, so promotion must fail without
	// changing its mode. The oracle models committed orders, not source progress.
	promotion := oracle.Bulk{Requests: []*servicepb.Request{{Type: &servicepb.Request_PromoteLedger{
		PromoteLedger: &servicepb.PromoteLedgerRequest{Ledger: "M"},
	}}}}
	require.True(t, state.Apply(promotion).OK)
	_, err := client.Apply(ctx, applyRequest(promotion))
	require.True(t, isUnobservedMirrorPromotion(promotion, err), "promotion error: %v", err)
	info, err := client.GetLedger(ctx, &servicepb.GetLedgerRequest{Ledger: "M"})
	require.NoError(t, err)
	require.Equal(t, commonpb.LedgerMode_LEDGER_MODE_MIRROR, info.GetMode())
	apply(t, actions.AddAccountTypeAction("M", "t-2", "t-2:{id}"), "")
	_, ok := state.Ledger("M").Types().Get("t-2")
	require.True(t, ok, "account types remain configurable after rejected promotion")
}
