package main

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/pkg/actions"
	"github.com/formancehq/ledger/v3/tests/oracle"
	"github.com/formancehq/ledger/v3/tests/oracle/oracletest"

	workloadinternal "github.com/formancehq/ledger/v3/tests/antithesis/workload/internal"
)

func TestAdmissionStructuralFailuresFollowRequestOrder(t *testing.T) {
	t.Parallel()
	ctx, client := skippableTestServer(t)
	_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", actions.CreateLedgerAction("L", nil)))
	require.NoError(t, err)
	invalidOptIn := func() *servicepb.Request {
		return actions.WithSkippableReasons(enforcementModeRequest("L", commonpb.ChartEnforcementMode_CHART_ENFORCEMENT_AUDIT, true), commonpb.ErrorReason_ERROR_REASON_ACCOUNT_TYPE_NOT_FOUND)
	}
	for _, tc := range []struct {
		name     string
		requests []*servicepb.Request
		code     string
	}{
		{"empty create before invalid opt-in", []*servicepb.Request{oracletest.TxReq("world", "a:1", "USD", 1), emptyTransaction("L"), invalidOptIn(), actions.RemoveAccountTypeAction("L", "absent")}, "EMPTY_TRANSACTION"},
		{"invalid opt-in before empty create", []*servicepb.Request{invalidOptIn(), emptyTransaction("L")}, "INVALID_SKIPPABLE_REASON"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			predicted := oracle.NewGlobalState().Apply(oracle.Bulk{Requests: tc.requests})
			require.False(t, predicted.OK)
			_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", tc.requests...))
			require.Error(t, err)
			require.Equal(t, predicted.Reason, workloadinternal.ErrorReason(err))
			require.True(t, failureFactsMatch(err, predicted.Details), "server refusal must match the predicted structural failure facts: %v", err)
			require.Equal(t, tc.code, commonpb.FailureDetailsCode(predicted.Details))
		})
	}
}
