package main

import (
	"testing"

	"github.com/stretchr/testify/require"
	"hegel.dev/go/hegel"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/tests/oracle"
	"github.com/formancehq/ledger/v3/tests/oracle/oracletest"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/generation"
)

func TestGenerateEnforcementMode(t *testing.T) {
	t.Parallel()
	hegel.Test(t, func(ht *hegel.T) {
		src := generation.NewSource(ht)

		for range 100 {
			req := generateEnforcementMode(src, "ledger")
			result := oracle.NewGlobalState().Apply(oracle.Bulk{Requests: []*servicepb.Request{req}})
			require.True(t, result.OK)
			require.Equal(t, "ledger", oracle.LedgerOf(req))
			require.Contains(t, []commonpb.ChartEnforcementMode{commonpb.ChartEnforcementMode_CHART_ENFORCEMENT_STRICT, commonpb.ChartEnforcementMode_CHART_ENFORCEMENT_AUDIT}, result.State.Ledger("ledger").DefaultEnforcementMode())
			require.Equal(t, []uint64{1}, result.State.Ledger("ledger").LogIDs())
		}
	}, hegel.WithTestCases(1), hegel.WithDatabase(""), hegel.WithBackend(hegel.BackendURandom))
}

func TestLedgerReadRequiresModeFromSameSnapshot(t *testing.T) {
	t.Parallel()
	create := &servicepb.Request{Type: &servicepb.Request_CreateLedger{CreateLedger: &servicepb.CreateLedgerRequest{Name: "L"}}}
	base := oracle.NewGlobalState().Apply(oracle.Bulk{Requests: []*servicepb.Request{create, oracletest.AddTypeReq("known")}}).State
	audit := base.Apply(oracle.Bulk{Requests: []*servicepb.Request{enforcementModeRequest("L", commonpb.ChartEnforcementMode_CHART_ENFORCEMENT_AUDIT, false)}}).State
	chart := map[string]*commonpb.AccountType{"known": {Name: "known", Pattern: "known:{id}"}}
	info := func(types map[string]*commonpb.AccountType, mode commonpb.ChartEnforcementMode) *commonpb.LedgerInfo {
		return &commonpb.LedgerInfo{Name: "L", AccountTypes: types, DefaultEnforcementMode: mode}
	}
	require.True(t, ledgerInfoMatches(audit, info(chart, commonpb.ChartEnforcementMode_CHART_ENFORCEMENT_AUDIT)))
	require.False(t, ledgerInfoMatches(audit, info(chart, commonpb.ChartEnforcementMode_CHART_ENFORCEMENT_STRICT)))
	require.False(t, ledgerInfoMatches(base, info(chart, commonpb.ChartEnforcementMode_CHART_ENFORCEMENT_AUDIT)))
	require.False(t, ledgerInfoMatches(audit, info(nil, commonpb.ChartEnforcementMode_CHART_ENFORCEMENT_AUDIT)))
}
