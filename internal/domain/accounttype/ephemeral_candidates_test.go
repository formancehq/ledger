package accounttype

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func TestEphemeralCandidatesRetainAttemptedPatterns(t *testing.T) {
	t.Parallel()
	ephemeral := func(pattern string) *commonpb.AccountType {
		return &commonpb.AccountType{Name: "same-name", Pattern: pattern, Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL}
	}
	add := func(ledger string, typ *commonpb.AccountType) *raftcmdpb.Order {
		return &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: ledger, Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_AddAccountType{AddAccountType: &raftcmdpb.AddAccountTypeOrder{AccountType: typ}}}}}}}
	}
	create := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: "first", Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{CreateLedger: &raftcmdpb.CreateLedgerOrder{AccountTypes: map[string]*commonpb.AccountType{"same-name": ephemeral("initial:{id}"), "normal": {Name: "normal", Pattern: "normal:{id}"}}}}}}}
	attempted := add("first", ephemeral("attempted:{id}"))
	attempted.GetLedgerScoped().GetApply().SkippableReasons = []commonpb.ErrorReason{commonpb.ErrorReason_ERROR_REASON_ACCOUNT_TYPE_ALREADY_EXISTS}
	removed := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: "first", Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_RemoveAccountType{RemoveAccountType: &raftcmdpb.RemoveAccountTypeOrder{Name: "same-name"}}}}}}}
	orders := []*raftcmdpb.Order{nil, create, attempted, removed, add("first", ephemeral("replacement:{id}")), add("second", ephemeral("other:{id}"))}
	candidates := CollectEphemeralCandidates(orders)
	require.Len(t, candidates["first"], 3)
	for _, address := range []string{"initial:one", "attempted:one", "replacement:one"} {
		require.NotNil(t, FindMatchingType(address, candidates["first"]), address)
	}
	require.Nil(t, FindMatchingType("normal:one", candidates["first"]))
	require.Nil(t, FindMatchingType("other:one", candidates["first"]))
	require.NotNil(t, FindMatchingType("other:one", candidates["second"]))
	var streamed map[string][]CompiledType
	for _, order := range orders {
		streamed = AppendEphemeralCandidates(streamed, order)
	}
	require.Equal(t, candidates, streamed, "decoded audit orders and in-memory proposals select the same patterns")
	require.Len(t, create.GetLedgerScoped().GetCreateLedger().GetAccountTypes(), 2)
	require.Nil(t, CollectEphemeralCandidates([]*raftcmdpb.Order{nil, removed, add("first", &commonpb.AccountType{Name: "normal", Pattern: "normal:{id}"})}))
}

func TestEphemeralCandidateSelectionIgnoresEffectiveOverrides(t *testing.T) {
	t.Parallel()
	chart := CompileTypes(map[string]*commonpb.AccountType{
		"fallback":  {Name: "fallback", Pattern: "accounts:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL},
		"normal":    {Name: "normal", Pattern: "accounts:normal"},
		"transient": {Name: "transient", Pattern: "accounts:transient", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT},
		"ordinary":  {Name: "ordinary", Pattern: "ordinary:{id}"},
	})
	proposed := CompileTypes(map[string]*commonpb.AccountType{
		"future": {Name: "future", Pattern: "future:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL},
	})
	candidates := AppendEphemeralTypes(slices.Clip(proposed), chart)
	require.Len(t, candidates, 2)
	require.Equal(t, commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL, FindMatchingType("accounts:normal", chart).GetPersistence())
	require.Equal(t, commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT, FindMatchingType("accounts:transient", chart).GetPersistence())
	for _, address := range []string{"accounts:normal", "accounts:transient", "accounts:other", "future:one", "ordinary:one", "unrelated:one"} {
		want := address != "ordinary:one" && address != "unrelated:one"
		require.Equal(t, want, IsEphemeralCandidate(address, chart, proposed), address)
		require.Equal(t, want, FindMatchingType(address, candidates) != nil, address)
	}
	require.Len(t, proposed, 1, "selection must not change the proposed pattern list")
}

func TestOrdinaryChartNeedsNoCandidateAllocation(t *testing.T) {
	t.Parallel()
	chart := CompileTypes(map[string]*commonpb.AccountType{
		"normal":    {Name: "normal", Pattern: "normal:{id}"},
		"transient": {Name: "transient", Pattern: "transient:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT},
	})
	require.Nil(t, AppendEphemeralTypes(nil, chart))
	require.False(t, IsEphemeralCandidate("normal:one", chart, nil))
	require.False(t, IsEphemeralCandidate("transient:one", chart, nil))
	require.False(t, IsEphemeralCandidate("missing:one", nil, nil))
}
