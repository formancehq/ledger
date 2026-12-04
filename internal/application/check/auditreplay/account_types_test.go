package auditreplay

import (
	"testing"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func TestAuditReplayStoresAccountTypesOutsideLedgerShell(t *testing.T) {
	t.Parallel()

	config := DefaultConfig()
	config.RotationInterval = 2
	replayer, err := New(t.Context(), logging.Testing(), "test", config)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, replayer.Close()) })

	const ledger = "ledger"
	created := createLedgerOrder(ledger)
	created.GetLedgerScoped().GetCreateLedger().AccountTypes = map[string]*commonpb.AccountType{
		"users": {Name: "order-owned", Pattern: "users:{id}"},
	}
	apply := func(operation *raftcmdpb.LedgerApplyOrder) *raftcmdpb.Order {
		return &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger: ledger, Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: operation},
		}}}
	}
	add := func(name, pattern string) *raftcmdpb.Order {
		return apply(&raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_AddAccountType{
			AddAccountType: &raftcmdpb.AddAccountTypeOrder{AccountType: &commonpb.AccountType{Name: name, Pattern: pattern}},
		}})
	}
	remove := func(name string) *raftcmdpb.Order {
		return apply(&raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_RemoveAccountType{
			RemoveAccountType: &raftcmdpb.RemoveAccountTypeOrder{Name: name},
		}})
	}
	logs, err := replayer.Replay(&commonpb.Timestamp{Data: 1}, []*raftcmdpb.Order{created, add("banks", "banks:{id}")})
	require.NoError(t, err)
	require.Equal(t, "users", logs[0].GetPayload().GetCreateLedger().GetAccountTypes()["users"].GetName())
	require.Equal(t, "order-owned", created.GetLedgerScoped().GetCreateLedger().GetAccountTypes()["users"].GetName())

	// Rejection must discard that proposal's removal.
	_, err = replayer.Replay(&commonpb.Timestamp{Data: 2}, []*raftcmdpb.Order{remove("users"), add("", "invalid")})
	require.Error(t, err)
	_, err = replayer.Replay(&commonpb.Timestamp{Data: 3}, []*raftcmdpb.Order{add("users", "customers:{id}")})
	var duplicate *domain.ErrAccountTypeAlreadyExists
	require.ErrorAs(t, err, &duplicate)
	_, err = replayer.Replay(&commonpb.Timestamp{Data: 3}, []*raftcmdpb.Order{add("other", "banks:{account}")})
	var conflict *domain.ErrAccountTypeConflict
	require.ErrorAs(t, err, &conflict)
	require.Equal(t, "banks", conflict.ExistingName, "conflict resolved from the committed scratch index")

	// A later order in the same proposal sees the accepted removal.
	_, err = replayer.Replay(&commonpb.Timestamp{Data: 4}, []*raftcmdpb.Order{remove("users"), add("users", "customers:{id}")})
	require.NoError(t, err)
	result, err := replayer.Finish(t.Context())
	require.NoError(t, err)
	defer func() { require.NoError(t, result.Close()) }()
	shell, err := attributes.New().Ledger.Get(result.Reader(), []byte(ledger))
	require.NoError(t, err)
	require.Equal(t, ledger, shell.GetName())
	require.Empty(t, shell.GetAccountTypes(), "replay shell must not grow with policy")
	rules := make(map[string]string)
	require.NoError(t, VisitAccountTypes(t.Context(), result.Reader(), ledger, func(name string, definition *commonpb.AccountType) {
		rules[name] = definition.GetPattern()
	}))
	require.Equal(t, map[string]string{"banks": "banks:{id}", "users": "customers:{id}"}, rules)
}
