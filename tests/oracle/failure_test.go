//go:build antithesis

package oracle

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/tests/oracle/oracletest"
)

func requireFailure(t *testing.T, res ApplyResult, code string, facts map[string]string) {
	t.Helper()

	require.False(t, res.OK)
	require.Equal(t, code, commonpb.FailureDetailsCode(res.Details), res.Reason)
	require.Equal(t, facts, commonpb.FailureDetailsFacts(res.Details))
	require.Equal(t, reasonOf(res.Details), res.Reason)
}

func TestFailure_InsufficientFundsNamesTheCell(t *testing.T) {
	t.Parallel()

	g := mustApply(t, NewGlobalState(), oracletest.TxReq("world", "a:1", "USD", 5))
	requireFailure(t, g.Apply(bulkOf(oracletest.TxReq("a:1", "b:1", "USD", 7))), "INSUFFICIENT_FUNDS", map[string]string{
		"account": "a:1", "asset": "USD", "color": "", "amount": "7", "balance": "5",
	})
}

func TestFailure_ReferenceConflictNamesTheExistingTransaction(t *testing.T) {
	t.Parallel()

	g := mustApply(t, NewGlobalState(), oracletest.TxReqRefL("L", "r", "world", "a:1", "USD", 1))
	requireFailure(t, g.Apply(bulkOf(oracletest.TxReqRefL("L", "r", "world", "a:1", "USD", 1))), "TRANSACTION_REFERENCE_CONFLICT", map[string]string{
		"ledger": "L", "reference": "r", "existingTransactionId": "1",
	})
}

func TestFailure_TransientOffendersAreListedAcrossTheBulk(t *testing.T) {
	t.Parallel()

	g := mustApply(t, NewGlobalState(), oracletest.AddTypeReqP("t", transient))
	res := g.Apply(bulkOf(
		oracletest.TxReqColoredL("L", "world", "t:2", "USD", "B", 1),
		oracletest.TxReq("world", "t:1", "USD", 1),
		oracletest.TxReq("world", "t:2", "EUR", 1),
	))
	requireFailure(t, res, "TRANSIENT_ACCOUNT_NON_ZERO", map[string]string{"accounts": "t:1/USD, t:2/EUR, t:2/USD/B"})
}

func TestFailure_ScriptMissingFunds(t *testing.T) {
	t.Parallel()

	res := NewGlobalState().Apply(bulkOf(scriptReq("L", `send [USD 3] (
	source = @a:1
	destination = @b:1
)`, nil, false)))
	requireFailure(t, res, "NUMSCRIPT_INSUFFICIENT_FUNDS", map[string]string{"asset": "USD", "amount": "3", "balance": "0"})
}

func TestFailure_ScriptMissingVariable(t *testing.T) {
	t.Parallel()

	res := NewGlobalState().Apply(bulkOf(scriptReq("L", `vars {
	account $dst
}
send [USD 1] (
	source = @world
	destination = $dst
)`, nil, false)))
	requireFailure(t, res, "NUMSCRIPT_MISSING_VARIABLE", map[string]string{"name": "dst"})
}
