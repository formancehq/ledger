package check

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

func TestReplayAccountTypeSelectionPreservesTieOrder(t *testing.T) {
	t.Parallel()

	replay := newTestReplayStore(t)
	const ledger = "ledger"
	match := func() commonpb.AccountTypeReader {
		t.Helper()

		got, err := replay.matchAccountType(t.Context(), ledger, "a:x")
		require.NoError(t, err)

		return got
	}
	require.Nil(t, match(), "warm the absent-ledger hint")
	later := &commonpb.AccountType{Name: "z", Pattern: "a:{shop}"}
	earlier := &commonpb.AccountType{Name: "a", Pattern: "{region}:x"}
	require.NoError(t, replay.AddAccountType(ledger, later))
	require.NoError(t, replay.AddAccountType(ledger, earlier))
	require.Equal(t, "a", match().GetName(), "name order decides equal specificity")

	require.NoError(t, replay.RemoveAccountType(ledger, "a"))
	require.Equal(t, "z", match().GetName())
	require.NoError(t, replay.deleteLedgerData(ledger))
	require.Nil(t, match())
	require.NoError(t, replay.AddAccountType(ledger, earlier))
	require.Equal(t, "a", match().GetName(), "recreating a definition invalidates the empty-ledger hint")
}
