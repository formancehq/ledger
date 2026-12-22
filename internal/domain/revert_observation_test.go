package domain

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain/attrcode"
)

func TestRevertObservationsDistinguishAbsentAndPresent(t *testing.T) {
	t.Parallel()

	key := TransactionKey{LedgerName: "ledger", ID: 1}
	var absent, present PreparationReadJournal
	absentRead, err := absent.Begin(attrcode.Transaction, key)
	require.NoError(t, err)
	require.NoError(t, absentRead.Observe("", false))
	presentRead, err := present.Begin(attrcode.Transaction, key)
	require.NoError(t, err)
	require.NoError(t, presentRead.Observe("", true))
	require.NotEqual(t, absent.Reads(), present.Reads())
}
