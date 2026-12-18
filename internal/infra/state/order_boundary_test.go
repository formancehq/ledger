package state

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

func TestAccountOrderBoundaryRejectsUnderflowBeforeClosure(t *testing.T) {
	t.Parallel()
	ws, _, key := orderLifecycleCostFixture(t, 0)
	ws.Reset(&commonpb.Timestamp{Data: 1})
	err := ws.accounts.adjustAccountIncarnationCounts(key.AccountKey, incarnationVolumeDelta{live: -2})
	require.ErrorIs(t, err, accounttype.ErrLiveCellCountUnderflow)
	require.Empty(t, ws.accounts.closedAccounts)
	row, err := ws.Derived.AccountIncarnations.Get(key.AccountKey)
	require.NoError(t, err)
	require.Equal(t, uint64(1), row.GetLiveVolumeCount())
	require.Equal(t, uint64(1), row.GetBirthSequence())
}
