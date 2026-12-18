package numscript

import (
	"context"
	"errors"
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	numscriptlib "github.com/formancehq/numscript"

	"github.com/formancehq/ledger/v3/internal/domain"
)

// TestStore_ServesColoredBalanceQuery pins that color IS a volume dimension: a
// color-qualified balance query resolves the segregated (account, asset, color)
// bucket and echoes the color back on the row.
func TestStore_ServesColoredBalanceQuery(t *testing.T) {
	t.Parallel()

	store := newResolverStore(newFakeSource().withColoredBalance("acc", "COIN", "RED", 100).build(t), false)

	balances, err := store.GetBalances(context.Background(), numscriptlib.BalanceQuery{
		{Account: "acc", Asset: "COIN", Color: "RED"},
	})
	require.NoError(t, err)
	require.Len(t, balances, 1)
	require.Equal(t, "RED", balances[0].Color)
	require.Equal(t, "100", balances[0].Amount.String())
}

// TestStore_RejectsScopedBalanceQuery pins that scope is NOT modelled: a
// scope-qualified balance query is rejected (serving each scope the full balance
// lets one script spend the same funds once per scope — double-spend).
func TestStore_RejectsScopedBalanceQuery(t *testing.T) {
	t.Parallel()

	store := newResolverStore(newFakeSource().withBalance("acc", "COIN", 100).build(t), false)

	_, err := store.GetBalances(context.Background(), numscriptlib.BalanceQuery{
		{Account: "acc", Asset: "COIN", Scope: "reserve"},
	})
	require.ErrorIs(t, err, domain.ErrScopedBalanceUnsupported)
}

// TestStore_ServesColoredBalanceInForceMode pins that a colored query in force
// mode returns MaxForceBalance (no rejection — force works for any color).
func TestStore_ServesColoredBalanceInForceMode(t *testing.T) {
	t.Parallel()

	store := newResolverStore(newFakeSource().build(t), true)

	balances, err := store.GetBalances(context.Background(), numscriptlib.BalanceQuery{
		{Account: "acc", Asset: "COIN", Color: "RED"},
	})
	require.NoError(t, err)
	require.Len(t, balances, 1)
	require.Equal(t, "RED", balances[0].Color)
	require.Equal(t, MaxForceBalance.String(), balances[0].Amount.String())
}

// TestStore_RejectsScopedMetadataQuery pins the scope rejection for account
// metadata reads (metadata has no color dimension, only scope — still
// unsupported).
func TestStore_RejectsScopedMetadataQuery(t *testing.T) {
	t.Parallel()

	store := newResolverStore(newFakeSource().withMetadata("acc", "k", "v").build(t), false)

	_, err := store.GetAccountsMetadata(context.Background(), numscriptlib.MetadataQuery{
		{Account: "acc", Scope: "s", Keys: []string{"k"}},
	})
	require.ErrorIs(t, err, domain.ErrScopedBalanceUnsupported)
}

// TestStore_AllowsUncoloredQueries confirms the common (uncolored, unscoped)
// path still works.
func TestStore_AllowsUncoloredQueries(t *testing.T) {
	t.Parallel()

	store := newResolverStore(newFakeSource().withBalance("acc", "COIN", 100).withMetadata("acc", "k", "v").build(t), false)

	balances, err := store.GetBalances(context.Background(), numscriptlib.BalanceQuery{
		{Account: "acc", Asset: "COIN"},
	})
	require.NoError(t, err)
	require.Len(t, balances, 1)
	require.Equal(t, "100", balances[0].Amount.String())

	metas, err := store.GetAccountsMetadata(context.Background(), numscriptlib.MetadataQuery{
		{Account: "acc", Keys: []string{"k"}},
	})
	require.NoError(t, err)
	require.Len(t, metas, 1)
	require.Equal(t, "v", metas[0].Value)
}

// TestStore_ScopedRejectionIsValidationError confirms the rejection is a
// validation-kind business error (non-retryable), so admission/FSM surface it as
// a client error rather than an internal one.
func TestStore_ScopedRejectionIsValidationError(t *testing.T) {
	t.Parallel()

	var d domain.SerializableError
	require.True(t, errors.As(domain.ErrScopedBalanceUnsupported, &d))
	require.Equal(t, domain.ErrReasonValidation, d.Reason())
}

func TestPreparationReads_BindsMetadataRecordBoundaries(t *testing.T) {
	t.Parallel()
	a := &domain.PreparationReadJournal{}
	b := &domain.PreparationReadJournal{}
	first := newResolverStore(WithPreparationReads(newFakeSource().withMetadata("acct", "k1", "v\nacct:k2=w").build(t), "ledger", a), false)
	second := newResolverStore(WithPreparationReads(newFakeSource().withMetadata("acct", "k1", "v").withMetadata("acct", "k2", "w").build(t), "ledger", b), false)
	query := numscriptlib.MetadataQuery{{Account: "acct", Keys: []string{"k1", "k2"}}}
	_, err := first.GetAccountsMetadata(t.Context(), query)
	require.NoError(t, err)
	_, err = second.GetAccountsMetadata(t.Context(), query)
	require.NoError(t, err)
	require.NotEqual(t, a.Reads(), b.Reads())
}

func TestPreparationReads_TracksFailedLookups(t *testing.T) {
	t.Parallel()

	balances := numscriptlib.BalanceQuery{{Account: "acc", Asset: "COIN"}}
	metadata := numscriptlib.MetadataQuery{{Account: "acc", Keys: []string{"k"}}}
	cause := errors.New("unavailable")
	for _, tc := range []struct {
		name      string
		force     bool
		metadata  bool
		fails     bool
		attempted bool
	}{
		{name: "balance", attempted: true},
		{name: "forced balance", force: true},
		{name: "metadata with force", force: true, metadata: true, attempted: true},
		{name: "failed balance", fails: true, attempted: true},
		{name: "failed metadata", metadata: true, fails: true, attempted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			source := NewMockValueSource(gomock.NewController(t))
			journal := &domain.PreparationReadJournal{}
			values := &preparationValueSource{source: source, ledger: "ledger", journal: journal}
			store := newResolverStore(values, tc.force)
			var wantErr error
			if tc.fails {
				wantErr = cause
			}

			var err error
			switch {
			case tc.metadata:
				source.EXPECT().Metadata("acc", "k").Return("v", true, wantErr)
				_, err = store.GetAccountsMetadata(t.Context(), metadata)
			case tc.force:
				_, err = store.GetBalances(t.Context(), balances)
			default:
				source.EXPECT().Balance("acc", "COIN", "").Return(big.NewInt(100), wantErr)
				_, err = store.GetBalances(t.Context(), balances)
			}
			require.ErrorIs(t, err, wantErr)
			require.ErrorIs(t, values.readError, wantErr)
			if tc.fails || !tc.attempted {
				require.Empty(t, journal.Reads())
			} else {
				require.Len(t, journal.Reads(), 1)
			}
		})
	}
}
