package numscript

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"

	numscriptlib "github.com/formancehq/numscript"

	"github.com/formancehq/ledger/v3/internal/domain"
)

// TestStore_ServesColoredBalanceQuery pins that color IS a volume dimension: a
// color-qualified balance query resolves the segregated (account, asset, color)
// bucket and echoes the color back on the row.
func TestStore_ServesColoredBalanceQuery(t *testing.T) {
	t.Parallel()

	store := NewStore(newFakeSource().withColoredBalance("acc", "COIN", "RED", 100).build(t), false)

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

	store := NewStore(newFakeSource().withBalance("acc", "COIN", 100).build(t), false)

	_, err := store.GetBalances(context.Background(), numscriptlib.BalanceQuery{
		{Account: "acc", Asset: "COIN", Scope: "reserve"},
	})
	require.ErrorIs(t, err, domain.ErrScopedBalanceUnsupported)
}

// TestStore_ServesColoredBalanceInForceMode pins that a colored query in force
// mode returns MaxForceBalance (no rejection — force works for any color).
func TestStore_ServesColoredBalanceInForceMode(t *testing.T) {
	t.Parallel()

	store := NewStore(newFakeSource().build(t), true)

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

	store := NewStore(newFakeSource().withMetadata("acc", "k", "v").build(t), false)

	_, err := store.GetAccountsMetadata(context.Background(), numscriptlib.MetadataQuery{
		{Account: "acc", Scope: "s", Keys: []string{"k"}},
	})
	require.ErrorIs(t, err, domain.ErrScopedBalanceUnsupported)
}

// TestStore_AllowsUncoloredQueries confirms the common (uncolored, unscoped)
// path still works.
func TestStore_AllowsUncoloredQueries(t *testing.T) {
	t.Parallel()

	store := NewStore(newFakeSource().withBalance("acc", "COIN", 100).withMetadata("acc", "k", "v").build(t), false)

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

// TestRecordingStore_HashInjectiveOverAmbiguousMetadata pins that the
// stale-inputs digest is injective even for attacker-controlled metadata values
// containing the former framing delimiters (`=` / `\n`). Under the old
// `key=value\n` text encoding, set A (one record whose value embeds the second
// record) and set B (two records) serialized to the identical byte stream and
// hashed the same — letting a crafted value evade stale detection. The
// length-delimited encoding must hash them distinctly.
func TestRecordingStore_HashInjectiveOverAmbiguousMetadata(t *testing.T) {
	t.Parallel()

	a := &RecordingStore{
		balanceRecords:  map[string]string{},
		metadataRecords: map[string]string{"acct\x00\x00k1": "v\nacct\x00\x00k2=w"},
	}
	b := &RecordingStore{
		balanceRecords:  map[string]string{},
		metadataRecords: map[string]string{"acct\x00\x00k1": "v", "acct\x00\x00k2": "w"},
	}

	require.NotEqual(t, a.Hash(), b.Hash(),
		"distinct metadata record sets that collided under key=value framing must hash distinctly")
}

// stubStore is a minimal numscriptlib.Store implementation for RecordingStore
// tests. balErr/metaErr, when set, force the corresponding lookup to fail —
// used to prove a FAILED lookup still marks a read attempt.
type stubStore struct {
	balances numscriptlib.Balances
	balErr   error

	meta    numscriptlib.AccountsMetadata
	metaErr error
}

func (s *stubStore) GetBalances(context.Context, numscriptlib.BalanceQuery) (numscriptlib.Balances, error) {
	if s.balErr != nil {
		return nil, s.balErr
	}

	return s.balances, nil
}

func (s *stubStore) GetAccountsMetadata(context.Context, numscriptlib.MetadataQuery) (numscriptlib.AccountsMetadata, error) {
	if s.metaErr != nil {
		return nil, s.metaErr
	}

	return s.meta, nil
}

// TestRecordingStoreMutableReadAttempted pins that MutableReadAttempted
// reports whether the resolver delegated any balance/metadata lookup to the
// inner store, INCLUDING a lookup that failed and so recorded no value — the
// gap ReadNothing() cannot see, since it only reflects successfully recorded
// values.
func TestRecordingStoreMutableReadAttempted(t *testing.T) {
	t.Parallel()

	t.Run("no read", func(t *testing.T) {
		t.Parallel()

		rs := NewRecordingStore(&stubStore{}, false)
		require.False(t, rs.MutableReadAttempted())
		require.True(t, rs.ReadNothing())
	})

	t.Run("successful balance read", func(t *testing.T) {
		t.Parallel()

		rs := NewRecordingStore(&stubStore{
			balances: numscriptlib.Balances{{Account: "acc", Asset: "COIN", Amount: big.NewInt(100)}},
		}, false)

		_, err := rs.GetBalances(context.Background(), numscriptlib.BalanceQuery{{Account: "acc", Asset: "COIN"}})
		require.NoError(t, err)
		require.True(t, rs.MutableReadAttempted())
	})

	t.Run("forced balance read does not count", func(t *testing.T) {
		t.Parallel()

		// Under force the inner Store returns MaxForceBalance without consulting
		// the ValueSource, so a forced balance query reads no mutable state and
		// MUST NOT set the flag — otherwise a later deterministic failure would be
		// misclassified as state-dependent and forwarded into an indefinite
		// PRELOAD_UNAVAILABLE loop (EN-1557, store.go:169 finding). The stub still
		// returns a balance, proving the gate is on force, not on the row count.
		rs := NewRecordingStore(&stubStore{
			balances: numscriptlib.Balances{{Account: "acc", Asset: "COIN", Amount: big.NewInt(100)}},
		}, true)

		_, err := rs.GetBalances(context.Background(), numscriptlib.BalanceQuery{{Account: "acc", Asset: "COIN"}})
		require.NoError(t, err)
		require.False(t, rs.MutableReadAttempted(), "a forced balance query reads no state")
	})

	t.Run("forced metadata read still counts", func(t *testing.T) {
		t.Parallel()

		// force only nullifies balance reads; metadata still consults real state.
		rs := NewRecordingStore(&stubStore{
			meta: numscriptlib.AccountsMetadata{{Account: "acc", Key: "k", Value: "v"}},
		}, true)

		_, err := rs.GetAccountsMetadata(context.Background(), numscriptlib.MetadataQuery{{Account: "acc", Keys: []string{"k"}}})
		require.NoError(t, err)
		require.True(t, rs.MutableReadAttempted(), "metadata is read from real state even under force")
	})

	t.Run("failing balance read still counts", func(t *testing.T) {
		t.Parallel()

		balErr := errors.New("boom")
		rs := NewRecordingStore(&stubStore{balErr: balErr}, false)

		_, err := rs.GetBalances(context.Background(), numscriptlib.BalanceQuery{{Account: "acc", Asset: "COIN"}})
		require.ErrorIs(t, err, balErr)
		require.True(t, rs.MutableReadAttempted())
		require.True(t, rs.ReadNothing(), "a failed lookup records no value, so ReadNothing stays true")
	})

	t.Run("failing metadata read still counts", func(t *testing.T) {
		t.Parallel()

		metaErr := errors.New("boom")
		rs := NewRecordingStore(&stubStore{metaErr: metaErr}, false)

		_, err := rs.GetAccountsMetadata(context.Background(), numscriptlib.MetadataQuery{{Account: "acc", Keys: []string{"k"}}})
		require.ErrorIs(t, err, metaErr)
		require.True(t, rs.MutableReadAttempted())
	})
}

func TestRecordingStoreObservationsProposalCost(t *testing.T) {
	t.Parallel()
	build := func(count int) (int, int) {
		recording := NewRecordingStore(&stubStore{}, false)
		for i := range count {
			recording.metadataRecords[metadataRecordKey("config", "", fmt.Sprintf("key-%03d", i))] = "treasury"
		}
		observations := recording.Observations()
		bytes := 0
		for _, observation := range observations {
			bytes += observation.SizeVT()
		}

		return len(observations), bytes
	}
	oneCount, oneBytes := build(1)
	hundredCount, hundredBytes := build(100)
	require.Equal(t, 1, oneCount)
	require.Equal(t, 100, hundredCount)
	require.Equal(t, oneBytes*100, hundredBytes)
}

func BenchmarkRecordingStoreObservations(b *testing.B) {
	for _, count := range []int{1, 10, 100} {
		b.Run(fmt.Sprintf("inputs=%d", count), func(b *testing.B) {
			recording := NewRecordingStore(&stubStore{}, false)
			for i := range count {
				recording.metadataRecords[metadataRecordKey("config", "", fmt.Sprintf("key-%03d", i))] = "treasury"
			}
			b.ReportAllocs()
			for b.Loop() {
				_ = recording.Observations()
			}
		})
	}
}
