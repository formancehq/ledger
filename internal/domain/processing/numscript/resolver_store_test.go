package numscript

import (
	"context"
	"math/big"

	numscriptlib "github.com/formancehq/numscript"

	"github.com/formancehq/ledger/v3/internal/domain"
)

// Store adapts a ValueSource to the numscript library's Store interface. The
// upstream dependency resolver calls GetBalances / GetAccountsMetadata with
// batched, slice-shaped queries; this translates each row through the
// ValueSource.
//
// Color IS modelled by Ledger volumes: the query's Color selects a segregated
// (account, asset, color) bucket and is threaded into the lookup, then echoed
// back on the returned row so the resolver's key matching lines up. Scope is
// NOT modelled (a distinct Numscript concept) — a scope-qualified query is
// rejected outright. Account metadata has no color dimension, only scope (also
// rejected).
//
// When force is set, GetBalances short-circuits to MaxForceBalance for every
// queried (account, asset, color), bypassing balance checks — this mirrors the
// transaction's force flag on the execution path.
type resolverStore struct {
	source ValueSource
	force  bool
}

// NewStore builds a numscript Store over a ValueSource. force=true returns
// unlimited balances (force mode); force=false reads real balances.
func newResolverStore(source ValueSource, force bool) *resolverStore {
	return &resolverStore{source: source, force: force}
}

func (s *resolverStore) GetBalances(_ context.Context, query numscriptlib.BalanceQuery) (numscriptlib.Balances, error) {
	out := make(numscriptlib.Balances, 0, len(query))
	for _, item := range query {
		// Color IS a volume dimension: the query's Color resolves its own
		// segregated (account, asset, color) bucket, threaded into the lookup
		// below. Scope is NOT modelled — a scope view of (account, asset) would
		// collapse onto the single volume and let one script spend the same funds
		// once per scope (EN-1406 P1-2), so reject a scope-qualified query outright.
		if item.Scope != "" {
			return nil, domain.ErrScopedBalanceUnsupported
		}

		var balance *big.Int
		if s.force {
			balance = new(big.Int).Set(MaxForceBalance)
		} else {
			b, err := s.source.Balance(item.Account, item.Asset, item.Color)
			if err != nil {
				return nil, err
			}

			if b == nil {
				b = new(big.Int)
			}

			balance = b
		}

		out = append(out, numscriptlib.BalanceRow{
			Account: item.Account,
			Asset:   item.Asset,
			Color:   item.Color,
			Scope:   item.Scope,
			Amount:  balance,
		})
	}

	return out, nil
}

func (s *resolverStore) GetAccountsMetadata(_ context.Context, query numscriptlib.MetadataQuery) (numscriptlib.AccountsMetadata, error) {
	var out numscriptlib.AccountsMetadata
	for _, item := range query {
		// Ledger account metadata is keyed by (ledger, account, key) with no scope
		// dimension (and no color dimension), so a scope-qualified metadata read
		// would collapse to the same entry as the unscoped one — reject it, the
		// same reason scope-qualified balances are rejected (EN-1406 P1-2).
		if item.Scope != "" {
			return nil, domain.ErrScopedBalanceUnsupported
		}

		for _, key := range item.Keys {
			value, present, err := s.source.Metadata(item.Account, key)
			if err != nil {
				return nil, err
			}

			if !present {
				continue
			}

			out = append(out, numscriptlib.AccountMetadataRow{
				Account: item.Account,
				Scope:   item.Scope,
				Key:     key,
				Value:   value,
			})
		}
	}

	return out, nil
}
