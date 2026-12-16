package numscript

import (
	"context"
	"math/big"

	numscriptlib "github.com/formancehq/numscript"

	"github.com/formancehq/ledger/v3/internal/domain"
)

// MaxForceBalance is returned for all accounts when force mode is enabled.
// This effectively allows any amount to be sent from any account, bypassing
// balance checks in Numscript execution.
var MaxForceBalance = new(big.Int).Exp(big.NewInt(2), big.NewInt(256), nil)

//go:generate mockgen -write_source_comment=false -write_package_comment=false -source=store.go -destination=valuesource_generated_test.go -typed -package=numscript ValueSource
//go:generate mockgen -write_source_comment=false -write_package_comment=false -source=store.go -destination=numscriptmock/valuesource_generated.go -typed -package=numscriptmock ValueSource

// ValueSource is the minimal read surface the Numscript dependency resolver and
// the force-free execution path need: a per-(account, asset, color) balance and
// a per-(account, key) metadata value. It abstracts over where the values come
// from so the same numscript.Store adapter serves both:
//
//   - admission time: values read from a Pebble snapshot;
//   - FSM apply time: values read through the coverage-gated Scope, which never
//     touches Pebble (invariant #3) and only admits keys admission declared in
//     the preload set (invariant #9).
//
// Balance returns the (Input - Output) balance for (account, asset, color); the
// color selects the segregated volume bucket (empty color is its own bucket). A
// fresh account with no volume must return a zero balance, not an error.
// Metadata returns the verbatim stored value and whether it was present.
type ValueSource interface {
	Balance(account, asset, color string) (*big.Int, error)
	Metadata(account, key string) (value string, present bool, err error)
}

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
type Store struct {
	source ValueSource
	force  bool
}

// NewStore builds a numscript Store over a ValueSource. force=true returns
// unlimited balances (force mode); force=false reads real balances.
func NewStore(source ValueSource, force bool) *Store {
	return &Store{source: source, force: force}
}

func (s *Store) GetBalances(_ context.Context, query numscriptlib.BalanceQuery) (numscriptlib.Balances, error) {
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

func (s *Store) GetAccountsMetadata(_ context.Context, query numscriptlib.MetadataQuery) (numscriptlib.AccountsMetadata, error) {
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
