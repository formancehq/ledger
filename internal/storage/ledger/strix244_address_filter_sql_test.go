//go:build it

package ledger_test

import (
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
	"github.com/formancehq/go-libs/v5/pkg/query"
	"github.com/formancehq/go-libs/v5/pkg/types/metadata"
	"github.com/formancehq/go-libs/v5/pkg/types/pointer"
	"github.com/formancehq/go-libs/v5/pkg/types/time"

	ledger "github.com/formancehq/ledger/internal"
	"github.com/formancehq/ledger/internal/storage/common"
)

// STRIX-244 (c96581b4-84f2-40a4-b995-5afdae2138b9) — address filter / SQL
// placeholder confusion at the storage trust boundary.
//
// Broken invariant being asserted (SECURE behavior):
//
//	An accounts-list query built from a user-supplied address filter must only
//	return accounts whose address equals (or partially matches) the supplied
//	literal value, and the filter VALUE must never change the structure of the
//	SQL statement.
//
// Reachable path on base fd0d081ea8da9b9ef92965f7663f5a1fc64d2100:
//
//	internal/storage/ledger/utils.go         filterAccountAddress: builds
//	                                         `address = '<escaped>'` as raw SQL
//	                                         text, no bound argument.
//	internal/storage/ledger/resource_accounts.go ResolveFilter: returns that
//	                                         predicate with an empty args slice.
//	internal/storage/common/resource.go      buildFilteredDataset: hands the
//	                                         assembled WHERE text plus other
//	                                         clauses' args to bun Where().
//	bun (schema/querygen.go, QueryGen.append) re-parses the FULL text for `?`
//	and `?N` placeholders WITHOUT tracking string literals, so a `?0` inside
//	the quoted address literal is treated as a numbered placeholder and bound
//	to a later clause's argument (the metadata match value).
//
// Test strategy: insert two synthetic accounts, filter on a nonexistent
// address containing the `?0` sequence combined with a metadata match whose
// value is attacker-chosen, and assert ONLY accounts whose address equals the
// literal (`nosuch...?0` — i.e. zero accounts) come back. On the vulnerable
// base this fails when the value modifies the predicate and extra accounts
// leak. A benign control case (plain exact match) shows the normal result.
func TestStrix244AddressFilterPlaceholderConfusion(t *testing.T) {
	t.Parallel()
	ctx := logging.TestingContext()
	store := newLedgerStore(t)

	// Synthetic dataset: two accounts, distinguishable metadata.
	now := time.Now()
	tx := ledger.NewTransaction().
		WithPostings(
			ledger.NewPosting("world", "strix244:alpha", "USD", big.NewInt(100)),
			ledger.NewPosting("world", "strix244:bravo", "EUR", big.NewInt(100)),
		).
		WithTimestamp(now).
		WithInsertedAt(now)
	require.NoError(t, commitTransactionAndUpsertAccounts(ctx, store, pointer.For(tx)))

	require.NoError(t, store.UpdateAccountsMetadata(ctx, map[string]metadata.Metadata{
		"strix244:alpha": {"stage": "aaa"},
		"strix244:bravo": {"stage": "bbb"},
		"strix244:tango": {"marker": "decoy-victim-marker"},
	}, now))

	// Seed a third account that has no `stage` metadata and matches none of
	// the filters below. It widens the row set that a broken filter could
	// return; no scenario expects it in the results.
	tx2 := ledger.NewTransaction().
		WithPostings(ledger.NewPosting("world", "strix244:tango", "USD", big.NewInt(100))).
		WithTimestamp(now).
		WithInsertedAt(now)
	require.NoError(t, commitTransactionAndUpsertAccounts(ctx, store, pointer.For(tx2)))

	listAccounts := func(builder query.Builder) ([]string, error) {
		page, err := store.Accounts().Paginate(ctx, common.InitialPaginatedQuery[any]{
			PageSize: uint64(100),
			Options: common.ResourceQuery[any]{
				Builder: builder,
			},
		})
		if err != nil {
			return nil, err
		}
		addrs := make([]string, 0, len(page.Data))
		for _, acc := range page.Data {
			addrs = append(addrs, acc.Address)
		}
		return addrs, nil
	}

	// Benign control: plain exact address match behaves normally.
	t.Run("control exact address match", func(t *testing.T) {
		addrs, err := listAccounts(query.Match("address", "strix244:alpha"))
		require.NoError(t, err)
		require.Equal(t, []string{"strix244:alpha"}, addrs)
	})

	// Attack scenario mirroring the finding: the address value carries a `?0`
	// sequence (potential bun numbered placeholder) and the ANDed metadata
	// match supplies the value that bun would splice at that position.
	// SECURE contract: address literal is `nosuch:xx?0`; no account holds it,
	// so whatever the metadata value, the result MUST be empty and the query
	// MUST succeed without reinterpretation.
	payloads := map[string]string{
		// value designed so spliced text attempts a tautology
		"or_tautology": `xx' or 'a'='a`,
		// value shifting operator precedence once spliced in
		"break_conjunct": `1' or 1=1 --`,
		// innocuous value: even a benign splice must not change the row set
		"inert_splice": "bbb",
	}
	for name, payload := range payloads {
		payload := payload
		t.Run("placeholder_steal/"+name, func(t *testing.T) {
			t.Parallel()
			builder := query.And(
				query.Match("address", "nosuch:"+name+"?0"),
				query.Match("metadata[stage]", payload),
			)
			addrs, err := listAccounts(builder)
			require.NoError(t, err,
				"address filter value must never change the structure of the SQL statement")
			require.Equal(t, []string{},
				addrs,
				"broken invariant: address filter '%s' must only return accounts whose address equals the literal value, got %v",
				"nosuch:"+name+"?0", addrs)
		})
	}
}
