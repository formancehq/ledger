//go:build it

package ledger_test

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/uptrace/bun"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
)

// The set_effective_volumes trigger (migration 11) reads the latest earlier move of the same account
// and asset with `order by effective_date desc, seq desc limit 1`. Without an index that continues
// past effective_date into seq, Postgres sorts every earlier move of that account for each inserted
// posting, which makes a transaction quadratic in the number of postings it has on one account.
func TestMovesEffectiveVolumesLookupUsesIndex(t *testing.T) {
	<-defaultBunDB.Done()
	db := defaultBunDB.GetValue()
	ctx := logging.TestingContext()

	// Creating a ledger runs the bucket migrations, so the index is expected afterwards.
	newLedgerStore(t)

	var schemas []string
	err := db.NewRaw(`select schemaname from pg_indexes where indexname = 'moves_effective_volumes_lookup' order by schemaname`).Scan(ctx, &schemas)
	require.NoError(t, err)
	require.NotEmpty(t, schemas, "moves_effective_volumes_lookup is missing from the moves table")
	schema := schemas[0]

	err = db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		if _, err := tx.ExecContext(ctx, `set local enable_seqscan = off`); err != nil {
			return err
		}

		// Equality on ledger, accounts_address and asset, then the ordering columns: the planner
		// must be able to serve the trigger's read from this index alone.
		var plan []string
		if err := tx.NewRaw(`explain select 1 from "`+schema+`".moves
			where ledger = 'test'
				and accounts_address = 'account'
				and asset = 'USD/2'
				and (effective_date < now() or (effective_date = now() and seq < 1))
			order by effective_date desc, seq desc
			limit 1`).Scan(ctx, &plan); err != nil {
			return err
		}

		require.Contains(t, strings.Join(plan, "\n"), "moves_effective_volumes_lookup")
		return nil
	})
	require.NoError(t, err)
}
