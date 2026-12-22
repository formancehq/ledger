package domain

import "github.com/formancehq/ledger/v3/internal/pkg/bitset"

// IsTransactionReverted reads the target's bit from the ledger's reversion
// projection. A ledger with no reversion bitset has no reverted transactions.
func IsTransactionReverted(key TransactionKey, reversions *bitset.Bitset) bool {
	return reversions != nil && reversions.Test(key.ID)
}
