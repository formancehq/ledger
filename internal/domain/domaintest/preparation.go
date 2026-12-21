// Package domaintest provides fixtures for tests of Ledger's domain contracts.
package domaintest

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/attrcode"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// RevertPreparationReads builds a journal for a test's observed revert target.
func RevertPreparationReads(key domain.TransactionKey, postings []*commonpb.Posting, found bool) [][]byte {
	var journal domain.PreparationReadJournal
	if err := journal.ObserveAttribute(attrcode.Transaction, key, string(domain.RevertTargetDigest(postings, found)), found); err != nil {
		panic(err)
	}

	return journal.Reads()
}
