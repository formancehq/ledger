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
	var value string
	if found {
		value = string(domain.RevertTargetDigest(postings))
	}
	if err := ObservePreparationAttribute(&journal, attrcode.Transaction, key, value, found); err != nil {
		panic(err)
	}

	return journal.Reads()
}

// ObservePreparationAttribute records or verifies an attribute value in a fixture.
func ObservePreparationAttribute(journal *domain.PreparationReadJournal, code byte, key domain.AttributeKey, value string, present bool) domain.Describable {
	read, failure := journal.Begin(code, key)
	if failure != nil {
		return failure
	}

	return read.Observe(value, present)
}
