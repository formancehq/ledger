package domain

import "github.com/formancehq/ledger/v3/internal/proto/commonpb"

// VisitAccountWrites calls visit for each account a ledger log payload writes,
// with the effective date of that write. Writes made by a created or reverted
// transaction take effect at the transaction's timestamp; every other account
// write takes effect at date. An account may be visited more than once.
func VisitAccountWrites(data *commonpb.LedgerLogPayload, date *commonpb.Timestamp, visit func(account string, at *commonpb.Timestamp)) {
	if created := data.GetCreatedTransaction(); created != nil {
		at := created.GetTransaction().GetTimestamp()
		for _, posting := range created.GetTransaction().GetPostings() {
			visit(posting.GetSource(), at)
			visit(posting.GetDestination(), at)
		}
		for account, metadata := range created.GetAccountMetadata() {
			if len(metadata.GetValues()) > 0 {
				visit(account, at)
			}
		}
	}
	if updated := data.GetAccountMetadataUpdated(); updated != nil {
		for account, metadata := range updated.GetAccountMetadata() {
			if len(metadata.GetValues()) > 0 {
				visit(account, date)
			}
		}
	}
	if reverted := data.GetRevertedTransaction(); reverted != nil {
		at := reverted.GetRevertTransaction().GetTimestamp()
		for _, posting := range reverted.GetRevertTransaction().GetPostings() {
			visit(posting.GetSource(), at)
			visit(posting.GetDestination(), at)
		}
	}
	if saved := data.GetSavedMetadata(); saved != nil && len(saved.GetMetadata()) > 0 {
		if account := saved.GetTarget().GetAccount(); account != nil {
			visit(account.GetAddr(), date)
		}
	}
	if deleted := data.GetDeletedMetadata(); deleted != nil {
		if account := deleted.GetTarget().GetAccount(); account != nil {
			visit(account.GetAddr(), date)
		}
	}
}
