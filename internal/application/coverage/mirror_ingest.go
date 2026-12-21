// Package coverage declares application-level preload keys shared by proposal producers.
package coverage

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/plan"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// AddVolumeNeed declares a volume and the account incarnation touched by a
// posting. Color is part of the volume key.
func AddVolumeNeed(p *plan.Coverage, ledgerName, account, asset, color string) {
	AddVolumeKey(p, domain.NewVolumeKey(ledgerName, account, asset, color))
}

// AddVolumeKey declares the projected volume and its account incarnation.
func AddVolumeKey(p *plan.Coverage, key domain.VolumeKey) {
	p.Add(dal.SubAttrVolume, key.Bytes())
	p.Add(dal.SubAttrAccountIncarnation, key.AccountKey.Bytes())
}

// AddPostingNeeds declares both volume cells and account incarnations.
func AddPostingNeeds(p *plan.Coverage, ledger string, postings []*commonpb.Posting) {
	for _, posting := range postings {
		debit, credit := domain.ProjectPostingKeys(ledger, posting.GetSource(), posting.GetDestination(), posting.GetAsset(), posting.GetColor(), nil)
		AddVolumeKey(p, debit)
		AddVolumeKey(p, credit)
	}
}

// AddAccountMetadataNeed declares a metadata row and the account incarnation.
// Deletions need the metadata key too:
// the FSM uses it to create a cache tombstone.
func AddAccountMetadataNeed(p *plan.Coverage, ledgerName, account, key string) {
	p.Add(dal.SubAttrMetadata, domain.MetadataKey{
		AccountKey: domain.AccountKey{LedgerName: ledgerName, Account: account},
		Key:        key,
	}.Bytes())
	p.Add(dal.SubAttrAccountIncarnation, (domain.AccountKey{LedgerName: ledgerName, Account: account}).Bytes())
}

// AddTransactionTargetNeed declares the state read for a transaction target.
func AddTransactionTargetNeed(p *plan.Coverage, ledgerName string, txID uint64) {
	p.Add(dal.SubAttrTransaction, domain.TransactionKey{LedgerName: ledgerName, ID: txID}.Bytes())
}

// AddMirrorIngestNeeds declares the payload-specific reads of a MirrorIngest
// order. Both public admission and the mirror worker add their own wrapper
// needs (ledger and boundary) before calling this function.
func AddMirrorIngestNeeds(p *plan.Coverage, ledgerName string, mi *raftcmdpb.MirrorIngestOrder) {
	var postings []*commonpb.Posting
	if ct := mi.GetEntry().GetCreatedTransaction(); ct != nil {
		postings = ct.GetPostings()
	} else if rt := mi.GetEntry().GetRevertedTransaction(); rt != nil {
		postings = rt.GetReversePostings()
	}
	for _, posting := range postings {
		AddVolumeNeed(p, ledgerName, posting.GetSource(), posting.GetAsset(), posting.GetColor())
		AddVolumeNeed(p, ledgerName, posting.GetDestination(), posting.GetAsset(), posting.GetColor())
	}

	if ct := mi.GetEntry().GetCreatedTransaction(); ct != nil {
		for account, metadata := range ct.GetAccountMetadata() {
			for key := range metadata.GetValues() {
				AddAccountMetadataNeed(p, ledgerName, account, key)
			}
		}
	}

	if saved := mi.GetEntry().GetSavedMetadata(); saved != nil {
		switch target := saved.GetTarget().GetTarget().(type) {
		case *commonpb.Target_Account:
			for key := range saved.GetMetadata() {
				AddAccountMetadataNeed(p, ledgerName, target.Account.GetAddr(), key)
			}
		case *commonpb.Target_TransactionId:
			AddTransactionTargetNeed(p, ledgerName, target.TransactionId)
		}
	}

	if deleted := mi.GetEntry().GetDeletedMetadata(); deleted != nil {
		switch target := deleted.GetTarget().GetTarget().(type) {
		case *commonpb.Target_Account:
			AddAccountMetadataNeed(p, ledgerName, target.Account.GetAddr(), deleted.GetKey())
		case *commonpb.Target_TransactionId:
			AddTransactionTargetNeed(p, ledgerName, target.TransactionId)
		}
	}

	if reverted := mi.GetEntry().GetRevertedTransaction(); reverted != nil {
		AddTransactionTargetNeed(p, ledgerName, reverted.GetRevertedTransactionId())
	}
}
