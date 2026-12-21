package check

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	domainreplay "github.com/formancehq/ledger/v3/internal/domain/replay"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// The caller verifies PCVs before this reduction: they describe the successful
// order's state before its ephemeral cells and lifetime are closed.
func purgeEphemeralOrder(replay *replayStore, ledger string, data *commonpb.LedgerLogPayload, types map[string][]accounttype.CompiledType, collector domainreplay.ExclusionCollector) error {
	ephemeral := false
	for _, typ := range types[ledger] {
		if typ.Original.GetPersistence() == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
			ephemeral = true

			break
		}
	}
	if !ephemeral {
		return nil
	}
	postings := data.GetCreatedTransaction().GetTransaction().GetPostings()
	if reverted := data.GetRevertedTransaction(); reverted != nil {
		postings = reverted.GetRevertTransaction().GetPostings()
	}
	if err := domainreplay.SimulateEphemeralOrderPurge(ledger, postings, replay, types, collector); err != nil {
		return err
	}
	if err := replay.updateLiveVolumes(); err != nil {
		return err
	}
	touched := make(map[domain.AccountKey]struct{})
	recordPurgeTouchedAccounts(ledger, data, touched)
	for key := range touched {
		matched := accounttype.FindMatchingType(key.Account, types[ledger])
		if matched == nil || matched.GetPersistence() != commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
			continue
		}
		live, err := replay.hasLiveAccountVolume(key)
		if err != nil {
			return err
		}
		if !live {
			if err := replay.purgeAccount(key); err != nil {
				return err
			}
		}
	}

	return nil
}
