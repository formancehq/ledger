package indexbuilder

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// extractPurgedVolumes returns the set of (account, asset, color) volumes
// evicted from Pebble at commit by THIS log — the UNION of draining
// (PurgedVolumes) and pure ephemeral (EphemeralVolumes). The color dimension is
// carried so the key matches the (account, asset, color) tuple isExcluded looks
// up from each posting — dropping it would leave stale index rows for colored
// evictions and wrongly exclude uncolored postings sharing the (account, asset).
// Both categories end the cell's has-asset membership. Historical
// account-to-transaction mappings must survive either kind of eviction.
//
// Empty when the order that produced the log evicted nothing.
func extractPurgedVolumes(ledgerLog ledgerLogWithPurgedVolumes) map[domain.AccountAssetKey]struct{} {
	purged := ledgerLog.GetPurgedVolumes()
	ephemeral := ledgerLog.GetEphemeralVolumes()

	if len(purged) == 0 && len(ephemeral) == 0 {
		return nil
	}

	out := make(map[domain.AccountAssetKey]struct{}, len(purged)+len(ephemeral))
	for _, v := range purged {
		out[domain.AccountAssetKey{Account: v.GetAccount(), Asset: v.GetAsset(), Color: v.GetColor()}] = struct{}{}
	}
	for _, v := range ephemeral {
		out[domain.AccountAssetKey{Account: v.GetAccount(), Asset: v.GetAsset(), Color: v.GetColor()}] = struct{}{}
	}

	return out
}

// ledgerLogWithPurgedVolumes narrows what we need from commonpb.LedgerLog so
// tests can pass either a real proto or a fake. Covers the two on-log
// eviction lists (PurgedVolumes = draining, EphemeralVolumes = pure
// ephemeral). See LedgerLog proto docs for the disjoint-set invariant.
type ledgerLogWithPurgedVolumes interface {
	GetPurgedVolumes() []*commonpb.TouchedVolume
	GetEphemeralVolumes() []*commonpb.TouchedVolume
	GetPurgedAccounts() []string
}

// postingExclusions classifies the cells a log's postings touch. Both sets are
// keyed by the full account/asset/color cell; they are disjoint because the FSM
// assigns each cell one end-of-proposal outcome. A nil pointer means no cell is
// transient or evicted.
type postingExclusions struct {
	// transient cells are never written: they produce neither has-asset events
	// nor transaction address mappings.
	transient map[domain.AccountAssetKey]struct{}
	// evicted cells were purged when the proposal committed: has-asset records
	// them as no longer held, while address mappings keep their history.
	evicted        map[domain.AccountAssetKey]struct{}
	purgedAccounts map[string]struct{}
}

func (e *postingExclusions) isPurgedAccount(account string) bool {
	if e == nil {
		return false
	}
	_, ok := e.purgedAccounts[account]

	return ok
}

func newPostingExclusions(transient map[domain.AccountAssetKey]struct{}, log ledgerLogWithPurgedVolumes) *postingExclusions {
	purgedAccounts := make(map[string]struct{}, len(log.GetPurgedAccounts()))
	for _, account := range log.GetPurgedAccounts() {
		purgedAccounts[account] = struct{}{}
	}

	return &postingExclusions{
		transient:      transient,
		evicted:        extractPurgedVolumes(log),
		purgedAccounts: purgedAccounts,
	}
}
