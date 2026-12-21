package state

import (
	"sort"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func isNewVolumeUpdate(u attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]) bool {
	return !u.Old.IsDefined()
}

type volumeSetKey struct {
	Ledger  string
	Account string
	Asset   string
	Color   string
}

// makeNewVolumeKeySet builds the set of (ledger, account, asset, color) tuples
// that were newly created AND survived past commit — persistent-new volumes.
// Consumed by buildTouchedByLog.
func makeNewVolumeKeySet(updates []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]) map[volumeSetKey]struct{} {
	set := make(map[volumeSetKey]struct{})

	for i := range updates {
		if !isNewVolumeUpdate(updates[i]) {
			continue
		}

		set[volumeSetKey{
			Ledger:  updates[i].Key.LedgerName,
			Account: updates[i].Key.Account,
			Asset:   updates[i].Key.Asset,
			Color:   updates[i].Key.Color,
		}] = struct{}{}
	}

	return set
}

// buildTouchedByLog produces, for each order index, the deduplicated list of
// (account, asset, color) tuples the order touched that fall in the given set.
// Indexed by order_index; entries for orders with no matching keys are nil.
// Tuples within an entry are sorted (by account, asset, then color) so the log
// payload is deterministic across nodes and runs.
//
// The color dimension preserves separate cells within an account and asset.
func buildTouchedByLog(perOrderVolumeKeys [][]domain.VolumeKey, set map[volumeSetKey]struct{}) [][]*commonpb.TouchedVolume {
	if len(perOrderVolumeKeys) == 0 || len(set) == 0 {
		return nil
	}

	type accAssetColor struct{ Account, Asset, Color string }

	out := make([][]*commonpb.TouchedVolume, len(perOrderVolumeKeys))
	for i, keys := range perOrderVolumeKeys {
		if len(keys) == 0 {
			continue
		}

		seen := make(map[accAssetColor]struct{}, len(keys))
		for _, k := range keys {
			if _, ok := set[volumeSetKey{Ledger: k.LedgerName, Account: k.Account, Asset: k.Asset, Color: k.Color}]; !ok {
				continue
			}
			seen[accAssetColor{Account: k.Account, Asset: k.Asset, Color: k.Color}] = struct{}{}
		}

		if len(seen) == 0 {
			continue
		}

		ordered := make([]accAssetColor, 0, len(seen))
		for k := range seen {
			ordered = append(ordered, k)
		}
		sort.Slice(ordered, func(a, b int) bool {
			if ordered[a].Account != ordered[b].Account {
				return ordered[a].Account < ordered[b].Account
			}
			if ordered[a].Asset != ordered[b].Asset {
				return ordered[a].Asset < ordered[b].Asset
			}

			return ordered[a].Color < ordered[b].Color
		})

		vols := make([]*commonpb.TouchedVolume, len(ordered))
		for j, k := range ordered {
			vols[j] = &commonpb.TouchedVolume{Account: k.Account, Asset: k.Asset, Color: k.Color}
		}
		out[i] = vols
	}

	return out
}
