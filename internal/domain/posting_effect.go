package domain

import (
	"github.com/holiman/uint256"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// PostingEffect describes one posting before any volume read. The debit
// increases cumulative output and the credit increases cumulative input.
// Both legs remain distinct even when they touch the same volume key.
type PostingEffect struct {
	Debit  VolumeKey
	Credit VolumeKey
	Amount uint256.Int
}

type assetPrecision struct {
	base      string
	precision uint8
}

// AssetPrecisionCache reuses parsed asset identifiers within an apply batch.
// Passing a nil cache to ProjectPosting parses the asset directly.
type AssetPrecisionCache map[string]assetPrecision

// ProjectPosting derives both volume keys and copies the posting amount.
func ProjectPosting(ledger string, posting *commonpb.Posting, cache AssetPrecisionCache) PostingEffect {
	asset := posting.GetAsset()
	parsed, ok := cache[asset]
	if !ok {
		parsed.base, parsed.precision = ParseAssetPrecision(asset)
		if cache != nil {
			cache[asset] = parsed
		}
	}

	debit := VolumeKey{
		AccountKey:     AccountKey{LedgerName: ledger, Account: posting.GetSource()},
		Asset:          asset,
		AssetBase:      parsed.base,
		AssetPrecision: parsed.precision,
		Color:          posting.GetColor(),
	}
	credit := debit
	credit.Account = posting.GetDestination()
	effect := PostingEffect{Debit: debit, Credit: credit}
	posting.GetAmount().IntoUint256(&effect.Amount)

	return effect
}
