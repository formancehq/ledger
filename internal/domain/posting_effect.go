package domain

import (
	"math/big"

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
	debit, credit := ProjectPostingKeys(ledger, posting.GetSource(), posting.GetDestination(), posting.GetAsset(), posting.GetColor(), cache)
	effect := PostingEffect{Debit: debit, Credit: credit}
	posting.GetAmount().IntoUint256(&effect.Amount)

	return effect
}

// ProjectPostingKeys derives the canonical volume keys for both legs.
func ProjectPostingKeys(ledger, source, destination, asset, color string, cache AssetPrecisionCache) (debit, credit VolumeKey) {
	parsed, ok := cache[asset]
	if !ok {
		parsed.base, parsed.precision = ParseAssetPrecision(asset)
		if cache != nil {
			cache[asset] = parsed
		}
	}

	debit = VolumeKey{
		AccountKey:     AccountKey{LedgerName: ledger, Account: source},
		Asset:          asset,
		AssetBase:      parsed.base,
		AssetPrecision: parsed.precision,
		Color:          color,
	}
	credit = debit
	credit.Account = destination

	return debit, credit
}

// ReversePostings builds compensating postings in reverse execution order.
// A later hop must return funds to an intermediate account before that
// account can return funds along the earlier hop.
func ReversePostings(postings []*commonpb.Posting) []*commonpb.Posting {
	reversed := make([]*commonpb.Posting, len(postings))
	for i, posting := range postings {
		reversed[len(postings)-1-i] = &commonpb.Posting{
			Source:      posting.GetDestination(),
			Destination: posting.GetSource(),
			Asset:       posting.GetAsset(),
			Color:       posting.GetColor(),
			Amount:      posting.GetAmount(),
		}
	}

	return reversed
}

// VolumeDelta records changes to the cumulative counters of one volume.
// Keeping the counters separately preserves self-transfers and overflow checks.
type VolumeDelta struct {
	Input  big.Int
	Output big.Int
}

// AccumulatePosting adds both legs to a speculative set of volume changes.
func AccumulatePosting(deltas map[VolumeKey]*VolumeDelta, debit, credit VolumeKey, amount *big.Int) {
	source := deltas[debit]
	if source == nil {
		source = new(VolumeDelta)
		deltas[debit] = source
	}
	source.Output.Add(&source.Output, amount)

	destination := deltas[credit]
	if destination == nil {
		destination = new(VolumeDelta)
		deltas[credit] = destination
	}
	destination.Input.Add(&destination.Input, amount)
}
