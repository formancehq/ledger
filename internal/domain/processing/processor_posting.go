package processing

import (
	"errors"
	"math/big"

	"github.com/holiman/uint256"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/attrcode"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// zeroVolumePair is the canonical "fresh (account, asset)" balance. It is
// frozen at package load and only ever surfaced as a VolumePairReader, whose
// Mutate() returns a deep CloneVT — callers writing into the balance get an
// independent clone, the shared instance stays immutable.
var zeroVolumePair = &raftcmdpb.VolumePair{
	Input:  commonpb.NewUint256FromUint64(0),
	Output: commonpb.NewUint256FromUint64(0),
}

// readVolumeOrZero is the canonical helper for the FSM apply path's volume
// reads (EN-1378). Admission emits a Declare plan for volume keys it
// resolved as absent in Pebble — the FSM-side cache stays empty and
// Scope.Volumes().Get returns domain.ErrNotFound. By convention that is a
// fresh (account, asset) with zero balance, synthesised here so callers
// never special-case the absent path.
//
// A *state.ErrCoverageMiss (admission contract violation — the need was
// never declared) is NOT domain.ErrNotFound and propagates unchanged so
// the coverage gate keeps catching admission bugs.
func readVolumeOrZero(s postingScope, key domain.VolumeKey) (raftcmdpb.VolumePairReader, error) {
	reader, err := s.Volumes().Get(key)
	if err == nil {
		return reader, nil
	}

	if errors.Is(err, domain.ErrNotFound) {
		return zeroVolumePair.AsReader(), nil
	}

	return nil, err
}

type postingScope interface {
	Volumes() Accessor[domain.VolumeKey, *raftcmdpb.VolumePair, raftcmdpb.VolumePairReader]
}

// ApplyPostings stages the same posting transitions for a speculative or
// committed order. The caller owns rollback if any posting fails.
func ApplyPostings(s postingScope, ledger string, postings []*commonpb.Posting, force bool, cache domain.AssetPrecisionCache, journal *domain.PreparationReadJournal) domain.Describable {
	for _, posting := range postings {
		if failure := applyPostingWithJournal(s, ledger, posting, force, cache, journal); failure != nil {
			return failure
		}
	}

	return nil
}

// applyPosting applies a single posting by updating volumes.
// It checks the source balance (unless skipBalanceCheck is true or source is "world"),
// increases Output for source and Input for destination.
// Both keys require coverage. A covered, absent volume starts at zero.
// assetCache, if non-nil, avoids redundant ParseAssetPrecision calls across postings.
//
// Color is carried into both source and destination volume keys, so balances are
// strictly segregated per (account, asset, color). The empty color is the
// uncolored bucket and is itself one of these segregated buckets.
func applyPosting(s postingScope, ledgerName string, posting *commonpb.Posting, skipBalanceCheck bool, assetCache domain.AssetPrecisionCache) domain.Describable {
	return applyPostingWithJournal(s, ledgerName, posting, skipBalanceCheck, assetCache, nil)
}

func applyPostingWithJournal(s postingScope, ledgerName string, posting *commonpb.Posting, skipBalanceCheck bool, assetCache domain.AssetPrecisionCache, journal *domain.PreparationReadJournal) domain.Describable {
	effect := domain.ProjectPosting(ledgerName, posting, assetCache)
	sourceKey, destKey := effect.Debit, effect.Credit
	amount := &effect.Amount

	// Get current volume pair for source as a mutable *VolumePair. Clone
	// once up-front so the balance check reads from the mutable pointer
	// directly — each `sourceReader.GetInput()` / `.GetOutput()` on the
	// reader wrapper would allocate a fresh Uint256Reader per call
	// (~10 wrapper allocs per posting between the null checks and the
	// balance arithmetic). With the *VolumePair in hand, GetInput /
	// GetOutput return the underlying *Uint256 directly, zero allocation.
	//
	// readVolumeOrZero treats a declared-but-absent key as a fresh zero
	// balance (EN-1378); a coverage miss (admission contract violation) is
	// returned verbatim by domain.StoreFailure — not wrapped at all — so its
	// COVERAGE_MISS reason reaches the audit chain (EN-1379).
	if failure := journal.AttributeCall(raftcmdpb.AttributeGet, attrcode.Volume, sourceKey); failure != nil {
		return failure
	}
	sourceReader, err := readVolumeOrZero(s, sourceKey)
	if err != nil {
		return domain.StoreFailure("loading source volume", err)
	}
	if sourceReader == nil {
		return &domain.ErrBalanceNotPreloaded{Account: sourceKey.Account, Asset: sourceKey.Asset, Color: sourceKey.Color}
	}

	sourceVol := sourceReader.Mutate()
	if sourceVol.GetInput() == nil || sourceVol.GetOutput() == nil {
		return &domain.ErrBalanceNotPreloaded{Account: sourceKey.Account, Asset: sourceKey.Asset, Color: sourceKey.Color}
	}

	// Balance check (skip for "world" account and when skipBalanceCheck is true)
	if !skipBalanceCheck && sourceKey.Account != "world" {
		var inputValue uint256.Int
		sourceVol.GetInput().IntoUint256(&inputValue)

		var outputValue, outputPlusAmount uint256.Int
		sourceVol.GetOutput().IntoUint256(&outputValue)

		sum, overflow := outputPlusAmount.AddOverflow(&outputValue, amount)
		if overflow || inputValue.Lt(sum) {
			// Only compute signed balance for the error message
			balanceBig := new(big.Int).Sub(inputValue.ToBig(), outputValue.ToBig())

			return &domain.ErrInsufficientFunds{
				Account:    sourceKey.Account,
				Asset:      sourceKey.Asset,
				Color:      sourceKey.Color,
				ColorKnown: true, // direct posting resolves the exact bucket; "" is the uncolored bucket
				Amount:     amount.Dec(),
				Balance:    balanceBig.String(),
			}
		}
	}

	// scratch is reused across both volume updates. Each mutation uses
	// AddOverflow and rejects the order on overflow: plain uint256.Add
	// wraps silently and would let an extreme posting (e.g. world → A of
	// 2^256-1 followed by 1) wrap A.Input back to 0 while Output stayed
	// unchanged — money silently created or destroyed (#321). The FSM
	// apply path discards the WriteSet atomically on error, so erroring
	// is safe.
	var scratch, sourceOutput, destInput uint256.Int

	// Increase Output for source (money going out).
	sourceVol.GetOutput().IntoUint256(&scratch)

	if _, overflow := sourceOutput.AddOverflow(&scratch, amount); overflow {
		return &domain.ErrVolumeOverflow{
			Account: sourceKey.Account,
			Asset:   sourceKey.Asset,
			Color:   sourceKey.Color,
			Side:    "output",
			Amount:  amount.Dec(),
			Current: scratch.Dec(),
		}
	}

	// Validate both sides before staging either write. A self-transfer updates
	// both counters on the same volume and must publish them together.
	sameKey := destKey == sourceKey
	destVol := sourceVol
	if !sameKey {
		if failure := journal.AttributeCall(raftcmdpb.AttributeGet, attrcode.Volume, destKey); failure != nil {
			return failure
		}
		destReader, err := readVolumeOrZero(s, destKey)
		if err != nil {
			return domain.StoreFailure("loading destination volume", err)
		}
		if destReader == nil {
			return &domain.ErrBalanceNotPreloaded{Account: destKey.Account, Asset: destKey.Asset, Color: destKey.Color}
		}

		destVol = destReader.Mutate()
		if destVol.GetInput() == nil || destVol.GetOutput() == nil {
			return &domain.ErrBalanceNotPreloaded{Account: destKey.Account, Asset: destKey.Asset, Color: destKey.Color}
		}
	}

	destVol.GetInput().IntoUint256(&scratch)

	if _, overflow := destInput.AddOverflow(&scratch, amount); overflow {
		return &domain.ErrVolumeOverflow{
			Account: destKey.Account,
			Asset:   destKey.Asset,
			Color:   destKey.Color,
			Side:    "input",
			Amount:  amount.Dec(),
			Current: scratch.Dec(),
		}
	}

	sourceVol.GetOutput().SetFromUint256(&sourceOutput)
	destVol.GetInput().SetFromUint256(&destInput)
	if failure := journal.AttributeCall(raftcmdpb.AttributePut, attrcode.Volume, sourceKey); failure != nil {
		return failure
	}
	s.Volumes().Put(sourceKey, sourceVol)
	if !sameKey {
		if failure := journal.AttributeCall(raftcmdpb.AttributePut, attrcode.Volume, destKey); failure != nil {
			return failure
		}
		s.Volumes().Put(destKey, destVol)
	}

	return nil
}
