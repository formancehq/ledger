package processing

import (
	"errors"
	"fmt"
	"math/big"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"github.com/holiman/uint256"

	"github.com/formancehq/ledger/v3/internal/domain"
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
func readVolumeOrZero(s Scope, key domain.VolumeKey) (raftcmdpb.VolumePairReader, error) {
	reader, err := s.Volumes().Get(key)
	if err == nil {
		return reader, nil
	}

	if errors.Is(err, domain.ErrNotFound) {
		return zeroVolumePair.AsReader(), nil
	}

	return nil, err
}

// cachedAssetPrecision holds pre-parsed asset base and precision to avoid
// redundant ParseAssetPrecision calls when the same asset appears across
// multiple postings in a batch.
type cachedAssetPrecision struct {
	base      string
	precision uint8
}

// cachedVolumeKey builds a VolumeKey, using the assetCache to avoid
// re-parsing the asset precision when the same asset string recurs.
// If assetCache is nil, falls back to domain.NewVolumeKey.
func cachedVolumeKey(ledgerName, account, asset, color string, assetCache map[string]cachedAssetPrecision) domain.VolumeKey {
	if assetCache == nil {
		return domain.NewVolumeKey(ledgerName, account, asset, color)
	}

	cached, ok := assetCache[asset]
	if !ok {
		cached.base, cached.precision = domain.ParseAssetPrecision(asset)
		assetCache[asset] = cached
	}

	return domain.VolumeKey{
		AccountKey:     domain.AccountKey{LedgerName: ledgerName, Account: account},
		Asset:          asset,
		AssetBase:      cached.base,
		AssetPrecision: cached.precision,
		Color:          color,
	}
}

// applyPosting applies a single posting by updating volumes.
// It checks the source balance (unless skipBalanceCheck is true or source is "world"),
// increases Output for source and Input for destination.
// All volumes must be preloaded by the admission layer — nil volumes return an error.
// assetCache, if non-nil, avoids redundant ParseAssetPrecision calls across postings.
//
// Color is carried into both source and destination volume keys, so balances are
// strictly segregated per (account, asset, color). The empty color is the
// uncolored bucket and is itself one of these segregated buckets.
func applyPosting(s Scope, ledgerName string, posting *commonpb.Posting, skipBalanceCheck bool, assetCache map[string]cachedAssetPrecision) domain.Describable {
	color := posting.GetColor()
	sourceKey := cachedVolumeKey(ledgerName, posting.GetSource(), posting.GetAsset(), color, assetCache)

	// Decode posting amount into stack variable to avoid heap allocation
	var amount uint256.Int
	posting.GetAmount().IntoUint256(&amount)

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
	sourceReader, err := readVolumeOrZero(s, sourceKey)
	if err != nil {
		return domain.StoreFailure("loading source volume", err)
	}
	if sourceReader == nil {
		return &domain.ErrBalanceNotPreloaded{Account: posting.GetSource(), Asset: posting.GetAsset(), Color: color}
	}

	sourceVol := sourceReader.Mutate()
	if sourceVol.GetInput() == nil || sourceVol.GetOutput() == nil {
		return &domain.ErrBalanceNotPreloaded{Account: posting.GetSource(), Asset: posting.GetAsset(), Color: color}
	}

	isWorld := posting.GetSource() == "world"

	var srcInput, srcOutput uint256.Int
	sourceVol.GetOutput().IntoUint256(&srcOutput)
	if !skipBalanceCheck && !isWorld {
		sourceVol.GetInput().IntoUint256(&srcInput)
	}

	// Balance and source-output overflow check (via Gobra-verified rules).
	// Checked before reading destination to preserve exact error precedence.
	newSrcOutputLimbs, srcStatus := EvaluateSourceDebit(
		[4]uint64(srcInput),
		[4]uint64(srcOutput),
		[4]uint64(amount),
		skipBalanceCheck,
		isWorld,
	)
	switch srcStatus {
	case PostingStatusOK:
	case PostingStatusInsufficientFunds:
		// Only compute signed balance for the error message.
		balanceBig := new(big.Int).Sub(srcInput.ToBig(), srcOutput.ToBig())

		return &domain.ErrInsufficientFunds{
			Account:    posting.GetSource(),
			Asset:      posting.GetAsset(),
			Color:      color,
			ColorKnown: true, // direct posting resolves the exact bucket; "" is the uncolored bucket
			Amount:     amount.Dec(),
			Balance:    balanceBig.String(),
		}
	case PostingStatusSourceOverflow:
		return &domain.ErrVolumeOverflow{
			Account: posting.GetSource(),
			Asset:   posting.GetAsset(),
			Color:   color,
			Side:    "output",
			Amount:  amount.Dec(),
			Current: srcOutput.Dec(),
		}
	default:
		assert.Unreachable("EvaluateSourceDebit returned valid source posting status", map[string]any{
			"ledger": ledgerName, "source": posting.GetSource(), "status": srcStatus,
		})
		// StoreFailure is KindInternal + UncommittedFailure so an impossible
		// status never freezes an idempotency key or writes an audit entry.
		return domain.StoreFailure("evaluating source debit", fmt.Errorf("invariant: unexpected source posting status %d", srcStatus))
	}

	// Destination receives credit - load destination volume (or reuse source
	// on self-transfer) and validate destination Input overflow before mutating
	// either volume in the store.
	destKey := cachedVolumeKey(ledgerName, posting.GetDestination(), posting.GetAsset(), color, assetCache)

	var (
		destVol  *raftcmdpb.VolumePair
		dstInput uint256.Int
	)
	if destKey == sourceKey {
		destVol = sourceVol
		if skipBalanceCheck || isWorld {
			sourceVol.GetInput().IntoUint256(&dstInput)
		} else {
			dstInput = srcInput
		}
	} else {
		destReader, err := readVolumeOrZero(s, destKey)
		if err != nil {
			return domain.StoreFailure("loading destination volume", err)
		}
		if destReader == nil {
			return &domain.ErrBalanceNotPreloaded{Account: posting.GetDestination(), Asset: posting.GetAsset(), Color: color}
		}

		destVol = destReader.Mutate()
		if destVol.GetInput() == nil || destVol.GetOutput() == nil {
			return &domain.ErrBalanceNotPreloaded{Account: posting.GetDestination(), Asset: posting.GetAsset(), Color: color}
		}

		destVol.GetInput().IntoUint256(&dstInput)
	}

	newDstInputLimbs, dstStatus := EvaluateDestCredit([4]uint64(dstInput), [4]uint64(amount))
	switch dstStatus {
	case PostingStatusOK:
	case PostingStatusDestOverflow:
		return &domain.ErrVolumeOverflow{
			Account: posting.GetDestination(),
			Asset:   posting.GetAsset(),
			Color:   color,
			Side:    "input",
			Amount:  amount.Dec(),
			Current: dstInput.Dec(),
		}
	default:
		assert.Unreachable("EvaluateDestCredit returned valid destination posting status", map[string]any{
			"ledger": ledgerName, "destination": posting.GetDestination(), "status": dstStatus,
		})

		return domain.StoreFailure("evaluating destination credit", fmt.Errorf("invariant: unexpected destination posting status %d", dstStatus))
	}

	newSrcOutput := uint256.Int(newSrcOutputLimbs)
	newDstInput := uint256.Int(newDstInputLimbs)

	sourceVol.GetOutput().SetFromUint256(&newSrcOutput)
	if destKey == sourceKey {
		sourceVol.GetInput().SetFromUint256(&newDstInput)
		s.Volumes().Put(sourceKey, sourceVol)
	} else {
		s.Volumes().Put(sourceKey, sourceVol)
		destVol.GetInput().SetFromUint256(&newDstInput)
		s.Volumes().Put(destKey, destVol)
	}

	return nil
}
