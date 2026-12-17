package processing

import (
	"errors"
	"fmt"
	"maps"
	"math/big"
	"slices"

	"github.com/holiman/uint256"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing/numscript"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

type numscriptPostingProducer struct {
	cache            *numscript.NumscriptCache
	ledgerName       string
	assetCache       map[string]cachedAssetPrecision
	preparationReads *domain.PreparationReadJournal
	verifyExecution  bool
	expectedOutputs  domain.PreparedExecutionOutputs
}

func (p *numscriptPostingProducer) produceExecution(s Scope, ledgerName string, force bool, script *commonpb.Script) (*produceResult, domain.Describable) {
	if script == nil || script.GetPlain() == "" {
		return nil, domain.ErrScriptRequired
	}

	// Execute the script on the VM, the only execution engine. When Force is
	// true, the store returns unlimited balances to bypass balance checks.
	var vmSource numscript.ValueSource = &scopeValueSource{store: s, ledgerName: ledgerName}
	if p.verifyExecution {
		p.preparationReads.VerifyExecution(func(_ domain.PreparationReadKind, key domain.PreparationReadKey) bool {
			switch key := key.(type) {
			case domain.VolumeKey:
				return s.IsCovered(dal.SubAttrVolume, key)
			case domain.MetadataKey:
				return s.IsCovered(dal.SubAttrMetadata, key)
			default:
				return false
			}
		})
		vmSource = numscript.WithPreparationReads(vmSource, ledgerName, p.preparationReads)
	}
	vmStore := numscript.NewVMStore(vmSource, force)

	result, execErr := numscript.SafeExecFromText(p.cache, script.GetPlain(), script.GetVars(), vmStore)
	if execErr != nil {
		if p.verifyExecution {
			if _, business := errors.AsType[domain.SerializableError](execErr); business {
				if err := p.preparationReads.Complete(); err != nil {
					return nil, err
				}
			}
		}

		return nil, execErr
	}
	if p.verifyExecution {
		if err := p.preparationReads.Complete(); err != nil {
			return nil, err
		}
	}
	inputChanged := p.verifyExecution && p.preparationReads.ExecutionInputChanged()

	// Convert numscript postings to commonpb postings and update buffer
	postings := make([]*commonpb.Posting, len(result.Postings))

	var (
		scratch    uint256.Int // reused across all postings
		sum        uint256.Int
		u256Amount uint256.Int
	)

	for i, posting := range result.Postings {
		// Authoritative rejection of scope-qualified postings. Color IS modelled —
		// posting.Color flows into the commonpb.Posting and NewVolumeKey below, so
		// a colored posting materialises its own segregated volume bucket. Scope is
		// NOT modelled: building a commonpb.Posting would silently drop the scope
		// qualifier and collapse onto the unscoped volume — a silent semantic loss.
		// Reject deterministically so every node produces the same definitive
		// failure. Mirrors admission's discover-side rejection.
		if posting.SourceScope != "" || posting.DestinationScope != "" {
			return nil, domain.ErrScopedBalanceUnsupported
		}

		if posting.Amount.Sign() < 0 {
			index, amount := uint64(i), posting.Amount.String()

			return nil, domain.NewNumscriptExecution(
				fmt.Sprintf("posting %d has negative amount %s", i, posting.Amount),
				&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptPostingNegativeAmount{
					NumscriptPostingNegativeAmount: &commonpb.NumscriptPostingNegativeAmountDetails{
						PostingIndex: &index, Amount: &amount,
					},
				}},
			)
		}

		if overflow := u256Amount.SetFromBig(posting.Amount); overflow {
			index, amount := uint64(i), posting.Amount.String()

			return nil, domain.NewNumscriptExecution(
				fmt.Sprintf("posting %d amount %s exceeds 256 bits", i, posting.Amount),
				&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptPostingAmountOverflow{
					NumscriptPostingAmountOverflow: &commonpb.NumscriptPostingAmountOverflowDetails{
						PostingIndex: &index, Amount: &amount,
					},
				}},
			)
		}

		postings[i] = &commonpb.Posting{
			Source:      posting.Source,
			Destination: posting.Destination,
			Amount:      commonpb.NewUint256(&u256Amount),
			Asset:       posting.Asset,
			Color:       posting.Color,
		}

		// Update source output (money going out)
		sourceKey := domain.NewVolumeKey(ledgerName, posting.Source, posting.Asset, posting.Color)

		if inputChanged && isNewUncoveredScriptOutput(s, dal.SubAttrVolume, sourceKey, sourceKey.AccountKey, p.expectedOutputs) {
			return nil, domain.ErrStaleInputsResolution
		}

		sourceReader, err := readVolumeOrZero(s, sourceKey)
		if err != nil {
			return nil, domain.StoreFailure(
				fmt.Sprintf("source volume %s/%s color=%q", posting.Source, posting.Asset, posting.Color), err)
		}
		if sourceReader == nil || sourceReader.GetInput() == nil || sourceReader.GetOutput() == nil {
			return nil, &domain.ErrVolumeNotMaterialized{
				Account: posting.Source,
				Asset:   posting.Asset,
				Color:   posting.Color,
				Side:    "source",
			}
		}

		sourceVol := sourceReader.Mutate()
		sourceVol.GetOutput().IntoUint256(&scratch)

		// AddOverflow: plain Add would wrap silently and let extreme
		// Numscript-driven postings silently destroy funds. See #321.
		if _, overflow := sum.AddOverflow(&scratch, &u256Amount); overflow {
			return nil, &domain.ErrVolumeOverflow{
				Account: posting.Source,
				Asset:   posting.Asset,
				Color:   posting.Color,
				Side:    "output",
				Amount:  u256Amount.Dec(),
				Current: scratch.Dec(),
			}
		}

		sourceVol.GetOutput().SetFromUint256(&sum)
		s.Volumes().Put(sourceKey, sourceVol)

		// Update destination input (money coming in)
		destKey := domain.NewVolumeKey(ledgerName, posting.Destination, posting.Asset, posting.Color)

		if inputChanged && isNewUncoveredScriptOutput(s, dal.SubAttrVolume, destKey, destKey.AccountKey, p.expectedOutputs) {
			return nil, domain.ErrStaleInputsResolution
		}

		destReader, err := readVolumeOrZero(s, destKey)
		if err != nil {
			return nil, domain.StoreFailure(
				fmt.Sprintf("destination volume %s/%s color=%q", posting.Destination, posting.Asset, posting.Color), err)
		}
		if destReader == nil || destReader.GetInput() == nil || destReader.GetOutput() == nil {
			return nil, &domain.ErrVolumeNotMaterialized{
				Account: posting.Destination,
				Asset:   posting.Asset,
				Color:   posting.Color,
				Side:    "destination",
			}
		}

		destVol := destReader.Mutate()
		destVol.GetInput().IntoUint256(&scratch)

		if _, overflow := sum.AddOverflow(&scratch, &u256Amount); overflow {
			return nil, &domain.ErrVolumeOverflow{
				Account: posting.Destination,
				Asset:   posting.Asset,
				Color:   posting.Color,
				Side:    "input",
				Amount:  u256Amount.Dec(),
				Current: scratch.Dec(),
			}
		}

		destVol.GetInput().SetFromUint256(&sum)
		s.Volumes().Put(destKey, destVol)
	}

	// Collect account metadata from script execution for return. The caller
	// (processCreateTransaction) is responsible for capturing previous values
	// and writing the new ones — writing here would clobber the previous
	// value before the caller's GetAccountMetadata sees it, so the log's
	// PreviousAccountMetadata would equal the new metadata and the
	// indexbuilder could not remove stale index entries (#186).
	// Validate Numscript-produced metadata keys before they reach the
	// canonical Pebble key layout. set_account_meta / set_tx_meta keys
	// never pass through admission's ValidateMetadataKey, so an empty or
	// NUL-bearing key from a Numscript program would otherwise corrupt
	// read-index entries (#322).
	var accountsMeta map[string]map[string]*commonpb.MetadataValue
	if len(result.AccountsMetadata) > 0 {
		accountsMeta = make(map[string]map[string]*commonpb.MetadataValue, len(result.AccountsMetadata))
		for _, row := range result.AccountsMetadata {
			// Ledger account metadata has no scope dimension; a scoped write would
			// silently collapse onto the unscoped key. Reject deterministically,
			// mirroring the posting and discover-side scope rejections.
			if row.Scope != "" {
				return nil, domain.ErrScopedBalanceUnsupported
			}

			if err := domain.ValidateMetadataKey(row.Key); err != nil {
				return nil, &domain.ErrAccountValidation{Account: row.Account, Cause: err}
			}

			// The library renders metadata values to their stored string form.
			value := row.Value

			if err := domain.ValidateMetadataString(row.Key, value); err != nil {
				return nil, &domain.ErrAccountValidation{Account: row.Account, Cause: err}
			}

			mdMap := accountsMeta[row.Account]
			if mdMap == nil {
				mdMap = make(map[string]*commonpb.MetadataValue)
				accountsMeta[row.Account] = mdMap
			}

			mdMap[row.Key] = commonpb.NewStringValue(value)
		}
	}

	// Transaction metadata arrives already rendered to strings by the library.
	var txMeta map[string]*commonpb.MetadataValue
	if len(result.Metadata) > 0 {
		txMeta = make(map[string]*commonpb.MetadataValue, len(result.Metadata))
		// A validation failure becomes hash-chained audit state. Select the
		// first invalid key canonically on every replica.
		keys := slices.Sorted(maps.Keys(result.Metadata))
		for _, key := range keys {
			value := result.Metadata[key]
			if err := domain.ValidateMetadataKey(key); err != nil {
				return nil, err
			}

			if err := domain.ValidateMetadataString(key, value); err != nil {
				return nil, err
			}

			txMeta[key] = commonpb.NewStringValue(value)
		}
	}

	return &produceResult{
		Postings:            postings,
		TransactionMetadata: txMeta,
		AccountsMetadata:    accountsMeta,
	}, nil
}

// A changed input can introduce an uncovered output. An expected output must
// still reach the scope gate so a missing declaration surfaces as a violation.
func isNewUncoveredScriptOutput(s Scope, kind byte, key domain.PreparationReadKey, account domain.AccountKey, expected domain.PreparedExecutionOutputs) bool {
	return (!s.IsCovered(kind, key) || !s.IsCovered(dal.SubAttrAccountIncarnation, account)) && !expected.Contains(kind, key)
}

// replanFailedScript repeats a failed compilation or VM execution without
// staging its effects. The same failure over the same journaled inputs takes
// effect. A successful run or an observation mismatch requires re-admission.
func replanFailedScript(
	s Scope,
	cache *numscript.NumscriptCache,
	ledgerName string,
	force bool,
	script *commonpb.Script,
	journal *domain.PreparationReadJournal,
) domain.Describable {
	if script == nil || script.GetPlain() == "" {
		return &domain.ErrInvalidExecutionPlan{
			Reason_: "preparation journal requests re-planning without a script",
		}
	}

	if journal == nil {
		return &domain.ErrInvalidExecutionPlan{Reason_: "re-planning requires a preparation journal"}
	}

	source := numscript.WithPreparationReads(&scopeValueSource{store: s, ledgerName: ledgerName}, ledgerName, journal)
	_, err := numscript.SafeExecFromText(cache, script.GetPlain(), script.GetVars(), numscript.NewVMStore(source, force))
	if err == nil || errors.Is(err, domain.ErrStaleInputsResolution) {
		return domain.ErrStaleInputsResolution
	}
	if violation := domain.CoverageContractViolation(err); violation != nil {
		return violation
	}
	if !numscript.IsPanic(err) {
		if incomplete := journal.Complete(); incomplete != nil {
			return incomplete
		}
	}

	return err
}

// scopeValueSource reads balances and metadata through the FSM apply Scope.
// Every read passes through the coverage gate (invariant #9) and touches only
// preloaded cache values, never Pebble (invariant #3).
type scopeValueSource struct {
	store      Scope
	ledgerName string
}

func (s *scopeValueSource) Balance(account, asset, color string) (*big.Int, error) {
	// #1560 (EN-1406) resolves dependencies through the upstream
	// ResolveDependencies API, which threads color: a colored balance read
	// resolves its own segregated (account, asset, color) bucket through the
	// coverage-gated Scope (scope-qualified reads are still rejected earlier via
	// domain.ErrScopedBalanceUnsupported).
	volumeKey := domain.NewVolumeKey(s.ledgerName, account, asset, color)

	vol, err := readVolumeOrZero(s.store, volumeKey)
	if err != nil {
		return nil, err
	}

	if vol == nil || vol.GetInput() == nil || vol.GetOutput() == nil {
		return nil, &domain.ErrBalanceNotPreloaded{Account: account, Asset: asset}
	}

	var inputVal, outputVal uint256.Int
	vol.GetInput().IntoUint256(&inputVal)
	vol.GetOutput().IntoUint256(&outputVal)

	// Convert to *big.Int at the numscript boundary (numscript uses *big.Int).
	return new(big.Int).Sub(inputVal.ToBig(), outputVal.ToBig()), nil
}

func (s *scopeValueSource) Metadata(account, key string) (string, bool, error) {
	metaKey := domain.MetadataKey{
		AccountKey: domain.AccountKey{
			LedgerName: s.ledgerName,
			Account:    account,
		},
		Key: key,
	}

	valueReader, err := s.store.AccountMetadata().Get(metaKey)
	if err != nil && !errors.Is(err, domain.ErrNotFound) {
		return "", false, err
	}

	if valueReader == nil {
		// Absent key: Scope returns ErrNotFound → nil reader above.
		return "", false, nil
	}

	// Present key. Numscript sees the verbatim client write — declared_type is an
	// index hint only and MUST NOT influence script behaviour. A previous version
	// coerced "030" under a UINT64 declaration to "30" here, which broke the
	// lossless contract and let a retype silently change transaction outcomes.
	//
	// Presence is driven ONLY by nil-ness: an empty string is a valid stored
	// metadata value, and MetadataValueToString returns "" for both a real
	// StringValue("") and an untyped/nil value. Returning present=false on
	// str=="" would make a valid meta() read of an empty string resolve as
	// absent, diverging from the admission-side admissionValueSource and
	// poisoning the input checkpoints with the absent sentinel.
	return commonpb.MetadataValueToString(valueReader.Mutate()), true, nil
}
