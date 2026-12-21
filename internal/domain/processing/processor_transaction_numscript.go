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
	cache       *numscript.NumscriptCache
	ledgerName  string
	preparation orderPreparation
}

func (p *numscriptPostingProducer) produceExecution(s Scope, ledgerName string, force bool, script *commonpb.Script) (*produceResult, domain.Describable) {
	if script == nil || script.GetPlain() == "" {
		return nil, domain.ErrScriptRequired
	}

	// Execute the script on the VM, the only execution engine. When Force is
	// true, the store returns unlimited balances to bypass balance checks.
	// Any live script reaching execution has verified its selector (if any).
	// The remaining journal entries describe the VM reads. Audit replay
	// executes without technical preparation evidence.
	journal := p.preparation.reads
	var vmSource numscript.ValueSource = &scopeValueSource{store: s, ledgerName: ledgerName}
	if journal != nil {
		journal.VerifyCoveredReads(s.IsCovered)
		vmSource = numscript.WithPreparationReads(vmSource, ledgerName, journal)
	}
	vmStore := numscript.NewVMStore(vmSource, force)

	result, execErr := numscript.SafeExecFromText(p.cache, script.GetPlain(), script.GetVars(), vmStore)
	if execErr != nil {
		if journal != nil {
			if _, business := errors.AsType[domain.SerializableError](execErr); business {
				if err := journal.Complete(); err != nil {
					return nil, err
				}
			}
		}

		return nil, execErr
	}
	if journal != nil {
		if err := journal.Complete(); err != nil {
			return nil, err
		}
	}
	inputChanged := journal.CoveredInputChanged()

	// Convert each posting just before applying its volumes.
	postings := make([]*commonpb.Posting, 0, len(result.Postings))
	var scratch, sum uint256.Int
	failure := numscript.WalkPostings(ledgerName, result.Postings, func(effect numscript.PostingProjection, u256Amount uint256.Int) domain.Describable {
		// Update source output (money going out).
		sourceKey := effect.Debit

		if inputChanged && p.preparation.isNewUncoveredOutput(s, dal.SubAttrVolume, sourceKey, sourceKey.AccountKey) {
			return domain.ErrStaleInputsResolution
		}

		sourceReader, err := readVolumeOrZero(s, sourceKey)
		if err != nil {
			return domain.StoreFailure(
				fmt.Sprintf("source volume %s/%s color=%q", sourceKey.Account, sourceKey.Asset, sourceKey.Color), err)
		}
		if sourceReader == nil || sourceReader.GetInput() == nil || sourceReader.GetOutput() == nil {
			return &domain.ErrVolumeNotMaterialized{
				Account: sourceKey.Account,
				Asset:   sourceKey.Asset,
				Color:   sourceKey.Color,
				Side:    "source",
			}
		}

		sourceVol := sourceReader.Mutate()
		sourceVol.GetOutput().IntoUint256(&scratch)

		// AddOverflow: plain Add would wrap silently and let extreme
		// Numscript-driven postings silently destroy funds. See #321.
		if _, overflow := sum.AddOverflow(&scratch, &u256Amount); overflow {
			return &domain.ErrVolumeOverflow{
				Account: sourceKey.Account,
				Asset:   sourceKey.Asset,
				Color:   sourceKey.Color,
				Side:    "output",
				Amount:  u256Amount.Dec(),
				Current: scratch.Dec(),
			}
		}

		sourceVol.GetOutput().SetFromUint256(&sum)
		s.Volumes().Put(sourceKey, sourceVol)

		// Update destination input (money coming in)
		destKey := effect.Credit

		if inputChanged && p.preparation.isNewUncoveredOutput(s, dal.SubAttrVolume, destKey, destKey.AccountKey) {
			return domain.ErrStaleInputsResolution
		}

		destReader, err := readVolumeOrZero(s, destKey)
		if err != nil {
			return domain.StoreFailure(
				fmt.Sprintf("destination volume %s/%s color=%q", destKey.Account, destKey.Asset, destKey.Color), err)
		}
		if destReader == nil || destReader.GetInput() == nil || destReader.GetOutput() == nil {
			return &domain.ErrVolumeNotMaterialized{
				Account: destKey.Account,
				Asset:   destKey.Asset,
				Color:   destKey.Color,
				Side:    "destination",
			}
		}

		destVol := destReader.Mutate()
		destVol.GetInput().IntoUint256(&scratch)

		if _, overflow := sum.AddOverflow(&scratch, &u256Amount); overflow {
			return &domain.ErrVolumeOverflow{
				Account: destKey.Account,
				Asset:   destKey.Asset,
				Color:   destKey.Color,
				Side:    "input",
				Amount:  u256Amount.Dec(),
				Current: scratch.Dec(),
			}
		}

		destVol.GetInput().SetFromUint256(&sum)
		s.Volumes().Put(destKey, destVol)
		postings = append(postings, effect.LedgerPosting(&u256Amount))

		return nil
	})
	if failure != nil {
		return nil, failure
	}

	// Validate script writes before the caller merges metadata and stages it.
	accountsMeta, metadataErr := numscript.ProjectAccountMetadata(result.AccountsMetadata, true)
	if metadataErr != nil {
		return nil, metadataErr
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
	// Color selects the volume bucket. The VM adapter rejects scopes
	// before this lookup.
	volumeKey := domain.NewVolumeKey(s.ledgerName, account, asset, color)

	vol, err := readVolumeOrZero(s.store, volumeKey)
	if err != nil {
		return nil, err
	}

	balance := numscript.BalanceFromVolume(vol)
	if balance == nil {
		return nil, &domain.ErrBalanceNotPreloaded{Account: account, Asset: asset}
	}

	return balance, nil
}

func (s *scopeValueSource) Metadata(account, key string) (string, bool, error) {
	metaKey := domain.MetadataKey{
		AccountKey: domain.AccountKey{
			LedgerName: s.ledgerName,
			Account:    account,
		},
		Key: key,
	}

	valueReader, _, err := domain.ReadOptionalAttribute(metaKey, s.store.AccountMetadata().Get)
	if err != nil {
		return "", false, err
	}

	var value *commonpb.MetadataValue
	if valueReader != nil {
		value = valueReader.Mutate()
	}
	observed, present := numscript.MetadataObservation(value)

	return observed, present, nil
}
