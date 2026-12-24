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
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// resolveExecutionScript verifies the preparation needed to reach script
// execution. Call it after the transaction reference check.
func resolveExecutionScript(ledger string, intent domain.ExecutionIntent, ctx *Context) (*commonpb.Script, domain.Describable) {
	source := intent.Source()
	s := ctx.Scope

	// Only check unused preparation evidence when explicit postings will proceed.
	if source == domain.ExecutionPostings {
		if ctx.preparation.reads.NextIsAttributeCall() {
			return intent.Script, nil
		}

		return intent.Script, ctx.preparation.complete()
	}

	// A conflict can decide the order before a deferred preparation failure.
	if limit := ctx.preparation.readLimit; limit != nil {
		if failure := ctx.preparation.reads.Complete(); failure != nil {
			return nil, failure
		}

		return nil, domain.ExecutionPlanLimitVerdict(limit)
	}

	if !ctx.auditReplay && ctx.preparation.reads == nil {
		return nil, &domain.ErrInvalidExecutionPlan{Reason_: "scripted order carries no preparation journal"}
	}

	// The audited order keeps its selector. Resolve it through the apply scope.
	if source == domain.ExecutionLibraryScript {
		ref := intent.NumscriptReference
		info, failure, readErr := numscript.ResolveReference(ledger, ref.GetName(), ref.GetVersion(), ctx.preparation.reads,
			func(key domain.NumscriptVersionKey) (string, error) {
				return s.GetNumscriptLatestVersion(key.LedgerName, key.Name)
			},
			func(key domain.NumscriptEntryKey) (commonpb.NumscriptInfoReader, error) {
				return s.ResolveNumscriptContent(key.LedgerName, key.Name, key.Version)
			})
		if failure != nil {
			return nil, failure
		}
		if readErr != nil {
			return nil, domain.StoreFailure("resolving numscript reference", readErr)
		}

		return &commonpb.Script{Plain: info.GetContent(), Vars: ref.GetVars()}, nil
	}

	return intent.Script, nil
}

func produceLedgerExecution(ledger string, intent domain.ExecutionIntent, script *commonpb.Script, ctx *Context) (*produceResult, domain.Describable) {
	s := ctx.Scope
	if ctx.preparation.outcome == raftcmdpb.PreparationReadJournal_VERIFY_PREPARATION_FAILURE &&
		intent.Source() != domain.ExecutionPostings {
		return nil, verifyPreparationFailure(s, ctx.NumscriptCache, ledger, intent.Force, script, ctx.preparation.reads)
	}

	if script != nil && script.GetPlain() != "" {
		producer := numscriptPostingProducer{cache: ctx.NumscriptCache, preparation: ctx.preparation}

		return producer.produceExecution(s, ledger, intent.Force, script)
	}

	producer := stdPostingProducer{assetCache: ctx.AssetCache}
	if ctx.preparation.reads.NextIsAttributeCall() {
		producer.journal = ctx.preparation.reads
	}

	return producer.producePostings(s, ledger, intent.Postings, intent.Force)
}

// outputNeedsRetry reports whether an observed input change can explain
// an uncovered destination. With unchanged inputs, the coverage gate
// reports the incomplete plan.
func outputNeedsRetry(reads *domain.PreparationReadJournal, s Scope, kind byte, key domain.AttributeKey, account domain.AccountKey) bool {
	return reads.CoveredInputChanged() &&
		(!s.IsCovered(kind, key) || !s.IsCovered(dal.SubAttrAccountIncarnation, account))
}

type numscriptPostingProducer struct {
	cache       *numscript.NumscriptCache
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
		return nil, execErr
	}
	if journal != nil {
		if err := journal.Complete(); err != nil {
			return nil, err
		}
	}

	// Convert each posting just before applying its volumes.
	postings := make([]*commonpb.Posting, 0, len(result.Postings))
	var scratch, sum uint256.Int
	failure := numscript.WalkPostings(ledgerName, result.Postings, func(effect numscript.PostingProjection, u256Amount uint256.Int) domain.Describable {
		// Update source output (money going out).
		sourceKey := effect.Debit

		if outputNeedsRetry(journal, s, dal.SubAttrVolume, sourceKey, sourceKey.AccountKey) {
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

		if outputNeedsRetry(journal, s, dal.SubAttrVolume, destKey, destKey.AccountKey) {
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
	accountsMeta, metadataErr := numscript.ProjectAccountMetadata(result.AccountsMetadata)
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

// verifyPreparationFailure repeats a failed compilation or VM execution without
// staging its effects. The same failure over the same journaled inputs takes
// effect. A successful run or an observation mismatch requires re-admission.
func verifyPreparationFailure(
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
