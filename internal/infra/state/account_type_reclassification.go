package state

import (
	"errors"
	"slices"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

type accountReclassification struct {
	key domain.AccountKey
	row *commonpb.AccountIncarnation
}

// applyAccountTypeReclassification validates all admission scan identities
// before changing any incarnation. It runs after successful order processing
// and ensureAccountIncarnations, while all writes still live in the WriteSet.
// Merge's incarnation count pass closes zero-live EPHEMERAL rows and schedules
// their current attributes for deletion.
func (b *WriteSet) applyAccountTypeReclassification(scope processing.Scope, orders []*raftcmdpb.Order, logs []*raftcmdpb.CreatedLogOrReference, predecessorIndex uint64) domain.Describable {
	var candidates []accountReclassification
	seen := make(map[domain.AccountKey]struct{})
	for i, order := range orders {
		ls := order.GetLedgerScoped()
		if ls == nil || slices.Contains(b.deletedLedgers, ls.GetLedger()) {
			continue
		}
		added := ls.GetApply().GetAddAccountType().GetAccountType()
		removed := ls.GetApply().GetRemoveAccountType()
		if removed != nil {
			// A skipped removal has no chart effect and needs no scan.
			if logs[i].GetCreatedLog().GetPayload().GetApply().GetLog().GetData().GetRemovedAccountType() == nil {
				continue
			}
			ledger, err := scope.Ledgers().Get(domain.LedgerKey{Name: ls.GetLedger()})
			if err != nil {
				return domain.StoreFailure("reading ledger for type removal", err)
			}
			if !chartHasEphemeralType(ledger.GetAccountTypes()) {
				continue
			}
		} else if added.GetPersistence() != commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
			continue
		}
		if order.GetTechnical().GetAccountTypeReclassificationHorizon() != predecessorIndex {
			return domain.ErrStaleInputsResolution
		}
		for _, observed := range order.GetTechnical().GetAccountTypeReclassificationCandidates() {
			key := domain.AccountKey{LedgerName: ls.GetLedger(), Account: observed.GetAddress()}
			if _, duplicate := seen[key]; duplicate {
				continue
			}
			seen[key] = struct{}{}
			if err := scope.CheckCoverage(dal.SubAttrAccountIncarnation, key); err != nil {
				return domain.StoreFailure("checking reclassification coverage", err)
			}
			row, err := b.Derived.AccountIncarnations.Get(key)
			if errors.Is(err, domain.ErrNotFound) {
				return domain.ErrStaleInputsResolution
			}
			if err != nil {
				return domain.StoreFailure("reading reclassification incarnation", err)
			}
			if row.GetBirthSequence() != observed.GetBirthSequence() || row.GetLiveVolumeCount() != observed.GetLiveVolumeCount() {
				return domain.ErrStaleInputsResolution
			}
			candidates = append(candidates, accountReclassification{key: key, row: row})
		}
	}

	return b.stageAccountTypeReclassifications(scope, candidates)
}

// A removal cannot close any account when the final chart has no EPHEMERAL
// types, so it does not depend on the admission snapshot in that case.
func chartHasEphemeralType(types commonpb.LedgerInfo_AccountTypesMapReader) bool {
	if types == nil {
		return false
	}
	found := false
	types.Range(func(_ string, typ commonpb.AccountTypeReader) bool {
		found = typ != nil && typ.GetPersistence() == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL

		return !found
	})

	return found
}

// stageAccountTypeReclassifications uses the final chart and stages updates
// only after validating every candidate. A matching account already touched
// by ensureAccountIncarnations has the correct persistence and dates.
func (b *WriteSet) stageAccountTypeReclassifications(scope processing.Scope, candidates []accountReclassification) domain.Describable {
	var updates []accountReclassification
	charts := make(map[string][]accounttype.CompiledType)
	for _, candidate := range candidates {
		key := candidate.key
		compiled, ok := charts[key.LedgerName]
		if !ok {
			ledger, err := scope.Ledgers().Get(domain.LedgerKey{Name: key.LedgerName})
			if err != nil {
				return domain.StoreFailure("reading ledger for reclassification", err)
			}
			compiled = accounttype.CompileTypesReader(ledger.GetAccountTypes())
			charts[key.LedgerName] = compiled
		}
		matched := accounttype.FindMatchingType(key.Account, compiled)
		if matched == nil || matched.GetPersistence() != commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
			continue
		}
		switch candidate.row.GetPersistence() {
		case commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL, commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT:
			updates = append(updates, candidate)
		case commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL:
			// Already classified by ensureAccountIncarnations.
		default:
			return domain.ErrStaleInputsResolution
		}
	}
	for _, update := range updates {
		row := update.row.CloneVT()
		row.Persistence = commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL
		row.UpdatedAt = scope.GetDate().Mutate()
		b.Derived.AccountIncarnations.Put(update.key, row)
	}

	return nil
}
