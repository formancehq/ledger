package state

import (
	"errors"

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
func (b *WriteSet) applyAccountTypeReclassification(scope processing.Scope, orders []*raftcmdpb.Order, predecessorIndex uint64) domain.Describable {
	var candidates []accountReclassification
	seen := make(map[domain.AccountKey]struct{})
	for _, order := range orders {
		ls := order.GetLedgerScoped()
		if ls == nil || ls.GetApply().GetAddAccountType().GetAccountType().GetPersistence() != commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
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
