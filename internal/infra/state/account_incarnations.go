package state

import (
	"cmp"
	"errors"
	"slices"

	"github.com/antithesishq/antithesis-sdk-go/assert"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// absorbFirstUsages records the earliest effective date of each account write
// in an applied ledger log.
func (b *WriteSet) absorbFirstUsages(apply *commonpb.ApplyLedgerLog) {
	ledger := apply.GetLedgerName()
	domain.VisitAccountWrites(apply.GetLog().GetData(), b.Date, func(account string, at *commonpb.Timestamp) {
		if at == nil {
			assert.Unreachable("account write has an effective date", map[string]any{"ledger": ledger, "account": account})

			return
		}
		if b.firstUsages == nil {
			b.firstUsages = make(map[domain.AccountKey]*commonpb.Timestamp)
		}
		key := domain.AccountKey{LedgerName: ledger, Account: account}
		if current := b.firstUsages[key]; current == nil || at.GetData() < current.GetData() {
			b.firstUsages[key] = at
		}
	})
}

// ensureAccountIncarnations observes the final account write set for this
// proposal. It opens an incarnation for each touched normal
// account, and updates any existing incarnation when its account is touched.
// A transient write updates existing account dates but does not open a new row.
func (b *WriteSet) ensureAccountIncarnations(scope processing.Scope) domain.Describable {
	seen := make(map[domain.AccountKey]struct{})
	for volume := range b.Derived.Volumes.DirtyValues() {
		seen[volume.AccountKey] = struct{}{}
	}
	for volume := range b.Derived.Volumes.DirtyDeletions() {
		seen[volume.AccountKey] = struct{}{}
	}
	for metadata := range b.Derived.AccountMetadata.DirtyValues() {
		seen[metadata.AccountKey] = struct{}{}
	}
	for metadata := range b.Derived.AccountMetadata.DirtyDeletions() {
		if _, touched := seen[metadata.AccountKey]; !touched {
			seen[metadata.AccountKey] = struct{}{}
		}
	}
	accounts := make([]domain.AccountKey, 0, len(seen))
	for key := range seen {
		accounts = append(accounts, key)
	}
	slices.SortFunc(accounts, func(a, c domain.AccountKey) int {
		return cmp.Or(cmp.Compare(a.LedgerName, c.LedgerName), cmp.Compare(a.Account, c.Account))
	})
	if len(accounts) == 0 {
		return nil
	}
	date := scope.GetDate().Mutate()

	for _, key := range accounts {
		ledgerType, ok := b.gatedLedgerTypes[key.LedgerName]
		if !ok {
			info, err := scope.Ledgers().Get(domain.LedgerKey{Name: key.LedgerName})
			if errors.Is(err, domain.ErrNotFound) {
				b.gatedLedgerTypes[key.LedgerName] = gatedLedgerType{}

				continue
			}
			if err != nil {
				return domain.StoreFailure("loading ledger for account incarnation", err)
			}
			ledgerType = gatedLedgerType{
				compiled: accounttype.CompileTypes(info.Mutate().GetAccountTypes()),
				found:    true,
			}
			b.gatedLedgerTypes[key.LedgerName] = ledgerType
		}
		if !ledgerType.found {
			continue
		}
		persistence := commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL
		if matched := accounttype.FindMatchingType(key.Account, ledgerType.compiled); matched != nil {
			persistence = matched.GetPersistence()
		}
		if err := scope.CheckCoverage(dal.SubAttrAccountIncarnation, key); err != nil {
			return domain.StoreFailure("checking account incarnation coverage", err)
		}
		firstUsage := b.firstUsages[key]
		if firstUsage == nil {
			firstUsage = date
		}
		if incarnation, err := b.Derived.AccountIncarnations.Get(key); err == nil {
			hasDates := incarnation.GetInsertedAt() != nil || persistence != commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT
			lowersFirstUsage := hasDates && (incarnation.GetFirstUsage() == nil || firstUsage.GetData() < incarnation.GetFirstUsage().GetData())
			if incarnation.GetPersistence() != persistence || hasDates && (incarnation.GetInsertedAt() == nil || incarnation.GetUpdatedAt().GetData() != date.GetData()) || lowersFirstUsage {
				updated := incarnation.CloneVT()
				updated.Persistence = persistence
				if hasDates {
					if updated.GetInsertedAt() == nil {
						updated.InsertedAt = date.CloneVT()
					}
					updated.UpdatedAt = date.CloneVT()
				}
				if lowersFirstUsage {
					updated.FirstUsage = firstUsage.CloneVT()
				}
				b.Derived.AccountIncarnations.Put(key, updated)
			}

			continue
		} else if !errors.Is(err, domain.ErrNotFound) {
			return domain.StoreFailure("reading account incarnation", err)
		}
		if persistence == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT {
			continue
		}
		incarnation := &commonpb.AccountIncarnation{Persistence: persistence}
		if persistence != commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT {
			incarnation.InsertedAt = date.CloneVT()
			incarnation.UpdatedAt = date.CloneVT()
			incarnation.FirstUsage = firstUsage.CloneVT()
		}
		b.Derived.AccountIncarnations.Put(key, incarnation)
	}

	return nil
}
