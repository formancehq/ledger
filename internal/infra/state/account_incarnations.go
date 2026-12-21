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

// accountClosure identifies a lifetime closed within this proposal.
type accountClosure struct {
	domain.AccountKey

	perOrder bool
	reopened bool
}

// ensureAccountIncarnations observes the final account write set for this
// proposal. It opens an incarnation for each touched normal or ephemeral
// account, and updates any existing incarnation when its account is touched.
// Transient metadata has a durable owner for cache provenance. Its owner
// has no account dates until a non-transient write opens the account.
func (b *WriteSet) ensureAccountIncarnations(scope processing.Scope, birthSequence uint64) domain.Describable {
	b.incarnationsEnabled = true
	seen := make(map[domain.AccountKey]bool) // whether this proposal writes account metadata
	for volume := range b.Derived.Volumes.DirtyValues() {
		seen[volume.AccountKey] = false
	}
	for volume := range b.Derived.Volumes.DirtyDeletions() {
		seen[volume.AccountKey] = false
	}
	for metadata := range b.Derived.AccountMetadata.DirtyValues() {
		seen[metadata.AccountKey] = true
	}
	for metadata := range b.Derived.AccountMetadata.DirtyDeletions() {
		if _, touched := seen[metadata.AccountKey]; !touched {
			seen[metadata.AccountKey] = false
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
			if b.ephemeralAccounts[key] != nil && incarnation.GetPersistence() == persistence {
				continue
			}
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
		if persistence == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT && !seen[key] {
			continue
		}
		if birthSequence == 0 {
			return domain.StoreFailure("opening account incarnation", errors.New("invariant: account mutation has no log sequence"))
		}
		incarnation := &commonpb.AccountIncarnation{Persistence: persistence, BirthSequence: birthSequence}
		if persistence != commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT {
			incarnation.InsertedAt = date.CloneVT()
			incarnation.UpdatedAt = date.CloneVT()
			incarnation.FirstUsage = firstUsage.CloneVT()
		}
		b.Derived.AccountIncarnations.Put(key, incarnation)
	}

	return nil
}

// adjustIncarnationVolumeCounts applies the final persisted-volume partition.
// The count tracks all (asset, color) cells, so closing one asset cannot close
// an ephemeral account that still owns another.
func (b *WriteSet) adjustIncarnationVolumeCounts(part volumePartitionResult) error {
	type countDelta struct{ rows, live int64 }
	deltas := make(map[domain.AccountKey]countDelta)
	for _, update := range part.kept {
		if state := b.ephemeralAccounts[update.Key.AccountKey]; state != nil {
			continue
		}
		delta := deltas[update.Key.AccountKey]
		if !update.Old.IsDefined() {
			delta.rows++
		}
		oldLive := update.Old.IsDefined() && !isVolumeZeroBalance(update.Old.Value())
		newLive := !isVolumeZeroBalance(update.New)
		if oldLive != newLive {
			if newLive {
				delta.live++
			} else {
				delta.live--
			}
		}
		deltas[update.Key.AccountKey] = delta
	}
	for _, update := range part.purged {
		if state := b.ephemeralAccounts[update.Key.AccountKey]; state != nil {
			if current := state.volumes[update.Key]; current != nil {
				delta := deltas[update.Key.AccountKey]
				delta.rows--
				if !isVolumeZeroBalance(current) {
					delta.live--
				}
				deltas[update.Key.AccountKey] = delta
			}

			continue
		}
		delta := deltas[update.Key.AccountKey]
		if update.Old.IsDefined() {
			delta.rows--
			if !isVolumeZeroBalance(update.Old.Value()) {
				delta.live--
			}
		} else {
			// A newly created and purged cell still closes an empty incarnation.
			delta.rows += 0
		}
		deltas[update.Key.AccountKey] = delta
	}
	if len(b.ephemeralAccounts) > 0 {
		for _, update := range part.transient {
			if state := b.ephemeralAccounts[update.Key.AccountKey]; state != nil && state.volumes[update.Key] != nil {
				delta := deltas[update.Key.AccountKey]
				delta.rows--
				if !isVolumeZeroBalance(state.volumes[update.Key]) {
					delta.live--
				}
				deltas[update.Key.AccountKey] = delta
			}
		}
	}
	// Metadata-only writes can open an ephemeral incarnation with no volume
	// transition. It must close in this same successful proposal.
	for key := range b.Derived.AccountIncarnations.DirtyValues() {
		if _, ok := deltas[key]; !ok {
			deltas[key] = countDelta{}
		}
	}
	accounts := make([]domain.AccountKey, 0, len(deltas))
	for key := range deltas {
		accounts = append(accounts, key)
	}
	slices.SortFunc(accounts, func(a, c domain.AccountKey) int {
		return cmp.Or(cmp.Compare(a.LedgerName, c.LedgerName), cmp.Compare(a.Account, c.Account))
	})
	for _, key := range accounts {
		delta := deltas[key]
		row, err := b.Derived.AccountIncarnations.Get(key)
		if errors.Is(err, domain.ErrNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		if delta.rows < 0 && uint64(-delta.rows) > row.GetVolumeCount() {
			return errors.New("account incarnation volume count underflow")
		}
		count := row.GetVolumeCount()
		if delta.rows < 0 {
			count -= uint64(-delta.rows)
		} else {
			count += uint64(delta.rows)
		}
		if delta.live < 0 && uint64(-delta.live) > row.GetLiveVolumeCount() {
			return errors.New("account incarnation live volume count underflow")
		}
		live := row.GetLiveVolumeCount()
		if delta.live < 0 {
			live -= uint64(-delta.live)
		} else {
			live += uint64(delta.live)
		}
		if row.GetPersistence() == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL && live == 0 {
			b.Derived.AccountIncarnations.Delete(key)
			b.closedAccounts = append(b.closedAccounts, accountClosure{AccountKey: key})

			continue
		}
		if state := b.ephemeralAccounts[key]; state != nil && row.GetPersistence() == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT && row.GetInsertedAt() == nil && count == 0 {
			hasMetadata := false
			for metadataKey := range state.metadata {
				if _, ok := b.Derived.AccountMetadata.DirtyValues()[metadataKey]; ok {
					hasMetadata = true

					break
				}
			}
			if !hasMetadata {
				b.Derived.AccountIncarnations.Delete(key)

				continue
			}
		}
		if count != row.GetVolumeCount() || live != row.GetLiveVolumeCount() {
			updated := row.CloneVT()
			updated.VolumeCount = count
			updated.LiveVolumeCount = live
			b.Derived.AccountIncarnations.Put(key, updated)
		}
	}

	return nil
}
