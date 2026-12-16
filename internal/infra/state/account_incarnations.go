package state

import (
	"cmp"
	"errors"
	"slices"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// accountClosure identifies an account closed at an operation boundary.
type accountClosure struct {
	domain.AccountKey
}

// ensureAccountIncarnations observes the final account write set for this
// operation. It opens an incarnation for each touched normal or ephemeral
// account, and updates any existing incarnation when its account is touched.
// Transient metadata has a durable owner for cache provenance. Its owner
// has no account dates until a non-transient write opens the account.
func (b *WriteSet) ensureAccountIncarnations(scope processing.Scope, birthSequence uint64) domain.Describable {
	b.incarnationsEnabled = true
	seen := make(map[domain.AccountKey]bool) // whether this operation writes account metadata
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
		if incarnation, err := b.Derived.AccountIncarnations.Get(key); err == nil {
			hasDates := incarnation.GetInsertedAt() != nil || persistence != commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT
			if incarnation.GetPersistence() != persistence || hasDates && (incarnation.GetInsertedAt() == nil || incarnation.GetUpdatedAt().GetData() != date.GetData()) {
				updated := incarnation.CloneVT()
				updated.Persistence = persistence
				if hasDates {
					if updated.GetInsertedAt() == nil {
						updated.InsertedAt = date.CloneVT()
					}
					updated.UpdatedAt = date.CloneVT()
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
		}
		b.Derived.AccountIncarnations.Put(key, incarnation)
	}

	return nil
}

// adjustIncarnationVolumeCounts applies the operation persisted-volume partition.
// The count tracks all (asset, color) cells, so closing one asset cannot close
// an ephemeral account that still owns another.
func (b *WriteSet) adjustIncarnationVolumeCounts(part volumePartitionResult) error {
	type countDelta struct{ rows, live int64 }
	deltas := make(map[domain.AccountKey]countDelta)
	for _, update := range part.kept {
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
	// Metadata-only writes can open an ephemeral incarnation with no volume
	// transition. It must close in this same successful operation.
	touchedIncarnations := b.Derived.AccountIncarnations.DirtyValues()
	if b.operation != nil {
		touchedIncarnations = make(map[domain.AccountKey]*commonpb.AccountIncarnation)
		for key := range b.Derived.AccountMetadata.DirtyValues() {
			touchedIncarnations[key.AccountKey] = nil
		}
		for key := range b.Derived.AccountMetadata.DirtyDeletions() {
			touchedIncarnations[key.AccountKey] = nil
		}
	}
	for key := range touchedIncarnations {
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
		if count != row.GetVolumeCount() || live != row.GetLiveVolumeCount() {
			updated := row.CloneVT()
			updated.VolumeCount = count
			updated.LiveVolumeCount = live
			b.Derived.AccountIncarnations.Put(key, updated)
		}
	}

	return nil
}

// validateEphemeralMetadata checks operation balances before Merge mutates the
// parent cache. Only staged metadata and volume keys are visited; incarnation
// counts cover untouched assets and colors without widening proposal coverage.
func (b *WriteSet) validateEphemeralMetadata(scope processing.Scope) domain.Describable {
	accounts := make(map[domain.AccountKey]struct{})
	for key := range b.Derived.AccountMetadata.DirtyValues() {
		accounts[key.AccountKey] = struct{}{}
	}
	if len(accounts) == 0 {
		return nil
	}
	keys := make([]domain.AccountKey, 0, len(accounts))
	for key := range accounts {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(a, c domain.AccountKey) int {
		return cmp.Or(cmp.Compare(a.LedgerName, c.LedgerName), cmp.Compare(a.Account, c.Account))
	})
	type counts struct{ live, added, removed uint64 }
	live := make(map[domain.AccountKey]counts)
	for _, key := range keys {
		if err := scope.CheckCoverage(dal.SubAttrAccountIncarnation, key); err != nil {
			return domain.StoreFailure("checking ephemeral metadata incarnation coverage", err)
		}
		row, err := b.Derived.AccountIncarnations.Get(key)
		if err != nil {
			return domain.StoreFailure("reading ephemeral metadata incarnation", err)
		}
		if row.GetPersistence() == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
			live[key] = counts{live: row.GetLiveVolumeCount()}
		}
	}
	if len(live) == 0 {
		return nil
	}
	volumes := make([]domain.VolumeKey, 0)
	for key := range b.Derived.Volumes.DirtyValues() {
		if _, ok := live[key.AccountKey]; ok {
			volumes = append(volumes, key)
		}
	}
	slices.SortFunc(volumes, compareVolumeKeys)
	for _, key := range volumes {
		if err := scope.CheckCoverage(dal.SubAttrVolume, key); err != nil {
			return domain.StoreFailure("checking ephemeral metadata volume coverage", err)
		}
		base, err := b.operationBase(key)
		if err != nil && !errors.Is(err, domain.ErrNotFound) {
			return domain.StoreFailure("reading ephemeral metadata base volume", err)
		}
		count := live[key.AccountKey]
		if err == nil && !b.operationTransient[key] && !isVolumeZeroBalance(base) {
			count.removed++
		}
		if !isVolumeZeroBalance(b.Derived.Volumes.DirtyValues()[key]) {
			count.added++
		}
		live[key.AccountKey] = count
	}
	for _, key := range keys {
		count, ok := live[key]
		if !ok {
			continue
		}
		if count.removed > count.live {
			return domain.StoreFailure("validating ephemeral metadata", errors.New("invariant: account incarnation live volume count underflow"))
		}
		if count.live-count.removed == 0 && count.added == 0 {
			return &domain.ErrEphemeralAccountUnfunded{Ledger: key.LedgerName, Account: key.Account}
		}
	}

	return nil
}
