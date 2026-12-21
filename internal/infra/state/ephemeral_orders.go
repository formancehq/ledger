package state

import (
	"cmp"
	"errors"
	"slices"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/pkg/kv"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// ephemeralOrderState tracks only addresses that entered the EPHEMERAL path. The
// overlay remains private until proposal validation succeeds. Keeping the last
// cell value lets each order update live counts without scanning prior orders
// or enumerating the account's stored assets, colors or metadata.
type ephemeralOrderState struct {
	volumes      map[domain.VolumeKey]*raftcmdpb.VolumePair
	metadata     map[domain.MetadataKey]struct{}
	closureIndex int
}

func (b *WriteSet) FinalizeEphemeralOrder(scope processing.Scope, log *commonpb.Log, types []accounttype.CompiledType) domain.Describable {
	apply := log.GetPayload().GetApply()
	ledgerLog := apply.GetLog()
	accounts := make(map[domain.AccountKey]*commonpb.Timestamp)
	domain.VisitAccountWrites(ledgerLog.GetData(), b.Date, func(address string, at *commonpb.Timestamp) {
		key := domain.AccountKey{LedgerName: apply.GetLedgerName(), Account: address}
		matched := accounttype.FindMatchingType(address, types)
		if b.ephemeralAccounts[key] == nil && (matched == nil || matched.GetPersistence() != commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL) {
			return
		}
		if previous := accounts[key]; previous == nil || at.GetData() < previous.GetData() {
			accounts[key] = at
		}
	})
	volumesByAccount := make(map[domain.AccountKey][]domain.VolumeKey, len(accounts))
	seen := make(map[domain.VolumeKey]struct{})
	slots := b.volumes.Slots()
	if b.volumes.slot >= 0 && b.volumes.slot < len(slots) {
		for _, key := range slots[b.volumes.slot] {
			if accounts[key.AccountKey] == nil {
				continue
			}
			if _, duplicate := seen[key]; duplicate {
				continue
			}
			seen[key] = struct{}{}
			volumesByAccount[key.AccountKey] = append(volumesByAccount[key.AccountKey], key)
		}
	}
	keys := make([]domain.AccountKey, 0, len(accounts))
	for key := range accounts {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(a, c domain.AccountKey) int {
		return cmp.Or(cmp.Compare(a.LedgerName, c.LedgerName), cmp.Compare(a.Account, c.Account))
	})
	for _, key := range keys {
		if err := scope.CheckCoverage(dal.SubAttrAccountIncarnation, key); err != nil {
			return domain.StoreFailure("checking ephemeral incarnation coverage", err)
		}
		state := b.ephemeralAccounts[key]
		initial := state == nil
		if initial && b.firstUsages[key] != nil && b.firstUsages[key].GetData() < accounts[key].GetData() {
			accounts[key] = b.firstUsages[key]
		}
		if state == nil {
			state = &ephemeralOrderState{volumes: make(map[domain.VolumeKey]*raftcmdpb.VolumePair), metadata: make(map[domain.MetadataKey]struct{}), closureIndex: -1}
			if b.ephemeralAccounts == nil {
				b.ephemeralAccounts = make(map[domain.AccountKey]*ephemeralOrderState)
			}
			b.ephemeralAccounts[key] = state
		}
		persistence := commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL
		if matched := accounttype.FindMatchingType(key.Account, types); matched != nil {
			persistence = matched.GetPersistence()
		}
		row, err := b.Derived.AccountIncarnations.Get(key)
		if err != nil && !errors.Is(err, domain.ErrNotFound) {
			return domain.StoreFailure("reading ephemeral incarnation", err)
		}
		if row == nil || errors.Is(err, domain.ErrNotFound) {
			row = &commonpb.AccountIncarnation{BirthSequence: log.GetSequence()}
			if state.closureIndex >= 0 {
				b.closedAccounts[state.closureIndex].reopened = true
			}
		} else {
			row = row.CloneVT()
		}
		row.Persistence = persistence
		if persistence != commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT || row.GetInsertedAt() != nil {
			if row.GetInsertedAt() == nil {
				row.InsertedAt = b.Date.CloneVT()
			}
			row.UpdatedAt = b.Date.CloneVT()
			if row.GetFirstUsage() == nil || accounts[key].GetData() < row.GetFirstUsage().GetData() {
				row.FirstUsage = accounts[key].CloneVT()
			}
		}
		// Reclassification is rare and only affects this account's pending
		// writes. Include writes made before the chart changed in the proposal.
		if initial && b.ephemeralChartChanges[key.LedgerName] {
			for volumeKey := range b.Derived.Volumes.DirtyValues() {
				if volumeKey.AccountKey != key {
					continue
				}
				if _, ok := seen[volumeKey]; ok {
					continue
				}
				seen[volumeKey] = struct{}{}
				volumesByAccount[key] = append(volumesByAccount[key], volumeKey)
			}
			for metadataKey := range b.Derived.AccountMetadata.DirtyValues() {
				if metadataKey.AccountKey == key {
					state.metadata[metadataKey] = struct{}{}
				}
			}
		}
		// Read old cells before installing a newly opened owner: an absent owner
		// must not resolve a seed belonging to a former incarnation.
		for _, volumeKey := range volumesByAccount[key] {
			old, known := state.volumes[volumeKey]
			if !known {
				if err := scope.CheckCoverage(dal.SubAttrVolume, volumeKey); err != nil {
					return domain.StoreFailure("checking ephemeral volume coverage", err)
				}
				old, err = b.Derived.Volumes.GetBase(volumeKey)
				if err != nil && !errors.Is(err, domain.ErrNotFound) {
					return domain.StoreFailure("reading ephemeral volume base", err)
				}
			}
			current := b.Derived.Volumes.DirtyValues()[volumeKey]
			if current == nil {
				return domain.StoreFailure("finalizing ephemeral volume", errors.New("invariant: successful order volume write is absent"))
			}
			update := attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]{Key: volumeKey, CanonicalKey: volumeKey.Bytes(), New: current}
			if old != nil {
				update.Old = kv.Some(old)
			}
			identity := attributes.MakeIncarnationCacheKey(attributes.KeyIdentity(update.CanonicalKey), row.GetBirthSequence())
			update.ID, update.Tag = identity.ID, identity.Tag
			b.ephemeralVolumeUpdates = append(b.ephemeralVolumeUpdates, update)
			oldLive := old != nil && !isVolumeZeroBalance(old)
			newLive := !isVolumeZeroBalance(current)
			if oldLive != newLive {
				if newLive {
					row.LiveVolumeCount++
				} else {
					if row.GetLiveVolumeCount() == 0 {
						return domain.StoreFailure("updating ephemeral live count", errors.New("account incarnation live volume count underflow"))
					}
					row.LiveVolumeCount--
				}
			}
			cell := &commonpb.TouchedVolume{Account: key.Account, Asset: volumeKey.Asset, Color: volumeKey.Color}
			if !newLive && persistence == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
				if old == nil {
					ledgerLog.EphemeralVolumes = append(ledgerLog.EphemeralVolumes, cell)
				} else {
					ledgerLog.PurgedVolumes = append(ledgerLog.PurgedVolumes, cell)
				}
				if old != nil {
					if row.GetVolumeCount() == 0 {
						return domain.StoreFailure("updating ephemeral volume count", errors.New("account incarnation volume count underflow"))
					}
					row.VolumeCount--
				}
				b.Derived.Volumes.Delete(volumeKey)
				state.volumes[volumeKey] = nil
			} else {
				if old == nil {
					row.VolumeCount++
					if persistence != commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT {
						ledgerLog.NewKeptVolumes = append(ledgerLog.NewKeptVolumes, cell)
					}
				}
				state.volumes[volumeKey] = current
			}
		}
		recordEphemeralMetadata(state, key, ledgerLog.GetData())
		b.Derived.AccountIncarnations.Put(key, row)
		if persistence != commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL || row.GetLiveVolumeCount() != 0 {
			continue
		}
		b.Derived.AccountIncarnations.Delete(key)
		b.closedAccounts = append(b.closedAccounts, accountClosure{AccountKey: key, perOrder: true})
		state.closureIndex = len(b.closedAccounts) - 1
		ledgerLog.PurgedAccounts = append(ledgerLog.PurgedAccounts, key.Account)
		for volumeKey := range state.volumes {
			delete(b.Derived.Volumes.DirtyValues(), volumeKey)
			delete(b.Derived.Volumes.DirtyDeletions(), volumeKey)
		}
		state.volumes = make(map[domain.VolumeKey]*raftcmdpb.VolumePair)
		for metadataKey := range state.metadata {
			delete(b.Derived.AccountMetadata.DirtyValues(), metadataKey)
			delete(b.Derived.AccountMetadata.DirtyDeletions(), metadataKey)
		}
		state.metadata = make(map[domain.MetadataKey]struct{})
		delete(b.firstUsages, key)
	}
	sortTouchedVolumes(ledgerLog.GetPurgedVolumes())
	sortTouchedVolumes(ledgerLog.GetNewKeptVolumes())
	sortTouchedVolumes(ledgerLog.GetEphemeralVolumes())

	return nil
}

func sortTouchedVolumes(cells []*commonpb.TouchedVolume) {
	slices.SortFunc(cells, func(a, b *commonpb.TouchedVolume) int {
		return cmp.Or(cmp.Compare(a.GetAccount(), b.GetAccount()), cmp.Compare(a.GetAsset(), b.GetAsset()), cmp.Compare(a.GetColor(), b.GetColor()))
	})
}

func recordEphemeralMetadata(state *ephemeralOrderState, key domain.AccountKey, data *commonpb.LedgerLogPayload) {
	record := func(values map[string]*commonpb.MetadataValue) {
		for name := range values {
			state.metadata[domain.MetadataKey{AccountKey: key, Key: name}] = struct{}{}
		}
	}
	record(data.GetCreatedTransaction().GetAccountMetadata()[key.Account].GetValues())
	record(data.GetAccountMetadataUpdated().GetAccountMetadata()[key.Account].GetValues())
	if saved := data.GetSavedMetadata(); saved.GetTarget().GetAccount() != nil && saved.GetTarget().GetAccount().GetAddr() == key.Account {
		record(saved.GetMetadata())
	}
	if deleted := data.GetDeletedMetadata(); deleted.GetTarget().GetAccount() != nil && deleted.GetTarget().GetAccount().GetAddr() == key.Account {
		state.metadata[domain.MetadataKey{AccountKey: key, Key: deleted.GetKey()}] = struct{}{}
	}
}

// stageEphemeralPurges restores a surviving lifetime's final zero cells only
// for Merge. DerivedKeyStore.Merge must publish their cache slot before the
// normal purge pipeline can tombstone it. Closed lifetimes need only the
// account range deletion; their old cache namespace is already unreachable.
func (b *WriteSet) stageEphemeralPurges() (map[domain.VolumeKey]struct{}, error) {
	if len(b.ephemeralVolumeUpdates) == 0 {
		return nil, nil
	}
	last := make(map[domain.VolumeKey]attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair])
	for _, update := range b.ephemeralVolumeUpdates {
		last[update.Key] = update
	}
	var purged map[domain.VolumeKey]struct{}
	for key, update := range last {
		if b.ephemeralAccounts[key.AccountKey].volumes[key] != nil || !isVolumeZeroBalance(update.New) {
			continue
		}
		row, err := b.Derived.AccountIncarnations.Get(key.AccountKey)
		if errors.Is(err, domain.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if row == nil {
			continue
		}
		identity := attributes.MakeIncarnationCacheKey(attributes.KeyIdentity(update.CanonicalKey), row.GetBirthSequence())
		if identity.ID != update.ID || identity.Tag != update.Tag {
			continue
		}
		b.Derived.Volumes.Put(key, update.New)
		if purged == nil {
			purged = make(map[domain.VolumeKey]struct{})
		}
		purged[key] = struct{}{}
	}

	return purged, nil
}

func (b *WriteSet) withoutEphemeralVolumes(updates []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]) []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair] {
	if len(b.ephemeralAccounts) == 0 {
		return updates
	}
	filtered := make([]attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair], 0, len(updates))
	for _, update := range updates {
		if b.ephemeralAccounts[update.Key.AccountKey] == nil {
			filtered = append(filtered, update)
		}
	}

	return filtered
}

func (b *WriteSet) withEphemeralHistory(updates []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]) []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair] {
	if len(b.ephemeralAccounts) == 0 {
		return updates
	}

	return append(b.withoutEphemeralVolumes(updates), b.ephemeralVolumeUpdates...)
}

// Managed addresses can subsequently become TRANSIENT. Their final cell
// annotations still follow the established proposal-boundary transient flow.
func (b *WriteSet) proposalAnnotationVolumes(updates []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]) []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair] {
	if len(b.ephemeralAccounts) == 0 {
		return updates
	}
	filtered := make([]attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair], 0, len(updates))
	for _, update := range updates {
		if b.ephemeralAccounts[update.Key.AccountKey] == nil {
			filtered = append(filtered, update)

			continue
		}
		typ := accounttype.FindMatchingType(update.Key.Account, b.gatedLedgerTypes[update.Key.LedgerName].compiled)
		if typ != nil && typ.GetPersistence() == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT {
			filtered = append(filtered, update)
		}
	}

	return filtered
}
