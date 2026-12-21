package state

import (
	"cmp"
	"errors"
	"maps"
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

// accountClosure records the range deletion and its position for the
// annotation and post-commit verification passes.
type accountClosure struct {
	domain.AccountKey

	orderIndex int
}

// orderAccountState holds the current lifetime and the covered base for each
// touched volume. A later chart change can reclassify these writes without
// reading any attribute declared only by an earlier order.
type orderAccountState struct {
	current        *commonpb.AccountIncarnation
	hadOwner       bool
	firstUsage     *commonpb.Timestamp
	volumes        map[domain.VolumeKey]orderVolumeState
	metadata       bool
	metadataFields map[string]struct{}
}

type orderVolumeState struct {
	base       kv.Optional[*raftcmdpb.VolumePair]
	kept, live bool
}

func (b *WriteSet) FinalizeAccountOrder(scope processing.Scope, orderIndex int, log *commonpb.Log) domain.Describable {
	apply := log.GetPayload().GetApply()
	if apply == nil {
		return nil
	}
	ledger, data := apply.GetLedgerName(), apply.GetLog().GetData()
	date := b.Date
	touched := make(map[domain.AccountKey]*commonpb.Timestamp)
	domain.VisitAccountWrites(data, date, func(address string, at *commonpb.Timestamp) {
		key := domain.AccountKey{LedgerName: ledger, Account: address}
		if current := touched[key]; current == nil || at.GetData() < current.GetData() {
			touched[key] = at
		}
	})
	chartChanged := data.GetAddedAccountType() != nil || data.GetRemovedAccountType() != nil
	if chartChanged {
		for key, account := range b.orderAccounts {
			if key.LedgerName == ledger {
				touched[key] = account.firstUsage
			}
		}
	}
	if len(touched) == 0 {
		return nil
	}
	chart, chartKnown := b.orderAccountCharts[ledger]
	if chartChanged || !chartKnown {
		info, err := scope.Ledgers().Get(domain.LedgerKey{Name: ledger})
		if err != nil {
			return domain.StoreFailure("loading ledger for account order", err)
		}
		chart = accounttype.CompileTypesReader(info.GetAccountTypes())
		if b.orderAccountCharts == nil {
			b.orderAccountCharts = make(map[string][]accounttype.CompiledType)
		}
		b.orderAccountCharts[ledger] = chart
	}
	if b.orderAccounts == nil {
		b.orderAccounts = make(map[domain.AccountKey]*orderAccountState)
	}

	keys := make([]domain.AccountKey, 0, len(touched))
	for key := range touched {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(a, c domain.AccountKey) int { return cmp.Compare(a.Account, c.Account) })

	byAccount := make(map[domain.AccountKey][]domain.VolumeKey)
	slots := b.volumes.Slots()
	if orderIndex < len(slots) {
		for _, volume := range slots[orderIndex] {
			byAccount[volume.AccountKey] = append(byAccount[volume.AccountKey], volume)
		}
	}
	for _, key := range keys {
		account := b.orderAccounts[key]
		volumes := byAccount[key]
		if account == nil || len(volumes) != 0 {
			if err := scope.CheckCoverage(dal.SubAttrAccountIncarnation, key); err != nil {
				return domain.StoreFailure("checking account incarnation coverage", err)
			}
		}
		if account == nil {
			current, err := b.Derived.AccountIncarnations.Get(key)
			if err != nil && !errors.Is(err, domain.ErrNotFound) {
				return domain.StoreFailure("reading account incarnation", err)
			}
			account = &orderAccountState{
				current: current, hadOwner: current != nil,
				volumes: make(map[domain.VolumeKey]orderVolumeState),
			}
			b.orderAccounts[key] = account
		}
		if at := touched[key]; account.firstUsage == nil || at.GetData() < account.firstUsage.GetData() {
			account.firstUsage = at
		}
		account.captureMetadata(data, key.Account)
		if chartChanged {
			volumes = slices.Collect(maps.Keys(account.volumes))
			slices.SortFunc(volumes, compareVolumeKeys)
		}

		persistence := commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL
		if matched := accounttype.FindMatchingType(key.Account, chart); matched != nil {
			persistence = matched.GetPersistence()
		}
		next, err := processing.AccountIncarnationAtWrite(account.current, persistence, account.metadata, date, account.firstUsage, log.GetSequence())
		if err != nil {
			return domain.StoreFailure("opening account incarnation", err)
		}

		var rowDelta, liveDelta int64
		for _, volume := range volumes {
			previous, found := account.volumes[volume]
			if !found {
				if err := scope.CheckCoverage(dal.SubAttrVolume, volume); err != nil {
					return domain.StoreFailure("checking account volume coverage", err)
				}
				base, err := b.Derived.Volumes.GetBase(volume)
				if err != nil && !errors.Is(err, domain.ErrNotFound) {
					return domain.StoreFailure("reading account volume base", err)
				}
				if base != nil {
					previous = orderVolumeState{
						base: kv.Some(base), kept: true, live: !isVolumeZeroBalance(base),
					}
				}
			}
			current := b.Derived.Volumes.DirtyValues()[volume]
			newLive := !isVolumeZeroBalance(current) && (persistence != commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT || previous.base.IsDefined())
			kept := persistence == commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL || newLive
			rowDelta += presenceDelta(previous.kept, kept)
			liveDelta += presenceDelta(previous.live, newLive)
			account.volumes[volume] = orderVolumeState{base: previous.base, kept: kept, live: newLive}
		}
		if next == nil {
			continue
		}
		next, err = processing.AccountIncarnationAfterVolumes(next, rowDelta, liveDelta)
		if err != nil {
			return domain.StoreFailure("counting account incarnation volumes", err)
		}
		if next == nil {
			b.closeAccountAtOrder(key, account, orderIndex, apply.GetLog())

			continue
		}
		if next != account.current {
			b.Derived.AccountIncarnations.Put(key, next)
			account.current = next
		}
	}

	return nil
}

func presenceDelta(before, after bool) int64 {
	if before == after {
		return 0
	}
	if after {
		return 1
	}

	return -1
}

func (account *orderAccountState) captureMetadata(data *commonpb.LedgerLogPayload, address string) {
	add := func(values map[string]*commonpb.MetadataValue) {
		for key := range values {
			if account.metadataFields == nil {
				account.metadataFields = make(map[string]struct{})
			}
			account.metadataFields[key] = struct{}{}
			account.metadata = true
		}
	}
	add(data.GetCreatedTransaction().GetAccountMetadata()[address].GetValues())
	add(data.GetAccountMetadataUpdated().GetAccountMetadata()[address].GetValues())
	if save := data.GetSavedMetadata(); save.GetTarget().GetAccount().GetAddr() == address {
		add(save.GetMetadata())
	}
	if deleted := data.GetDeletedMetadata(); deleted.GetTarget().GetAccount().GetAddr() == address && deleted != nil {
		if account.metadataFields == nil {
			account.metadataFields = make(map[string]struct{})
		}
		account.metadataFields[deleted.GetKey()] = struct{}{}
	}
}

func (b *WriteSet) closeAccountAtOrder(key domain.AccountKey, account *orderAccountState, orderIndex int, log *commonpb.LedgerLog) {
	b.Derived.AccountIncarnations.Delete(key)
	b.closedAccounts = append(b.closedAccounts, accountClosure{AccountKey: key, orderIndex: orderIndex})
	delete(b.orderAccounts, key)
	log.PurgedAccounts = append(log.PurgedAccounts, key.Account)

	volumes := make([]domain.VolumeKey, 0, len(account.volumes))
	for volume := range account.volumes {
		volumes = append(volumes, volume)
	}
	slices.SortFunc(volumes, compareVolumeKeys)
	for _, volume := range volumes {
		base := account.volumes[volume].base
		b.retiredVolumeUpdates = append(b.retiredVolumeUpdates, attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]{
			Key: volume, Old: base, New: b.Derived.Volumes.DirtyValues()[volume],
		})
		delete(b.Derived.Volumes.DirtyValues(), volume)
		touched := &commonpb.TouchedVolume{Account: key.Account, Asset: volume.Asset, Color: volume.Color}
		if base.IsDefined() {
			log.PurgedVolumes = append(log.PurgedVolumes, touched)
		} else {
			log.EphemeralVolumes = append(log.EphemeralVolumes, touched)
		}
	}
	for field := range account.metadataFields {
		metadata := domain.MetadataKey{AccountKey: key, Key: field}
		delete(b.Derived.AccountMetadata.DirtyValues(), metadata)
		delete(b.Derived.AccountMetadata.DirtyDeletions(), metadata)
	}
}

// discardUnusedTransientOwners drops provenance-only owners created by this
// proposal when their metadata has already been deleted within the proposal.
func (b *WriteSet) discardUnusedTransientOwners() {
	for key, account := range b.orderAccounts {
		if account.hadOwner || account.current == nil ||
			account.current.GetPersistence() != commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT ||
			account.current.GetInsertedAt() != nil {
			continue
		}
		hasMetadata := false
		for field := range account.metadataFields {
			if _, found := b.Derived.AccountMetadata.DirtyValues()[domain.MetadataKey{AccountKey: key, Key: field}]; found {
				hasMetadata = true

				break
			}
		}
		if !hasMetadata {
			b.Derived.AccountIncarnations.Delete(key)
		}
	}
}
