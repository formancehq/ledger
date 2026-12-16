package state

import (
	"errors"
	"slices"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/pkg/kv"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

type operationState struct{}

func (b *WriteSet) beginOperation() {
	b.operation = &operationState{}
	b.Derived.Volumes.BeginOperation()
	b.Derived.AccountMetadata.BeginOperation()
	if b.operationTypes == nil {
		b.operationTypes = make(map[domain.VolumeKey]gatedLedgerType)
		b.operationTransient = make(map[domain.VolumeKey]bool)
		b.operationPersisted = make(map[domain.VolumeKey]bool)
	}
	if b.accountVolumeKeys == nil {
		b.accountVolumeKeys = make(map[domain.AccountKey]map[domain.VolumeKey]struct{})
		b.accountMetadataKeys = make(map[domain.AccountKey]map[domain.MetadataKey]struct{})
	}
}

func (b *WriteSet) operationBase(key domain.VolumeKey) (*raftcmdpb.VolumePair, error) {
	if b.operation != nil {
		value, present, deleted := b.Derived.Volumes.OperationPrevious(key)
		if deleted {
			return nil, domain.ErrNotFound
		}
		if present {
			return value, nil
		}
	}

	return b.Derived.Volumes.GetBase(key)
}

// FinalizeOperation publishes lifetime transitions only into the proposal overlay.
// Merge remains the sole gate that publishes these changes into the parent cache.
func (b *WriteSet) FinalizeOperation(scope processing.Scope, log *commonpb.Log) domain.Describable {
	volumes, volumeDeletions := b.Derived.Volumes.OperationOverlay()
	metadata, deletions := b.Derived.AccountMetadata.OperationOverlay()
	allVolumes, allVolumeDeletions := b.Derived.Volumes.ExchangeOverlay(volumes, volumeDeletions)
	allMetadata, allDeletions := b.Derived.AccountMetadata.ExchangeOverlay(metadata, deletions)
	defer func() {
		b.Derived.Volumes.ExchangeOverlay(allVolumes, allVolumeDeletions)
		b.Derived.AccountMetadata.ExchangeOverlay(allMetadata, allDeletions)
	}()
	for key := range volumes {
		if b.accountVolumeKeys[key.AccountKey] == nil {
			b.accountVolumeKeys[key.AccountKey] = make(map[domain.VolumeKey]struct{})
		}
		b.accountVolumeKeys[key.AccountKey][key] = struct{}{}
	}
	for key := range metadata {
		if b.accountMetadataKeys[key.AccountKey] == nil {
			b.accountMetadataKeys[key.AccountKey] = make(map[domain.MetadataKey]struct{})
		}
		b.accountMetadataKeys[key.AccountKey][key] = struct{}{}
	}
	for key := range deletions {
		delete(b.accountMetadataKeys[key.AccountKey], key)
	}
	updates := make([]attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair], 0, len(volumes))
	keys := make([]domain.VolumeKey, 0, len(volumes))
	for key := range volumes {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, compareVolumeKeys)
	for _, key := range keys {
		value := volumes[key]
		if err := scope.CheckCoverage(dal.SubAttrVolume, key); err != nil {
			return domain.StoreFailure("checking operation volume coverage", err)
		}
		if err := scope.CheckCoverage(dal.SubAttrAccountIncarnation, key.AccountKey); err != nil {
			return domain.StoreFailure("checking operation owner coverage", err)
		}
		old, err := b.operationBase(key)
		if err != nil && !errors.Is(err, domain.ErrNotFound) {
			return domain.StoreFailure("reading operation volume base", err)
		}
		update := attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]{Key: key, New: value, CanonicalKey: key.AppendBytes(nil)}
		if err == nil && old != nil {
			update.Old = kv.Some(old)
		}
		updates = append(updates, update)
	}
	b.finalizingOperation = true
	validationErr := b.ValidateTransientVolumes(scope)
	defer func() { b.finalizingOperation = false }()
	if validationErr != nil {
		return validationErr
	}
	if err := b.ensureAccountIncarnations(scope, log.GetSequence()); err != nil {
		return err
	}
	if err := b.validateEphemeralMetadata(scope); err != nil {
		return err
	}
	for key := range volumes {
		b.operationTypes[key] = b.gatedLedgerTypes[key.LedgerName]
	}
	part, err := b.partitionVolumes(updates)
	if err != nil {
		return domain.StoreFailure("partitioning operation volumes", err)
	}
	closedBefore := len(b.closedAccounts)
	countPart := part
	countPart.kept = append([]attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair](nil), part.kept...)
	for i := range countPart.kept {
		if b.operationTransient[countPart.kept[i].Key] {
			countPart.kept[i].Old = kv.None[*raftcmdpb.VolumePair]()
		}
	}
	if err := b.adjustIncarnationVolumeCounts(countPart); err != nil {
		return domain.StoreFailure("adjusting operation incarnations", err)
	}
	for key := range deletions {
		row, err := b.Derived.AccountIncarnations.Get(key.AccountKey)
		if err != nil && !errors.Is(err, domain.ErrNotFound) {
			return domain.StoreFailure("checking transient metadata owner", err)
		}
		if err == nil && row.GetPersistence() == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT && row.GetInsertedAt() == nil && row.GetBirthSequence() >= b.fsm.State.NextSequenceID && len(b.accountMetadataKeys[key.AccountKey]) == 0 {
			b.Derived.AccountIncarnations.Delete(key.AccountKey)
		}
	}
	b.operationUpdates = append(b.operationUpdates, updates...)
	b.operationParts = append(b.operationParts, countPart)
	for _, update := range part.transient {
		b.operationTransient[update.Key] = true
		b.operationPersisted[update.Key] = false
	}
	for _, update := range part.kept {
		b.operationPersisted[update.Key] = true
		b.operationTransient[update.Key] = false
	}
	for _, update := range part.purged {
		b.operationPersisted[update.Key] = false
		b.operationTransient[update.Key] = false
	}
	ledgerLog := log.GetPayload().GetApply().GetLog()
	if ledgerLog != nil {
		ephemeral, draining := splitPurged(part.purged)
		slots := b.volumes.Slots()
		index := b.volumes.slot
		if index >= 0 {
			ledgerLog.PurgedVolumes = operationTouched(slots, draining, index)
			ledgerLog.EphemeralVolumes = operationTouched(slots, ephemeral, index)
			ledgerLog.NewKeptVolumes = operationTouched(slots, makeNewKeptKeySet(countPart.kept), index)
		}
	}
	for _, update := range part.purged {
		delete(allVolumes, update.Key)
		allVolumeDeletions[update.Key] = struct{}{}
	}
	for _, closed := range b.closedAccounts[closedBefore:] {
		if ledgerLog != nil {
			ledgerLog.PurgedAccounts = append(ledgerLog.PurgedAccounts, closed.Account)
		}
		for key := range b.accountVolumeKeys[closed.AccountKey] {
			b.operationPersisted[key] = false
			b.operationTransient[key] = false
			delete(allVolumes, key)
			allVolumeDeletions[key] = struct{}{}
		}
		for key := range b.accountMetadataKeys[closed.AccountKey] {
			delete(allMetadata, key)
			delete(allDeletions, key)
		}
		delete(b.accountVolumeKeys, closed.AccountKey)
		delete(b.accountMetadataKeys, closed.AccountKey)
	}

	return nil
}

func operationTouched(slots [][]domain.VolumeKey, keys map[volumeSetKey]struct{}, index int) []*commonpb.TouchedVolume {
	if index >= len(slots) {
		return nil
	}
	byLog := buildTouchedByLog([][]domain.VolumeKey{slots[index]}, keys)
	if len(byLog) == 0 {
		return nil
	}

	return byLog[0]
}
