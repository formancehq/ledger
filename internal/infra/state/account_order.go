package state

import (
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

// accountOrder stages one selected account's successful order. Selection and
// chart caching belong to accountLifecycle; all reads here retain the original
// order's coverage. Neither layer publishes shared cache or durable writes.
type accountOrder struct {
	lifecycle      *accountLifecycle
	scope          processing.Scope
	log            *commonpb.Log
	effects        *processing.AccountEffects
	date           *commonpb.Timestamp
	key            domain.AccountKey
	chart          []accounttype.CompiledType
	volumes        []domain.VolumeKey
	writesMetadata bool
	sentinelMode   bool
}

func (o *accountOrder) complete() domain.Describable {
	b, scope, log, effects, date := o.lifecycle, o.scope, o.log, o.effects, o.date
	key, chart, sentinelMode := o.key, o.chart, o.sentinelMode
	if err := scope.CheckCoverage(dal.SubAttrAccountIncarnation, key); err != nil {
		return domain.StoreFailure("checking ephemeral owner coverage", err)
	}
	if b.ephemeral == nil {
		b.ephemeral = &ephemeralIncarnations{accounts: make(map[domain.AccountKey]*ephemeralAccount), purged: make(map[domain.VolumeKey]attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair])}
	}
	account := b.ephemeral.accounts[key]
	if account == nil {
		account = &ephemeralAccount{volumes: make(map[domain.VolumeKey]ephemeralVolume), metadata: make(map[domain.MetadataKey]struct{})}
		b.ephemeral.accounts[key] = account
	}
	mode := commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL
	if matched := accounttype.FindMatchingType(key.Account, chart); matched != nil {
		mode = matched.GetPersistence()
	}
	first := b.firstUsages[key]
	if first == nil {
		first = date
	}
	_, ownerErr := b.derived.AccountIncarnations.Get(key)
	if ownerErr != nil && !errors.Is(ownerErr, domain.ErrNotFound) {
		return domain.StoreFailure("reading ephemeral owner", ownerErr)
	}
	if err := b.ensureAccountIncarnation(scope, key, mode, log.GetSequence(), o.writesMetadata, first, date); err != nil {
		return err
	}
	account.created = account.created || errors.Is(ownerErr, domain.ErrNotFound)
	part, updates, err := o.stageVolumes(account, mode)
	if err != nil {
		return err
	}
	for metadata := range effects.Metadata[key] {
		account.metadata[metadata] = struct{}{}
	}
	deltas := make(map[domain.AccountKey]incarnationVolumeDelta)
	accumulateIncarnationVolumeDeltas(deltas, part)
	closedBefore := len(b.closedAccounts)
	if err := b.adjustAccountIncarnationCounts(key, deltas[key]); err != nil {
		return domain.StoreFailure("updating ephemeral live cells", err)
	}
	b.ephemeral.logical = append(b.ephemeral.logical, updates...)
	if sentinelMode {
		b.ephemeral.persisted = append(b.ephemeral.persisted, part.kept...)
		b.ephemeral.persisted = append(b.ephemeral.persisted, part.purged...)
	}
	for _, update := range part.purged {
		b.ephemeral.purged[update.Key] = update
	}
	if len(b.closedAccounts) != closedBefore {
		for volume, cell := range account.volumes {
			delete(b.derived.Volumes.DirtyValues(), volume)
			delete(b.derived.Volumes.DirtyDeletions(), volume)
			cell.value, cell.persisted, cell.transientExempt = nil, false, false
			account.volumes[volume] = cell
		}
		for metadata := range account.metadata {
			delete(b.derived.AccountMetadata.DirtyValues(), metadata)
			delete(b.derived.AccountMetadata.DirtyDeletions(), metadata)
		}
		clear(account.metadata)
		delete(b.firstUsages, key)
	}
	if row, ok := b.derived.AccountIncarnations.DirtyValues()[key]; ok && account.created && row.GetPersistence() == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT && row.GetInsertedAt() == nil {
		hasMetadata := false
		for metadata := range account.metadata {
			if _, ok := b.derived.AccountMetadata.DirtyValues()[metadata]; ok {
				hasMetadata = true

				break
			}
		}
		if !hasMetadata {
			delete(b.derived.AccountIncarnations.DirtyValues(), key)
		}
	}
	o.annotate(part, len(b.closedAccounts) != closedBefore)

	return nil
}

func (o *accountOrder) stageVolumes(account *ephemeralAccount, mode commonpb.AccountTypePersistence) (volumePartitionResult, []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair], domain.Describable) {
	b, scope, effects, key := o.lifecycle, o.scope, o.effects, o.key
	part := volumePartitionResult{}
	var updates []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]
	keys := o.volumes
	slices.SortFunc(keys, compareVolumeKeys)
	for _, volume := range keys {
		if err := scope.CheckCoverage(dal.SubAttrVolume, volume); err != nil {
			return volumePartitionResult{}, nil, domain.StoreFailure("checking ephemeral volume coverage", err)
		}
		before, known := account.volumes[volume]
		write := effects.Volumes[volume]
		if write.After == nil {
			return volumePartitionResult{}, nil, domain.StoreFailure("finalizing volume effect", errors.New("invariant: successful volume effect has no final value"))
		}
		value := write.After
		if !known {
			before.value, before.persisted = write.Before, write.Before != nil
		}
		update := attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]{Key: volume, CanonicalKey: volume.Bytes(), New: value}
		if before.value != nil {
			update.Old = kv.Some(before.value)
		}
		identity, _, err := b.derived.accountCacheIdentity(key, update.CanonicalKey)
		if err != nil {
			return volumePartitionResult{}, nil, domain.StoreFailure("resolving ephemeral cache identity", err)
		}
		update.ID, update.Tag = identity.ID, identity.Tag
		// Logical counters can include earlier TRANSIENT activity without
		// an existing persisted cell. Counts/annotations use row presence.
		logical := update
		if !before.persisted {
			update.Old = kv.None[*raftcmdpb.VolumePair]()
		}
		transition := resolveOrderVolume(before, value, mode)
		after := transition.after
		switch transition.disposition {
		case volumeTransient:
			part.transient = append(part.transient, update)
		case volumePurged:
			part.purged = append(part.purged, update)
			b.derived.Volumes.Delete(volume)
		case volumeKept:
			part.kept = append(part.kept, update)
		default:
			return volumePartitionResult{}, nil, domain.StoreFailure("staging volume transition", errors.New("invariant: unknown volume disposition"))
		}
		wasPending := before.persistence == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT && !before.persisted && !isVolumeZeroBalance(before.value)
		isPending := after.persistence == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT && !after.persisted && !isVolumeZeroBalance(after.value)
		if wasPending && !isPending {
			if account.transientLive == 0 {
				return volumePartitionResult{}, nil, domain.StoreFailure("updating transient live cells", errors.New("invariant: transient live count underflow"))
			}
			account.transientLive--
		} else if !wasPending && isPending {
			account.transientLive++
		}
		// A transient overlay does not replace the durable row. Retain any
		// earlier deletion until a kept write actually supersedes it.
		if after.persisted {
			delete(b.ephemeral.purged, volume)
		}
		account.volumes[volume] = after
		updates = append(updates, logical)
	}

	return part, updates, nil
}

func (o *accountOrder) annotate(part volumePartitionResult, closed bool) {
	if apply := o.log.GetPayload().GetApply(); apply != nil {
		ledgerLog := apply.GetLog()
		for _, update := range part.purged {
			v := &commonpb.TouchedVolume{Account: update.Key.Account, Asset: update.Key.Asset, Color: update.Key.Color}
			if isNewVolumeUpdate(update) {
				ledgerLog.EphemeralVolumes = append(ledgerLog.EphemeralVolumes, v)
			} else {
				ledgerLog.PurgedVolumes = append(ledgerLog.PurgedVolumes, v)
			}
		}
		for _, update := range part.kept {
			if isNewVolumeUpdate(update) {
				ledgerLog.NewKeptVolumes = append(ledgerLog.NewKeptVolumes, &commonpb.TouchedVolume{Account: update.Key.Account, Asset: update.Key.Asset, Color: update.Key.Color})
			}
		}
		if closed {
			ledgerLog.PurgedAccounts = append(ledgerLog.PurgedAccounts, o.key.Account)
		}
	}
}
