package state

import (
	"cmp"
	"errors"
	"slices"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func sortTouchedVolumes(cells []*commonpb.TouchedVolume) {
	slices.SortFunc(cells, func(a, b *commonpb.TouchedVolume) int {
		return cmp.Or(cmp.Compare(a.GetAccount(), b.GetAccount()), cmp.Compare(a.GetAsset(), b.GetAsset()), cmp.Compare(a.GetColor(), b.GetColor()))
	})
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
