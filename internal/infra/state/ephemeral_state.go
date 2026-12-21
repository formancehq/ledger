package state

import (
	"errors"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/pkg/kv"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// ephemeralAccountWrites retains only publication bookkeeping; processing owns
// the borrowed cell/metadata maps and decides every order-level transition.
type ephemeralAccountWrites struct {
	volumes      map[domain.VolumeKey]*raftcmdpb.VolumePair
	metadata     map[domain.MetadataKey]struct{}
	closureIndex int
}

func (b *WriteSet) ReadEphemeralOrder(scope processing.Scope, accounts []processing.EphemeralAccountRead) ([]processing.EphemeralAccountInput, error) {
	positions := make(map[domain.AccountKey]int, len(accounts))
	inputs := make([]processing.EphemeralAccountInput, len(accounts))
	for i, account := range accounts {
		positions[account.Key] = i
		inputs[i].Key = account.Key
		if err := scope.CheckCoverage(dal.SubAttrAccountIncarnation, account.Key); err != nil {
			return nil, err
		}
		row, err := b.Derived.AccountIncarnations.Get(account.Key)
		if err != nil && !errors.Is(err, domain.ErrNotFound) {
			return nil, err
		}
		inputs[i].Incarnation = row
		if account.Initial {
			inputs[i].FirstUsage = b.firstUsages[account.Key]
		}
	}
	seen := make(map[domain.VolumeKey]struct{})
	readVolume := func(key domain.VolumeKey) error {
		i, wanted := positions[key.AccountKey]
		if !wanted {
			return nil
		}
		if _, duplicate := seen[key]; duplicate {
			return nil
		}
		seen[key] = struct{}{}
		old, known := accounts[i].KnownVolumes[key]
		if !known {
			if err := scope.CheckCoverage(dal.SubAttrVolume, key); err != nil {
				return err
			}
			var err error
			old, err = b.Derived.Volumes.GetBase(key)
			if err != nil && !errors.Is(err, domain.ErrNotFound) {
				return err
			}
		}
		current := b.Derived.Volumes.DirtyValues()[key]
		if current == nil {
			return errors.New("invariant: successful order volume write is absent")
		}
		inputs[i].Volumes = append(inputs[i].Volumes, processing.EphemeralVolumeChange{Key: key, Old: old, New: current})

		return nil
	}
	slots := b.volumes.Slots()
	if b.volumes.slot >= 0 && b.volumes.slot < len(slots) {
		for _, key := range slots[b.volumes.slot] {
			if err := readVolume(key); err != nil {
				return nil, err
			}
		}
	}
	// A chart change can convert earlier pending writes. Read only the
	// proposal overlay; never enumerate an account's stored attributes.
	for i, account := range accounts {
		if !account.Initial || !b.ephemeralChartChanges[account.Key.LedgerName] {
			continue
		}
		for key := range b.Derived.Volumes.DirtyValues() {
			if key.AccountKey == account.Key {
				if err := readVolume(key); err != nil {
					return nil, err
				}
			}
		}
		for key := range b.Derived.AccountMetadata.DirtyValues() {
			if key.AccountKey == account.Key {
				inputs[i].Metadata = append(inputs[i].Metadata, key)
			}
		}
	}

	return inputs, nil
}

func (b *WriteSet) StageEphemeralAccount(effect processing.EphemeralAccountEffect) {
	if b.ephemeralAccounts == nil {
		b.ephemeralAccounts = make(map[domain.AccountKey]*ephemeralAccountWrites)
	}
	writes := b.ephemeralAccounts[effect.Key]
	if writes == nil {
		writes = &ephemeralAccountWrites{closureIndex: -1}
		b.ephemeralAccounts[effect.Key] = writes
	}
	if effect.Opened && writes.closureIndex >= 0 {
		b.closedAccounts[writes.closureIndex].reopened = true
	}
	for _, change := range effect.Changes {
		update := attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]{Key: change.Key, CanonicalKey: change.Key.Bytes(), New: change.New}
		if change.Old != nil {
			update.Old = kv.Some(change.Old)
		}
		identity := attributes.MakeIncarnationCacheKey(attributes.KeyIdentity(update.CanonicalKey), effect.Incarnation.GetBirthSequence())
		update.ID, update.Tag = identity.ID, identity.Tag
		b.ephemeralVolumeUpdates = append(b.ephemeralVolumeUpdates, update)
		if change.Purged {
			b.Derived.Volumes.Delete(change.Key)
		}
	}
	writes.volumes, writes.metadata = effect.Volumes, effect.Metadata
	if !effect.Closed {
		b.Derived.AccountIncarnations.Put(effect.Key, effect.Incarnation)

		return
	}
	b.Derived.AccountIncarnations.Delete(effect.Key)
	b.closedAccounts = append(b.closedAccounts, accountClosure{AccountKey: effect.Key, perOrder: true})
	writes.closureIndex = len(b.closedAccounts) - 1
	for key := range effect.Volumes {
		delete(b.Derived.Volumes.DirtyValues(), key)
		delete(b.Derived.Volumes.DirtyDeletions(), key)
	}
	for key := range effect.Metadata {
		delete(b.Derived.AccountMetadata.DirtyValues(), key)
		delete(b.Derived.AccountMetadata.DirtyDeletions(), key)
	}
	writes.volumes, writes.metadata = nil, nil
	delete(b.firstUsages, effect.Key)
}

var _ processing.EphemeralState = (*WriteSet)(nil)
