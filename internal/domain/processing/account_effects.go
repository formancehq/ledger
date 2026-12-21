package processing

import (
	"errors"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// AccountEffects describes the account mutations of one order. Processors own
// capture; completion consumes successful effects only. A skipped order drops
// these effects together with its staged writes.
type AccountEffects struct {
	// Selective capture is configured from the covered ledger chart before dispatch.
	// An unconfigured collection remains useful to raw writers and recovery fixtures.
	selective  bool
	candidates []accounttype.CompiledType

	Volumes  map[domain.VolumeKey]VolumeEffect
	Metadata map[domain.AccountKey]map[domain.MetadataKey]MetadataEffect
}

// VolumeEffect retains actual row presence and the first and final cell values.
// A temporary zero within one order does not become an order boundary.
type VolumeEffect struct {
	Before, After *raftcmdpb.VolumePair
}

// MetadataEffect records whether the latest mutation deletes the metadata key.
type MetadataEffect struct {
	Deleted bool
}

func (e *AccountEffects) captureBefore(key domain.VolumeKey, value raftcmdpb.VolumePairReader) {
	if !e.tracks(key.AccountKey) {
		return
	}
	if _, found := e.Volumes[key]; found {
		return
	}
	if e.Volumes == nil {
		e.Volumes = make(map[domain.VolumeKey]VolumeEffect)
	}
	var before *raftcmdpb.VolumePair
	if value != nil {
		before = value.Mutate()
	}
	e.Volumes[key] = VolumeEffect{Before: before}
}

// PutVolume captures a cell's prior state once, then stages its latest value.
// Posting processors capture through their existing covered read so this helper
// does not add another read on that path. Generic attribute Put stays read-free.
func (e *AccountEffects) PutVolume(scope Scope, key domain.VolumeKey, value *raftcmdpb.VolumePair) error {
	if e.tracks(key.AccountKey) {
		if _, known := e.Volumes[key]; !known {
			prior, err := scope.Volumes().Get(key)
			if err != nil && !errors.Is(err, domain.ErrNotFound) {
				return err
			}
			e.captureBefore(key, prior)
		}
		effect := e.Volumes[key]
		effect.After = value.CloneVT()
		e.Volumes[key] = effect
	}
	scope.Volumes().Put(key, value)

	return nil
}

// readVolumeForUpdate preserves absent-row evidence before zero synthesis.
func readVolumeForUpdate(scope Scope, key domain.VolumeKey, effects *AccountEffects) (raftcmdpb.VolumePairReader, error) {
	value, err := scope.Volumes().Get(key)
	if err != nil && !errors.Is(err, domain.ErrNotFound) {
		return nil, err
	}
	effects.captureBefore(key, value)
	if errors.Is(err, domain.ErrNotFound) {
		return zeroVolumePair.AsReader(), nil
	}

	return value, nil
}

// PutMetadata stages a write and records the touched metadata key.
func (e *AccountEffects) PutMetadata(scope Scope, key domain.MetadataKey, value *commonpb.MetadataValue) {
	scope.AccountMetadata().Put(key, value)
	e.recordMetadata(key, MetadataEffect{})
}

// DeleteMetadata records only deletions successfully staged through coverage.
func (e *AccountEffects) DeleteMetadata(scope Scope, key domain.MetadataKey) error {
	if err := scope.AccountMetadata().Delete(key); err != nil {
		return err
	}
	e.recordMetadata(key, MetadataEffect{Deleted: true})

	return nil
}

func (e *AccountEffects) recordMetadata(key domain.MetadataKey, effect MetadataEffect) {
	if !e.tracks(key.AccountKey) {
		return
	}
	if e.Metadata == nil {
		e.Metadata = make(map[domain.AccountKey]map[domain.MetadataKey]MetadataEffect)
	}
	if e.Metadata[key.AccountKey] == nil {
		e.Metadata[key.AccountKey] = make(map[domain.MetadataKey]MetadataEffect)
	}
	e.Metadata[key.AccountKey][key] = effect
}

// tracks selects conservative lifetime candidates, including hidden fallbacks
// and types introduced later in the proposal. Ordinary writes still reach Scope.
func (e *AccountEffects) tracks(key domain.AccountKey) bool {
	if e == nil {
		return false
	}

	return !e.selective || accounttype.FindMatchingType(key.Account, e.candidates) != nil
}
