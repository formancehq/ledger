package state

import (
	"errors"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// completeRawOrder adapts raw-store fixtures to explicit business effects.
// Production processors capture their effects before staging writes.
func completeRawOrder(ws *WriteSet, scope processing.Scope, log *commonpb.Log) domain.Describable {
	effects := &processing.AccountEffects{}
	slot := ws.volumes.slot
	if slot < len(ws.volumes.slots) && slot >= 0 {
		for _, key := range ws.volumes.slots[slot] {
			before, err := ws.Derived.Volumes.GetBase(key)
			if err != nil && !errors.Is(err, domain.ErrNotFound) {
				return domain.StoreFailure("reading test base volume", err)
			}
			after, err := ws.Derived.Volumes.Get(key)
			if err != nil {
				return domain.StoreFailure("reading test volume", err)
			}
			if effects.Volumes == nil {
				effects.Volumes = make(map[domain.VolumeKey]processing.VolumeEffect)
			}
			effects.Volumes[key] = processing.VolumeEffect{Before: before, After: after}
		}
	}

	return ws.CompleteOrder(scope, nil, log, effects)
}
