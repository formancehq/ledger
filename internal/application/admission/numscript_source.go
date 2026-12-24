package admission

import (
	"math/big"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing/numscript"
	"github.com/formancehq/ledger/v3/internal/infra/plan"
)

// admissionValueSource layers preceding orders' effects over the pinned batch
// view and feeds values through the projections shared with the FSM.
// Absent volumes resolve to a zero balance (a fresh account); absent metadata
// resolves to "not present". The preparation journal records these observations
// for verification by the FSM.
type admissionValueSource struct {
	view       *preparationView
	ledgerName string
	effects    *batchEffects
	needs      *plan.Coverage
}

func (s *admissionValueSource) Balance(account, asset, color string) (*big.Int, error) {
	// #1560 (EN-1406) threads color: a colored balance read resolves its own
	// segregated (account, asset, color) volume bucket (scope-qualified reads are
	// still rejected upstream via domain.ErrScopedBalanceUnsupported). The
	// batch-effects lookup below is keyed by the same colored VolumeKey.
	key := domain.NewVolumeKey(s.ledgerName, account, asset, color)
	if s.needs != nil {
		addVolumeNeed(s.needs, key.LedgerName, key.Account, key.Asset, key.Color)
	}

	snapshot, err := s.view.snapshot()
	if err != nil {
		return nil, err
	}

	vol, err := s.view.admission.attrs.Volume.Get(snapshot, key.Bytes())
	if err != nil {
		return nil, err
	}

	balance := numscript.BalanceFromVolume(vol.AsReader())
	if balance == nil {
		balance = new(big.Int)
	}

	// Layer earlier same-batch orders' net effect on this volume.
	if s.effects != nil {
		if delta, ok := s.effects.volumeDeltas[key]; ok {
			balance.Add(balance, &delta.Input)
			balance.Sub(balance, &delta.Output)
		}
	}

	return balance, nil
}

func (s *admissionValueSource) Metadata(account, key string) (string, bool, error) {
	metaKey := domain.MetadataKey{
		AccountKey: domain.AccountKey{LedgerName: s.ledgerName, Account: account},
		Key:        key,
	}

	if s.needs != nil {
		addAccountMetadataNeed(s.needs, metaKey.LedgerName, metaKey.Account, metaKey.Key)
	}

	// An earlier same-batch order's metadata mutation wins over the pre-batch
	// snapshot (EN-1406 P1-1): a set returns its value as present, a delete
	// resolves the key as absent even if the snapshot still holds a value.
	if s.effects != nil {
		if write, ok := s.effects.metadataWrites[metaKey]; ok {
			if write.deleted {
				return "", false, nil
			}

			return write.value, true, nil
		}
	}

	snapshot, err := s.view.snapshot()
	if err != nil {
		return "", false, err
	}

	value, err := s.view.admission.attrs.Metadata.Get(snapshot, metaKey.Bytes())
	if err != nil {
		return "", false, err
	}

	observed, present := numscript.MetadataObservation(value)

	return observed, present, nil
}
