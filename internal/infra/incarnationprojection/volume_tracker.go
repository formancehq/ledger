package incarnationprojection

import (
	"errors"
	"fmt"
	"math/big"
	"path/filepath"

	"github.com/cockroachdb/pebble/v2"
	"github.com/holiman/uint256"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// volumeTracker holds the audit-derived current cells on disk. A checker run
// can cover millions of accounts without retaining their volumes in memory.
type volumeTracker struct{ db *pebble.DB }

type volumeTotals struct{ input, output *big.Int }

func newVolumeTracker(dir string) (*volumeTracker, error) {
	db, err := pebble.Open(filepath.Join(dir, "volumes"), &pebble.Options{DisableWAL: true})
	if err != nil {
		return nil, err
	}

	return &volumeTracker{db: db}, nil
}

func (t *volumeTracker) close() error { return t.db.Close() }

func (t *volumeTracker) get(key domain.VolumeKey) (*volumeTotals, error) {
	data, closer, err := t.db.Get(key.Bytes())
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = closer.Close() }()
	var pair raftcmdpb.VolumePair
	if err := pair.UnmarshalVT(data); err != nil {
		return nil, fmt.Errorf("decoding replay volume: %w", err)
	}

	return &volumeTotals{input: pair.GetInput().ToBigInt(), output: pair.GetOutput().ToBigInt()}, nil
}

func (t *volumeTracker) set(key domain.VolumeKey, value *volumeTotals) error {
	var input, output uint256.Int
	input.SetFromBig(value.input)
	output.SetFromBig(value.output)
	pair := &raftcmdpb.VolumePair{Input: commonpb.NewUint256(&input), Output: commonpb.NewUint256(&output)}
	data, err := pair.MarshalVT()
	if err != nil {
		return err
	}

	return t.db.Set(key.Bytes(), data, pebble.NoSync)
}

func (t *volumeTracker) delete(key domain.VolumeKey) error {
	return t.db.Delete(key.Bytes(), pebble.NoSync)
}

func (t *volumeTracker) deleteAccount(key domain.AccountKey) error {
	prefix := append(key.Bytes(), dal.CanonicalKeySepVolume)

	return t.db.DeleteRange(prefix, dal.PrefixUpperBound(prefix), pebble.NoSync)
}

func (t *volumeTracker) deleteLedger(ledger string) error {
	prefix := (domain.AccountKey{LedgerName: ledger}).Bytes()

	return t.db.DeleteRange(prefix, dal.PrefixUpperBound(prefix), pebble.NoSync)
}

func (t *volumeTracker) liveCount(key domain.AccountKey) (uint64, error) {
	prefix := append(key.Bytes(), dal.CanonicalKeySepVolume)
	iter, err := t.db.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: dal.PrefixUpperBound(prefix)})
	if err != nil {
		return 0, err
	}
	defer func() { _ = iter.Close() }()
	var count uint64
	for iter.First(); iter.Valid(); iter.Next() {
		var pair raftcmdpb.VolumePair
		if err := pair.UnmarshalVT(iter.Value()); err != nil {
			return 0, err
		}
		if pair.GetInput().ToBigInt().Cmp(pair.GetOutput().ToBigInt()) != 0 {
			count++
		}
	}

	return count, iter.Error()
}
