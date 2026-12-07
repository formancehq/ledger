package auditreplay

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/cockroachdb/pebble/v2"

	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// newReversionWordReader consults only the isolated replay store. Reversions
// enter this store in the same commit as their logs and are never read from
// the replica snapshot under verification.
func newReversionWordReader(store dal.PebbleGetter) func(string, uint64) (uint64, error) {
	builder := dal.NewKeyBuilder()

	return func(ledger string, index uint64) (_ uint64, retErr error) {
		key := builder.PutZonePrefix(dal.ZonePerLedger, dal.SubPLReversions).
			PutLedgerNameFixed(ledger).
			PutUint64(index).
			Consume()
		data, closer, err := store.Get(key)
		if errors.Is(err, pebble.ErrNotFound) {
			return 0, nil
		}
		if err != nil {
			return 0, fmt.Errorf("reading replay reversion word %d for ledger %q: %w", index, ledger, err)
		}
		defer func() {
			retErr = errors.Join(retErr, closer.Close())
		}()
		if len(data) != 8 {
			return 0, fmt.Errorf("invalid replay reversion word %d for ledger %q: expected 8 bytes, got %d", index, ledger, len(data))
		}

		return binary.LittleEndian.Uint64(data), nil
	}
}
