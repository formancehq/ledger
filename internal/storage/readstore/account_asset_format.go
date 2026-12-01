package readstore

import (
	"errors"
	"fmt"

	"github.com/cockroachdb/pebble/v2"

	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// ReadAccountAssetFormat returns the account-by-asset format marker. A missing
// marker reports (0, false, nil): the zone predates per-cell events.
func ReadAccountAssetFormat(reader dal.PebbleGetter) (byte, bool, error) {
	value, closer, err := reader.Get(AccountAssetFormatKey())
	if errors.Is(err, pebble.ErrNotFound) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("reading account-asset format: %w", err)
	}
	defer func() { _ = closer.Close() }()

	if len(value) != 1 {
		return 0, false, fmt.Errorf("malformed account-asset format marker %x", value)
	}

	return value[0], true, nil
}

// WriteAccountAssetFormat records that the 0x0C zone holds per-cell events.
func WriteAccountAssetFormat(batch *dal.WriteSession) error {
	return batch.SetBytes(AccountAssetFormatKey(), []byte{AccountAssetFormatCells})
}

// DeleteAccountAssetZone removes every ledger's account-by-asset rows.
func DeleteAccountAssetZone(batch *dal.WriteSession) error {
	start := []byte{PrefixAccountByAsset}
	if err := batch.DeleteRangeNoSync(start, IncrementBytes(start)); err != nil {
		return fmt.Errorf("deleting account-asset zone: %w", err)
	}

	return nil
}

// markEmptyStoreAccountAssetFormat stamps a store that holds no key yet: it
// starts in the per-cell format, so no rebuild is due. A store that already
// holds keys keeps its marker, or lacks it until the index builder rebuilds the
// zone.
func markEmptyStoreAccountAssetFormat(db *pebble.DB) error {
	iter, err := db.NewIter(nil)
	if err != nil {
		return fmt.Errorf("probing read store for keys: %w", err)
	}
	empty := !iter.First()
	if err := errors.Join(iter.Error(), iter.Close()); err != nil {
		return fmt.Errorf("probing read store for keys: %w", err)
	}
	if !empty {
		return nil
	}

	if err := db.Set(AccountAssetFormatKey(), []byte{AccountAssetFormatCells}, pebble.NoSync); err != nil {
		return fmt.Errorf("writing account-asset format marker: %w", err)
	}

	return nil
}
