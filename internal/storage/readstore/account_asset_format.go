package readstore

import (
	"errors"
	"fmt"

	"github.com/cockroachdb/pebble/v2"

	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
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

// WriteAccountAssetFormat records that both asset-first and account-first
// zones hold per-cell events.
func WriteAccountAssetFormat(batch *dal.WriteSession) error {
	return batch.SetBytes(AccountAssetFormatKey(), []byte{AccountAssetFormatCells})
}

// DeleteAccountAssetZone removes every ledger's account-by-asset rows.
func DeleteAccountAssetZone(batch *dal.WriteSession) error {
	start := []byte{PrefixAccountByAsset}
	if err := batch.DeleteRangeNoSync(start, IncrementBytes(start)); err != nil {
		return fmt.Errorf("deleting account-asset zone: %w", err)
	}
	start = []byte{PrefixAssetByAccount}
	if err := batch.DeleteRangeNoSync(start, IncrementBytes(start)); err != nil {
		return fmt.Errorf("deleting asset-account zone: %w", err)
	}

	return nil
}

// upgradeAccountAssetFormat brings the account-by-asset zone to per-cell events
// before the store serves a read. Rows written earlier record touches without
// color or eviction and cannot be converted: one batch deletes the whole zone,
// returns each live account-asset index to an initial build at a fresh version,
// drops its backfill cursor and writes the format marker. The index builder
// then schedules the backfill like a crash during CreateIndex, and queries
// report the index as building until it completes. Tombstoned indexes keep
// their high-water mark only. A store without any index only gets the marker.
func (s *Store) upgradeAccountAssetFormat() error {
	format, marked, err := ReadAccountAssetFormat(s.db)
	if err != nil {
		return err
	}
	if marked {
		if format != 1 && format != AccountAssetFormatCells {
			return fmt.Errorf("unsupported account-asset format %d", format)
		}
		if format == AccountAssetFormatCells {
			return nil
		}
	}

	entries, err := s.ReadAllIndexVersionStatesFrom(s.db)
	if err != nil {
		return fmt.Errorf("reading index version state: %w", err)
	}

	canonical := indexes.Canonical(indexes.AccountBuiltinID(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_ASSET))

	batch := s.NewBatch()
	if err := DeleteAccountAssetZone(batch); err != nil {
		return errors.Join(err, batch.Cancel())
	}

	rebuilt := 0
	for _, e := range entries {
		if e.CanonicalID != canonical || e.State.Tombstoned() {
			continue
		}
		if e.State.HighWater == ^uint32(0) {
			return errors.Join(fmt.Errorf("invariant: IndexVersionState high-water exhausted for %q/%s", e.LedgerName, canonical), batch.Cancel())
		}
		next := e.State.HighWater + 1
		state := IndexVersionState{PendingVersion: next, HighWater: next}
		if err := s.WriteIndexVersionState(batch, e.LedgerName, canonical, state); err != nil {
			return errors.Join(err, batch.Cancel())
		}
		cursor := BackfillBuiltinKey(e.LedgerName, BackfillKindAcctBuiltin, byte(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_ASSET))
		if err := s.DeleteBackfillProgressInBatch(batch, cursor); err != nil {
			return errors.Join(err, batch.Cancel())
		}
		rebuilt++
	}

	if err := WriteAccountAssetFormat(batch); err != nil {
		return errors.Join(err, batch.Cancel())
	}
	if err := batch.Commit(); err != nil {
		return fmt.Errorf("committing account-asset format upgrade: %w", err)
	}

	if rebuilt > 0 {
		s.logger.WithFields(map[string]any{"indexes": rebuilt}).
			Infof("Rebuilding account-asset indexes for per-cell membership")
	}

	return nil
}
