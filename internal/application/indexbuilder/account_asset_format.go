package indexbuilder

import (
	"errors"
	"fmt"

	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

// upgradeAccountAssetFormat rebuilds the account-asset indexes of a read store
// written before per-cell events. Its rows record touches without color or
// eviction, so they cannot be converted: one batch deletes the whole zone,
// returns each live account-asset index to an initial build at a fresh
// version, drops its backfill cursor and writes the format marker. Boot then
// schedules the backfill like a crash during CreateIndex, and queries report
// the index as building until it completes. Tombstoned indexes keep their
// high-water mark only. The read store is node-local, so no Raft entry or
// index definition changes.
func (b *Builder) upgradeAccountAssetFormat() error {
	format, marked, err := readstore.ReadAccountAssetFormat(b.readStore.DB())
	if err != nil {
		return err
	}
	if marked {
		if format != readstore.AccountAssetFormatCells {
			return fmt.Errorf("unsupported account-asset format %d", format)
		}

		return nil
	}

	entries, err := b.readStore.ReadAllIndexVersionStatesFrom(b.readStore.DB())
	if err != nil {
		return fmt.Errorf("reading index version state: %w", err)
	}

	id := indexes.AccountBuiltinID(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_ASSET)
	canonical := indexes.Canonical(id)

	batch := b.readStore.NewBatch()
	if err := readstore.DeleteAccountAssetZone(batch); err != nil {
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
		state := readstore.IndexVersionState{PendingVersion: next, HighWater: next}
		if err := b.readStore.WriteIndexVersionState(batch, e.LedgerName, canonical, state); err != nil {
			return errors.Join(err, batch.Cancel())
		}
		if err := b.readStore.DeleteBackfillProgressInBatch(batch, backfillBBKey(e.LedgerName, id)); err != nil {
			return errors.Join(err, batch.Cancel())
		}
		rebuilt++
	}

	if err := readstore.WriteAccountAssetFormat(batch); err != nil {
		return errors.Join(err, batch.Cancel())
	}
	if err := batch.Commit(); err != nil {
		return fmt.Errorf("committing account-asset format upgrade: %w", err)
	}

	b.logger.WithFields(map[string]any{"indexes": rebuilt}).
		Infof("Rebuilding account-asset indexes for per-cell membership")

	return nil
}
