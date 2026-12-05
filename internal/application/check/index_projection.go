package check

import (
	"bytes"
	"context"
	"fmt"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

const replayPrefixIndex = 'I'

func (s *replayStore) setIndex(key domain.IndexKey, index *commonpb.Index) error {
	data, err := index.MarshalVT()
	if err != nil {
		return fmt.Errorf("encoding replay index: %w", err)
	}

	return s.db.Set(replayKey(replayPrefixIndex, key.Bytes()), data)
}

func (s *replayStore) observeIndex(ledger string, payload *commonpb.LedgerLogPayload) error {
	keyOf := func(id *commonpb.IndexID) domain.IndexKey {
		return domain.IndexKey{LedgerName: ledger, Canonical: indexes.Canonical(id)}
	}
	var remove *commonpb.IndexID
	switch d := payload.GetPayload().(type) {
	case *commonpb.LedgerLogPayload_CreateIndex:
		if id := d.CreateIndex.GetId(); id != nil {
			if err := s.setIndex(keyOf(id), &commonpb.Index{Ledger: ledger, Id: id}); err != nil {
				return fmt.Errorf("writing replay index: %w", err)
			}
		}
	case *commonpb.LedgerLogPayload_DropIndex:
		remove = d.DropIndex.GetId()
	case *commonpb.LedgerLogPayload_RemovedMetadataFieldType:
		remove = d.RemovedMetadataFieldType.GetDroppedIndex()
	}
	if remove != nil {
		if err := s.db.Delete(replayKey(replayPrefixIndex, keyOf(remove).Bytes())); err != nil {
			return fmt.Errorf("deleting replay index: %w", err)
		}
	}

	return nil
}

func decodeReplayIndex(_ []byte, raw []byte) (*commonpb.Index, bool, error) {
	var index commonpb.Index
	if err := index.UnmarshalVT(raw); err != nil {
		return nil, false, fmt.Errorf("decoding replay index: %w", err)
	}

	return &index, true, nil
}

// compareIndexes verifies registry membership and the ledger and ID fields.
// It does not derive the index builder's progress or index contents.
func (c *Checker) compareIndexes(
	ctx context.Context,
	reader dal.PebbleReader,
	replay *replayStore,
	callback func(*servicepb.CheckStoreEvent),
) error {
	report := func(message, ledger string) {
		callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INDEX_MISMATCH, message, 0, ledger, "", ""))
	}

	return mergeProjection(ctx, reader, c.attrs.Index, replay, replayPrefixIndex, "index registry", decodeReplayIndex,
		func(raw []byte, stored, expected *commonpb.Index) error {
			var key domain.IndexKey
			if err := key.Unmarshal(raw); err != nil {
				report(fmt.Sprintf("stored index has unparsable canonical key %x: %v", raw, err), stored.GetLedger())

				return nil
			}
			if !bytes.Equal(key.Bytes(), raw) {
				report(fmt.Sprintf("stored index for ledger %q id %q has noncanonical key %x", key.LedgerName, key.Canonical, raw), key.LedgerName)

				return nil
			}

			// Bucket-scoped indexes have no audit producer (#436).
			if key.LedgerName == "" {
				return nil
			}
			if stored == nil {
				report(fmt.Sprintf("audit chain expects Index entry for ledger %q id %q but the registry has no matching row", key.LedgerName, key.Canonical), key.LedgerName)

				return nil
			}
			if expected == nil {
				life, err := replay.ledgerLife(key.LedgerName)
				if err != nil {
					return err
				}
				if life&ledgerDeleted != 0 {
					report(fmt.Sprintf("registry has Index entry for ledger %q with id %q surviving a replayed DeleteLedger", key.LedgerName, key.Canonical), key.LedgerName)
				} else {
					report(fmt.Sprintf("registry has Index entry for ledger %q with id %q that has no matching CreateIndex in the audit chain", key.LedgerName, key.Canonical), key.LedgerName)
				}

				return nil
			}
			if stored.GetLedger() != expected.GetLedger() {
				report(fmt.Sprintf("Index entry for ledger %q id %q: stored Ledger=%q diverges from audit-derived Ledger=%q",
					key.LedgerName, key.Canonical, stored.GetLedger(), expected.GetLedger()), key.LedgerName)
			}
			if !indexes.Equal(stored.GetId(), expected.GetId()) {
				report(fmt.Sprintf("Index entry for ledger %q id %q: stored Id diverges from audit-derived",
					key.LedgerName, key.Canonical), key.LedgerName)
			}

			return nil
		})
}
