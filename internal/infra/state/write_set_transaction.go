package state

import (
	"fmt"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/transactionrecord"
)

func (b *WriteSet) flushTransactionAttributes(batch *dal.WriteSession, genByte byte, d mergeDrained) error {
	if !b.fsm.State.fragmentedStorage {
		return flushAttributeAndCache(b.attrs.Transaction, batch, genByte, dal.SubAttrTransaction,
			d.transactionUpdates, d.transactionDeletions, &b.bloomUpdates.Transactions, "transactions", !b.auditReplay)
	}
	for _, update := range d.transactionUpdates {
		header, err := transactionrecord.Encode(update.New)
		if err != nil {
			return fmt.Errorf("encoding transaction header: %w", err)
		}
		if err := batch.SetBytes(transactionrecord.OwnerKey(update.CanonicalKey), header); err != nil {
			return fmt.Errorf("writing transaction header: %w", err)
		}
		// Generation recovery still reconstructs the logical cache entry.
		raw, err := batch.MarshalProto(update.New)
		if err != nil {
			return fmt.Errorf("encoding transaction cache value: %w", err)
		}
		if err := writeCacheRaw(batch, genByte, dal.SubAttrTransaction, update.ID, update.Tag, false, raw); err != nil {
			return fmt.Errorf("writing transaction cache value: %w", err)
		}
		b.bloomUpdates.Transactions = append(b.bloomUpdates.Transactions, update.ID)
	}
	for _, deletion := range d.transactionDeletions {
		if err := b.attrs.Transaction.Delete(batch, deletion.CanonicalKey); err != nil {
			return fmt.Errorf("deleting transaction header: %w", err)
		}
		if err := writeCacheTombstone(batch, genByte, dal.SubAttrTransaction, deletion.ID, deletion.Tag); err != nil {
			return fmt.Errorf("writing transaction cache tombstone: %w", err)
		}
	}

	return nil
}

func (b *WriteSet) flushTransactionFields(batch *dal.WriteSession, d mergeDrained) error {
	for _, update := range d.transactionUpdates {
		var previous map[string]*commonpb.MetadataValue
		if update.Old.IsDefined() {
			previous = update.Old.Value().GetMetadata()
		}
		// A mirror ingest can replace an old transaction without first
		// reading it. A cache miss is not proof that no old fields exist.
		_, newlyAllocated := b.freshTransactionLogs[update.New.GetCreatedByLog()]
		reset := !update.Old.IsDefined() && !newlyAllocated
		if err := transactionrecord.StageFields(batch, update.CanonicalKey, previous, update.New.GetMetadata(), reset); err != nil {
			return fmt.Errorf("writing transaction metadata: %w", err)
		}
	}
	for _, deletion := range d.transactionDeletions {
		if err := transactionrecord.DeleteFields(batch, deletion.CanonicalKey); err != nil {
			return fmt.Errorf("deleting transaction metadata: %w", err)
		}
	}

	return nil
}
