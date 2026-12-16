package indexbuilder

import (
	"context"
	"fmt"

	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// DefaultAuditBatchSize bounds the number of audit entries in one fold.
const DefaultAuditBatchSize = 1000

// ConfigureAuditSearch configures local audit search before the worker starts.
func (b *Builder) ConfigureAuditSearch(batchSize int) {
	b.auditBatchSize = auditBatchSize(batchSize)
	b.readStore.UseRegisteredAuditIndexes()
	b.readStore.SetAuditProjectionState(true)
}

func auditBatchSize(size int) int {
	if size <= 0 {
		return DefaultAuditBatchSize
	}

	return size
}

func indexAuditRecord(ctx context.Context, batch *dal.WriteSession, handle dal.PebbleReader, keyBuilder *dal.KeyBuilder, entry *auditpb.AuditEntry) error {
	items, err := query.ReadAuditItems(ctx, handle, entry.GetSequence())
	if err != nil {
		return fmt.Errorf("reading audit items for entry %d: %w", entry.GetSequence(), err)
	}

	if err := appendEntryKeys(keyBuilder, func(key []byte) error {
		return batch.SetBytes(key, nil)
	}, entry, items); err != nil {
		return fmt.Errorf("indexing audit entry %d: %w", entry.GetSequence(), err)
	}

	return nil
}
