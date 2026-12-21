package indexbuilder

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"time"

	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// replayBackfillAudit commits complete audit entries, retaining the log
// watermark for index visibility and reporting. The audit cursor is the
// resume position even when the most recent entries produced no logs.
func (b *Builder) replayBackfillAudit(
	ctx context.Context,
	handle dal.PebbleReader,
	stop <-chan struct{},
	task *backfillTask,
	deadline time.Time,
	indexLog func([]byte, auditpb.LogCoordinates) error,
) error {
	// Balance replay cannot pass the committed live fold or later live writes
	// could replay older transitions over the backfilled balance state.
	auditTarget := uint64(math.MaxUint64)
	if task.index.GetAccountBuiltin() == commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_BALANCE {
		var err error
		auditTarget, err = b.readStore.LastIndexedAuditSequence()
		if err != nil {
			return err
		}
	}
	records, err := query.ReadAuditReplayRecords(handle, task.auditSequence)
	if err != nil {
		return err
	}
	defer func() { _ = records.Close() }()

	for task.auditSequence < auditTarget && time.Now().Before(deadline) {
		select {
		case <-stop:
			return nil
		default:
		}

		batch := b.readStore.NewBatch()
		b.initBatch(batch)
		auditSequence, logSequence := task.auditSequence, task.cursor

		for auditSequence < auditTarget && auditSequence-task.auditSequence < backfillBatchSize && logSequence-task.cursor < backfillBatchSize {
			record, err := records.Next(ctx)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				_ = batch.Cancel()

				return err
			}
			if record.Entry.GetSequence() != auditSequence+1 {
				_ = batch.Cancel()

				return historyReplayInvariantf("backfill audit gap after %d", auditSequence)
			}
			auditSequence = record.Entry.GetSequence()
			first, last, err := auditLogRange(record.Entry, logSequence, math.MaxUint64)
			if err != nil {
				_ = batch.Cancel()

				return err
			}
			if (first == 0 && len(record.Logs) != 0) || (first != 0 && last-first+1 != uint64(len(record.Logs))) {
				_ = batch.Cancel()

				return historyReplayInvariantf("backfill audit entry %d has an inconsistent log range", auditSequence)
			}

			for i, raw := range record.Logs {
				coords := auditpb.LogCoordinates{Sequence: first + uint64(i)}
				if err := indexLog(raw, coords); err != nil {
					_ = batch.Cancel()

					return fmt.Errorf("replaying audit entry %d for %q: %w", auditSequence, task.ledger, err)
				}
			}
			if first != 0 {
				logSequence = last
			}
			if time.Now().After(deadline) {
				break
			}
		}

		if auditSequence == task.auditSequence {
			_ = batch.Cancel()

			return nil
		}
		if err := ctx.Err(); err != nil {
			_ = batch.Cancel()

			return err
		}
		if err := b.readStore.WriteBackfillProgress(batch, task.bbKey, logSequence, auditSequence); err != nil {
			_ = batch.Cancel()

			return err
		}
		if err := b.flushWriteBatch(); err != nil {
			return err
		}
		task.auditSequence = auditSequence
		task.cursor = logSequence
	}

	return nil
}
