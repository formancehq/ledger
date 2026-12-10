package auditindexer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"

	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

type registeredField struct {
	key   byte
	state readstore.AuditFieldState
}

// CatchUpRegisteredFields completes all declarations on a fixed offline primary
// store, retaining any matching field incarnation already present in the copy.
func (i *Indexer) CatchUpRegisteredFields(ctx context.Context) error {
	i.processMu.Lock()
	defer i.processMu.Unlock()

	return i.catchUpRegisteredFields(ctx)
}

func (i *Indexer) catchUpRegisteredFields(ctx context.Context) error {
	head, err := i.lastAuditSequence()
	if err != nil {
		return err
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		cursor, err := i.processRegisteredFields(ctx)
		if err != nil || cursor >= head {
			return err
		}
	}
}

func (i *Indexer) processRegisteredFields(ctx context.Context) (uint64, error) {
	handle, err := i.store.NewReadHandle()
	if err != nil {
		return 0, fmt.Errorf("opening audit target snapshot: %w", err)
	}
	defer func() { _ = handle.Close() }()

	horizon, err := query.ReadLastAppliedIndex(handle)
	if err != nil {
		return 0, err
	}
	head, err := query.ReadLastAuditSequence(handle)
	if err != nil {
		return 0, err
	}
	fields, err := i.alignRegisteredFields(handle)
	if err != nil {
		return 0, err
	}

	// Advance serving fields before processing any historical backfill.
	// Each field contributes at most one bounded batch per tick.
	slices.SortStableFunc(fields, func(a, b registeredField) int {
		switch {
		case a.state.AppliedIndex == 0 && b.state.AppliedIndex != 0:
			return 1
		case a.state.AppliedIndex != 0 && b.state.AppliedIndex == 0:
			return -1
		default:
			return 0
		}
	})
	cursor, certificate := head, horizon
	for _, field := range fields {
		state, err := i.foldRegisteredField(ctx, handle, field, head, horizon)
		if err != nil {
			return 0, err
		}
		cursor, certificate = min(cursor, state.Sequence), min(certificate, state.AppliedIndex)
	}

	batch := i.readStore.NewBatch()
	defer func() { _ = batch.Cancel() }()
	if err := i.readStore.WriteAuditProgress(batch, cursor); err != nil {
		return 0, err
	}
	if err := i.readStore.WriteAuditRaftProgress(batch, certificate); err != nil {
		return 0, err
	}
	if err := batch.Commit(); err != nil {
		return 0, err
	}
	i.lastIndexed.Store(cursor)
	i.readStore.SetAuditProjectionState(false, false)
	i.readStore.NotifyProgress()
	if cursor < head {
		select {
		case i.wake <- struct{}{}:
		default:
		}
	}

	return cursor, nil
}

func (i *Indexer) alignRegisteredFields(handle dal.PebbleReader) ([]registeredField, error) {
	registry := query.NewPebbleIndexReader(i.cfg.IndexRegistry, handle)
	snapshot := i.readStore.NewSnapshot()
	defer func() { _ = snapshot.Close() }()
	batch := i.readStore.NewBatch()
	defer func() { _ = batch.Cancel() }()

	var fields []registeredField
	changed := false
	for field := readstore.AuditFieldOutcome; field <= readstore.AuditFieldIdempotencyKey; field++ {
		spec, ok := commonpb.LookupAuditField(readstore.AuditFieldName(field))
		if !ok {
			return nil, fmt.Errorf("audit projection field %d has no registry identity", field)
		}
		index, err := indexes.Find(registry, "", indexes.AuditID(spec.Field))
		if err != nil {
			return nil, err
		}

		var stamp uint64
		if index != nil {
			stamp = index.GetCreatedAt().GetData()
			if stamp == 0 {
				return nil, fmt.Errorf("audit index %s has no creation date", readstore.AuditFieldName(field))
			}
		}
		state, err := readstore.ReadAuditFieldState(snapshot, field)
		if err != nil {
			return nil, err
		}
		if state.CreatedAt != stamp {
			if err := readstore.ResetAuditField(batch, field, stamp); err != nil {
				return nil, err
			}
			state = readstore.AuditFieldState{CreatedAt: stamp}
			changed = true
		}
		if index != nil {
			fields = append(fields, registeredField{key: field, state: state})
		}
	}
	if changed {
		if err := i.readStore.WriteAuditRaftProgress(batch, 0); err != nil {
			return nil, err
		}
		if err := batch.Commit(); err != nil {
			return nil, err
		}
		i.readStore.NotifyProgress()
	}

	return fields, nil
}

func (i *Indexer) foldRegisteredField(ctx context.Context, handle dal.PebbleReader, field registeredField, head, horizon uint64) (readstore.AuditFieldState, error) {
	state := field.state
	if state.AppliedIndex >= horizon {
		return state, nil
	}
	if state.Sequence > head {
		return state, fmt.Errorf("audit field %d progress %d ahead of audit head %d", field.key, state.Sequence, head)
	}

	batch := i.readStore.NewBatch()
	defer func() { _ = batch.Cancel() }()
	if state.Sequence < head {
		cur, err := query.ReadAuditEntries(ctx, handle, &state.Sequence)
		if err != nil {
			return state, err
		}
		defer func() { _ = cur.Close() }()
		builder := dal.NewKeyBuilder()
		emit := func(key []byte) error {
			if key[2] == field.key {
				return batch.SetBytes(key, nil)
			}

			return nil
		}
		for range i.batchSize {
			entry, err := cur.Next()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return state, err
			}
			var items []*auditpb.AuditItem
			if field.key == readstore.AuditFieldLogSeq || field.key == readstore.AuditFieldOrderType {
				items, err = query.ReadAuditItems(ctx, handle, entry.GetSequence())
				if err != nil {
					return state, err
				}
			}
			if err := appendEntryKeys(builder, emit, entry, items); err != nil {
				return state, err
			}
			state.Sequence = entry.GetSequence()
		}
	}
	if state.Sequence == head {
		state.AppliedIndex = horizon
	}
	if err := readstore.WriteAuditFieldState(batch, field.key, state); err != nil {
		return state, err
	}
	if err := batch.Commit(); err != nil {
		return state, err
	}
	i.readStore.NotifyProgress()

	return state, nil
}
