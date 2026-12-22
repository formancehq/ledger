package indexbuilder

import (
	"context"
	"fmt"
	"slices"

	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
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

// registeredAuditTarget is local to the live worker and tied to a field incarnation.
// A restart resumes the durable field cursor and captures a fresh target.
type registeredAuditTarget struct {
	createdAt uint64
	head      uint64
	horizon   uint64
}

type registeredAuditProjection struct {
	readStore *readstore.Store
	registry  *attributes.Attribute[*commonpb.Index]
	batchSize int
	targets   *[readstore.AuditFieldIdempotencyKey + 1]registeredAuditTarget
	frozen    bool
}

func (b *Builder) registeredAuditProjection() registeredAuditProjection {
	return registeredAuditProjection{
		readStore: b.readStore, registry: b.attrs.Index,
		batchSize: auditBatchSize(b.auditBatchSize), targets: &b.registeredAuditTargets,
	}
}

// stageLiveAuditFields writes rows for already caught-up fields as part of the
// shared fold. New fields start with a bounded historical backfill.
func stageLiveAuditFields(ctx context.Context, batch *dal.WriteSession, handle dal.PebbleReader, keyBuilder *dal.KeyBuilder, entry *auditpb.AuditEntry, fields []registeredField) error {
	var active [readstore.AuditFieldIdempotencyKey + 1]bool
	anyActive := false
	for _, field := range fields {
		if field.state.Sequence == entry.GetSequence()-1 {
			active[field.key] = true
			anyActive = true
		}
	}
	if !anyActive {
		return nil
	}
	var items []*auditpb.AuditItem
	if active[readstore.AuditFieldLogSeq] || active[readstore.AuditFieldOrderType] {
		var err error
		items, err = query.ReadCompleteAuditItems(ctx, handle, entry)
		if err != nil {
			return err
		}
	}
	if err := appendEntryKeys(keyBuilder, func(key []byte) error {
		if active[key[2]] {
			return batch.SetBytes(key, nil)
		}

		return nil
	}, entry, items); err != nil {
		return err
	}
	for i := range fields {
		if active[fields[i].key] {
			fields[i].state.Sequence = entry.GetSequence()
		}
	}

	return nil
}

func stageAuditFieldProgress(batch *dal.WriteSession, fields []registeredField, head, horizon uint64) error {
	for _, field := range fields {
		if field.state.Sequence == head {
			field.state.AppliedIndex = max(field.state.AppliedIndex, horizon)
		}
		if err := readstore.WriteAuditFieldState(batch, field.key, field.state); err != nil {
			return err
		}
	}

	return nil
}

// backfillRegisteredFields advances each historical field by at most one batch.
// It never reads past the business boundary established by the shared fold.
func (i registeredAuditProjection) backfillRegisteredFields(ctx context.Context, handle dal.PebbleReader, head, horizon uint64) (uint64, error) {
	fields, err := i.alignRegisteredFields(handle, head, horizon, true)
	if err != nil {
		return 0, err
	}
	slices.SortStableFunc(fields, func(a, b registeredField) int {
		if a.state.AppliedIndex == 0 && b.state.AppliedIndex != 0 {
			return 1
		}
		if a.state.AppliedIndex != 0 && b.state.AppliedIndex == 0 {
			return -1
		}

		return 0
	})
	cursor, certificate := head, horizon
	for _, field := range fields {
		targetHead, targetHorizon := head, horizon
		if i.targets != nil {
			target := &i.targets[field.key]
			if target.createdAt != field.state.CreatedAt || field.state.AppliedIndex >= target.horizon ||
				target.head > head || target.horizon > horizon {
				*target = registeredAuditTarget{createdAt: field.state.CreatedAt, head: head, horizon: horizon}
			}
			// The live fold may already have supplied rows beyond the pinned
			// head. Keep that cursor while certifying the original horizon.
			targetHead, targetHorizon = max(target.head, field.state.Sequence), target.horizon
		}
		state, err := i.foldRegisteredField(ctx, handle, field, targetHead, targetHorizon)
		if err != nil {
			return 0, err
		}
		cursor, certificate = min(cursor, state.Sequence), min(certificate, state.AppliedIndex)
	}
	oldCertificate, err := i.readStore.ReadAuditRaftProgress()
	if err != nil {
		return 0, err
	}
	if oldCertificate == certificate {
		return cursor, nil
	}

	batch := i.readStore.NewBatch()
	defer func() { _ = batch.Cancel() }()
	if err := i.readStore.WriteAuditRaftProgress(batch, certificate); err != nil {
		return 0, err
	}
	if err := batch.Commit(); err != nil {
		return 0, err
	}
	i.readStore.NotifyProgress()

	return cursor, nil
}

// CatchUpAuditSearch reconciles an offline projection against its fixed primary
// snapshot, draining all backfill batches unless the caller cancels.
func CatchUpAuditSearch(ctx context.Context, primary *dal.Store, projection *readstore.Store, registry *attributes.Attribute[*commonpb.Index], batchSize int) error {
	return reconcileAuditSearch(ctx, primary, projection, registry, batchSize, false)
}

// A checkpoint uses a single bounded batch per field. Offline rebuilds may
// drain the full history because they do not hold the live business cursor.
func reconcileAuditSearch(ctx context.Context, primary *dal.Store, projection *readstore.Store, registry *attributes.Attribute[*commonpb.Index], batchSize int, singlePass bool) error {
	handle, err := primary.NewReadHandle()
	if err != nil {
		return err
	}
	defer func() { _ = handle.Close() }()
	head, err := query.ReadLastAuditSequence(handle)
	if err != nil {
		return err
	}
	horizon, err := query.ReadLastAppliedIndex(handle)
	if err != nil {
		return err
	}
	projection.UseRegisteredAuditIndexes()
	fields := registeredAuditProjection{
		readStore: projection, registry: registry, batchSize: auditBatchSize(batchSize), frozen: singlePass,
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		cursor, err := fields.backfillRegisteredFields(ctx, handle, head, horizon)
		if err != nil || cursor == head {
			return err
		}
		if singlePass {
			return fmt.Errorf("audit fields reached sequence %d, need %d", cursor, head)
		}
	}
}

func RebuildAuditSearch(ctx context.Context, primary *dal.Store, projection *readstore.Store, registry *attributes.Attribute[*commonpb.Index], batchSize int) error {
	batch := projection.NewBatch()
	defer func() { _ = batch.Cancel() }()
	if err := projection.DropAuditIndexInBatch(batch); err != nil {
		return err
	}
	for field := readstore.AuditFieldOutcome; field <= readstore.AuditFieldIdempotencyKey; field++ {
		if err := readstore.WriteAuditFieldState(batch, field, readstore.AuditFieldState{}); err != nil {
			return err
		}
	}
	if err := projection.WriteAuditRaftProgress(batch, 0); err != nil {
		return err
	}
	if err := batch.Commit(); err != nil {
		return err
	}

	return CatchUpAuditSearch(ctx, primary, projection, registry, batchSize)
}

func (i registeredAuditProjection) alignRegisteredFields(handle dal.PebbleReader, head, horizon uint64, bounded bool) ([]registeredField, error) {
	registry := query.NewPebbleIndexReader(i.registry, handle)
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
		ahead := bounded && state.AppliedIndex > horizon
		switch {
		case i.frozen && ahead && index != nil && state.CreatedAt == stamp && state.Sequence == head:
			// Raft may advance without adding audit rows. The frozen registry
			// and sequence certify which rows belong in this copy.
			state.AppliedIndex = horizon
			if err := readstore.WriteAuditFieldState(batch, field, state); err != nil {
				return nil, err
			}
			changed = true
		case state.CreatedAt != stamp, bounded && state.Sequence > head, ahead:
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

func (i registeredAuditProjection) foldRegisteredField(ctx context.Context, handle dal.PebbleReader, field registeredField, head, horizon uint64) (readstore.AuditFieldState, error) {
	state := field.state
	if state.Sequence == head && state.AppliedIndex == horizon {
		return state, nil
	}
	if state.Sequence > head || state.AppliedIndex > horizon {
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
		for count := 0; count < i.batchSize && state.Sequence < head; count++ {
			if err := ctx.Err(); err != nil {
				return state, err
			}
			entry, err := cur.Next()
			if err != nil {
				return state, err
			}
			if entry.GetSequence() != state.Sequence+1 {
				return state, fmt.Errorf("audit field %d missing audit entry after %d", field.key, state.Sequence)
			}
			var items []*auditpb.AuditItem
			if field.key == readstore.AuditFieldLogSeq || field.key == readstore.AuditFieldOrderType {
				items, err = query.ReadCompleteAuditItems(ctx, handle, entry)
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
