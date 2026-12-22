package usagebuilder

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/usagestore"
)

// templateKey identifies a per-ledger, per-template aggregation slot.
type templateKey struct {
	ledger   string
	template string
}

// templateDelta accumulates a per-batch increment for one template.
type templateDelta struct {
	count    uint64
	lastUsed *commonpb.Timestamp // most recent timestamp seen this batch
}

// batchState aggregates ledger counters, template usage and ledger deletions.
type batchState struct {
	counters       map[string]map[byte]uint64
	templates      map[templateKey]templateDelta
	deletedLedgers map[string]struct{}
}

func newBatchState() *batchState {
	return &batchState{
		counters:       make(map[string]map[byte]uint64),
		templates:      make(map[templateKey]templateDelta),
		deletedLedgers: make(map[string]struct{}),
	}
}

// markLedgerDeleted flags a ledger as dropped by this batch and drops any
// in-batch counter / template deltas already accumulated for it (they are
// for the pre-delete incarnation and must not survive the DeleteLedger).
//
// commitBatch runs the DeleteRange cascade FIRST inside the Pebble batch,
// then stages the counter / template Puts on top — later batch ops shadow
// earlier ones at commit, so if the same audit batch contains a delete
// followed by a same-name recreate + writes, the post-recreate Puts survive
// while every pre-batch row for the old incarnation is wiped. Combined with
// the accumulator reset here, that yields the same net semantics as the
// FSM's own DeleteLedger cascade (which unconditionally purges the ledger's
// Pebble rows regardless of earlier orders in the same proposal).
func (s *batchState) markLedgerDeleted(ledger string) {
	s.deletedLedgers[ledger] = struct{}{}
	delete(s.counters, ledger)

	for k := range s.templates {
		if k.ledger == ledger {
			delete(s.templates, k)
		}
	}
}

// addCounter accumulates a delta on the (ledger, counterID) slot.
func (s *batchState) addCounter(ledger string, counterID byte, delta uint64) error {
	inner, ok := s.counters[ledger]
	if !ok {
		inner = make(map[byte]uint64, 4)
		s.counters[ledger] = inner
	}

	next, err := addCount(inner[counterID], delta)
	if err != nil {
		return fmt.Errorf("accumulating counter %#x for ledger %q: %w", counterID, ledger, err)
	}
	inner[counterID] = next

	return nil
}

// addTemplateUsage bumps the template usage aggregation. When multiple
// invocations of the same template land in one batch the max timestamp wins
// (matches the "lastUsed = most recent invocation" semantics).
func (s *batchState) addTemplateUsage(ledger, template string, ts *commonpb.Timestamp) {
	k := templateKey{ledger: ledger, template: template}
	cur := s.templates[k]
	cur.count++

	if ts != nil && (cur.lastUsed == nil || timestampGreater(ts, cur.lastUsed)) {
		cur.lastUsed = ts
	}

	s.templates[k] = cur
}

// timestampGreater reports whether a > b in wall-clock ordering. Both
// operands are non-nil. commonpb.Timestamp encodes microseconds-since-epoch
// as a single uint64 field (data), so ordering is direct integer compare.
func timestampGreater(a, b *commonpb.Timestamp) bool {
	return a.GetData() > b.GetData()
}

// empty reports whether the batch has no writes queued.
func (s *batchState) empty() bool {
	return len(s.counters) == 0 && len(s.templates) == 0 && len(s.deletedLedgers) == 0
}

// processAuditEntries iterates audit entries after cursor, dispatches each
// item, and commits per-ledger counter deltas + template usage updates
// atomically alongside the cursor advance. Returns the new cursor.
//
// When deadline is non-zero, processing stops once the deadline has passed
// so the caller (initial catch-up loop) can release the Pebble snapshot
// between iterations.
func (b *Builder) processAuditEntries(ctx context.Context, cursor uint64, deadline time.Time) (uint64, error) {
	handle, err := b.pebbleStore.NewDirectReadHandle()
	if err != nil {
		return cursor, fmt.Errorf("creating read handle for audit processing: %w", err)
	}

	defer func() { _ = handle.Close() }()

	return b.processAuditEntriesFrom(ctx, handle, cursor, deadline)
}

func (b *Builder) processAuditEntriesFrom(ctx context.Context, handle dal.PebbleReader, cursor uint64, deadline time.Time) (uint64, error) {
	// afterSequence is passed by pointer to opt into the ">= cursor+1" filter;
	// nil would stream from the very first entry.
	afterSeq := cursor

	entriesCursor, err := query.ReadAuditEntries(ctx, handle, &afterSeq)
	if err != nil {
		return cursor, fmt.Errorf("opening audit cursor: %w", err)
	}

	defer func() { _ = entriesCursor.Close() }()

	startCursor := cursor
	lastProgressLog := b.currentTime()

	for {
		select {
		case <-ctx.Done():
			return cursor, ctx.Err()
		default:
		}

		state := newBatchState()

		var (
			batchCount   int
			lastAuditSeq uint64
			eof          bool
		)

		for batchCount < b.batchSize {
			entry, err := entriesCursor.Next()
			if err != nil {
				if errors.Is(err, io.EOF) {
					eof = true

					break
				}

				return cursor, fmt.Errorf("reading audit entry: %w", err)
			}

			lastAuditSeq = entry.GetSequence()
			if b.onAuditEntryAttempt != nil {
				b.onAuditEntryAttempt(lastAuditSeq)
			}
			batchCount++

			// Failed proposals: no state change, nothing to project. The
			// hash chain still binds them (compareIdempotencyOutcomes)
			// but the usagebuilder is only interested in state deltas.
			if entry.GetSuccess() == nil {
				continue
			}

			items, err := query.ReadCompleteAuditItems(ctx, handle, entry)
			if err != nil {
				return cursor, fmt.Errorf("reading audit items for seq %d: %w", entry.GetSequence(), err)
			}

			for _, item := range items {
				// LogSequence == 0 → idempotent replay or non-log-producing
				// order (metadata schema changes, etc.). Skip: no work.
				if item.GetLogSequence() == 0 {
					continue
				}

				order := &raftcmdpb.Order{}
				if err := proto.Unmarshal(item.GetSerializedOrder(), order); err != nil {
					return cursor, fmt.Errorf("unmarshaling audit item order (audit_seq=%d, idx=%d): %w",
						entry.GetSequence(), item.GetOrderIndex(), err)
				}

				if err := b.dispatchOrder(ctx, handle, order, item.GetLogSequence(), state); err != nil {
					return cursor, err
				}
			}
			for _, count := range entry.GetSuccess().GetNewVolumeCounts() {
				if err := state.addCounter(count.GetLedger(), usagestore.CounterVolume, count.GetCount()); err != nil {
					return cursor, err
				}
			}
		}

		if batchCount == 0 {
			break
		}

		if err := b.commitBatch(state, lastAuditSeq); err != nil {
			return cursor, err
		}

		cursor = lastAuditSeq
		b.lastProcessedAuditSeq.Store(cursor)

		// Periodic progress logging for long catch-up runs.
		if now := b.currentTime(); now.Sub(lastProgressLog) >= 10*time.Second {
			b.logger.WithFields(map[string]any{
				"cursor":    cursor,
				"from":      startCursor,
				"processed": cursor - startCursor,
			}).Infof("Usage builder audit processing progress")

			lastProgressLog = now
		}

		if eof {
			break
		}

		if !deadline.IsZero() && b.currentTime().After(deadline) {
			break
		}
	}

	return cursor, nil
}

// dispatchOrder inspects a raw Order and accumulates counter / template
// deltas into the batch state. Fetches the produced log when the resolved
// posting count is required (revert txs, script-backed create txs, mirror
// ingests).
func (b *Builder) dispatchOrder(
	ctx context.Context,
	logs dal.PebbleReader,
	order *raftcmdpb.Order,
	logSeq uint64,
	state *batchState,
) error {
	scoped := order.GetLedgerScoped()
	if scoped == nil {
		// System-scoped orders (cluster config, signing, …) do not
		// contribute to per-ledger usage counters. Skip.
		return nil
	}

	ledger := scoped.GetLedger()
	if ledger == "" {
		return nil
	}

	// DeleteLedger orders MUST be projected — otherwise the usagestore
	// keeps stale rows for the dropped ledger indefinitely. Same story as
	// the readstore's DeleteLedgerIndexes.
	if scoped.GetDeleteLedger() != nil {
		log, err := readReferencedLog(ctx, logs, logSeq)
		if err != nil {
			return err
		}
		if deletion := log.GetPayload().GetDeleteLedger(); deletion == nil || deletion.GetName() != ledger {
			return fmt.Errorf("log at seq %d: expected deletion of ledger %q", logSeq, ledger)
		}
		state.markLedgerDeleted(ledger)

		return nil
	}

	// Mirror ingests produce Created/Reverted transaction logs the same
	// shape as the direct write path, so posting / revert / volume /
	// mirror wire (MirrorCreatedTransaction.reference) and counted the
	// same as native creates. Numscript templates are not — v2 sources
	// do not carry per-template invocation metadata, so we skip
	// CounterNumscriptExecution and template usage for mirrored logs.
	if mirror := scoped.GetMirrorIngest(); mirror != nil {
		return b.dispatchMirrorIngest(ctx, logs, ledger, mirror.GetEntry(), logSeq, state)
	}

	apply := scoped.GetApply()
	if apply == nil {
		// CreateLedger / PromoteLedger — no state deltas that concern
		// usage counters.
		return nil
	}

	switch data := apply.GetData().(type) {
	case *raftcmdpb.LedgerApplyOrder_CreateTransaction:
		return b.dispatchCreateTransaction(ctx, logs, ledger, data.CreateTransaction, logSeq, state)
	case *raftcmdpb.LedgerApplyOrder_ExecuteNumscript:
		return b.dispatchExecuteNumscript(ctx, logs, ledger, data.ExecuteNumscript, logSeq, state)
	case *raftcmdpb.LedgerApplyOrder_RevertTransaction:
		return b.dispatchRevertTransaction(ctx, logs, ledger, logSeq, state)
	}

	return nil
}

// dispatchMirrorIngest projects a single MirrorLogEntry — the mirror worker
// replays these on the destination ledger, producing the same CreatedTx /
// RevertedTx logs the direct write path emits. We skip client-driven metadata (reference / numscript) since it doesn't
// travel across the mirror wire.
func (b *Builder) dispatchMirrorIngest(
	ctx context.Context,
	logs dal.PebbleReader,
	ledger string,
	mle *raftcmdpb.MirrorLogEntry,
	logSeq uint64,
	state *batchState,
) error {
	if mle == nil {
		return nil
	}

	switch data := mle.GetData().(type) {
	case *raftcmdpb.MirrorLogEntry_CreatedTransaction:
		ann, err := b.readLog(ctx, logs, logSeq)
		if err != nil {
			return err
		}
		if ann.postings > 0 {
			if err := state.addCounter(ledger, usagestore.CounterPosting, uint64(ann.postings)); err != nil {
				return err
			}
		}
		if data.CreatedTransaction.GetReference() != "" {
			if err := state.addCounter(ledger, usagestore.CounterReference, 1); err != nil {
				return err
			}
		}

	case *raftcmdpb.MirrorLogEntry_RevertedTransaction:
		if err := state.addCounter(ledger, usagestore.CounterRevert, 1); err != nil {
			return err
		}
		ann, err := b.readLog(ctx, logs, logSeq)
		if err != nil {
			return err
		}
		if ann.postings > 0 {
			if err := state.addCounter(ledger, usagestore.CounterPosting, uint64(ann.postings)); err != nil {
				return err
			}
		}
	}

	return nil
}

// dispatchCreateTransaction projects the effects of a transaction creation.
func (b *Builder) dispatchCreateTransaction(
	ctx context.Context,
	logs dal.PebbleReader,
	ledger string,
	order *raftcmdpb.CreateTransactionOrder,
	logSeq uint64,
	state *batchState,
) error {
	return b.dispatchTransactionUsage(ctx, logs, ledger, order, logSeq, state)
}

// dispatchExecuteNumscript projects either a created transaction or a
// metadata-only execution without changing the order's type.
func (b *Builder) dispatchExecuteNumscript(
	ctx context.Context,
	logs dal.PebbleReader,
	ledger string,
	order *raftcmdpb.ExecuteNumscriptOrder,
	logSeq uint64,
	state *batchState,
) error {
	return b.dispatchTransactionUsage(ctx, logs, ledger, order, logSeq, state)
}

type transactionUsageSource interface {
	GetReference() string
	GetNumscriptReference() *raftcmdpb.NumscriptReference
	GetScript() *commonpb.Script
	GetTimestamp() *commonpb.Timestamp
}

func (b *Builder) dispatchTransactionUsage(
	ctx context.Context,
	logs dal.PebbleReader,
	ledger string,
	order transactionUsageSource,
	logSeq uint64,
	state *batchState,
) error {
	// Resolved posting count live on the log — the
	// order carries raw postings only for the non-scripted path, and never
	// carries purge info.
	ann, err := b.readLog(ctx, logs, logSeq)
	if err != nil {
		return err
	}

	if ann.postings > 0 {
		if err := state.addCounter(ledger, usagestore.CounterPosting, uint64(ann.postings)); err != nil {
			return err
		}
	}

	// Skipped orders contribute no success-scoped usage. A metadata-only
	// result has no transaction, but is still a successful script execution.
	if !ann.isCreatedTx && !ann.isMetadataOnly {
		return nil
	}

	if ann.isCreatedTx && order.GetReference() != "" {
		if err := state.addCounter(ledger, usagestore.CounterReference, 1); err != nil {
			return err
		}
	}

	isScripted := order.GetNumscriptReference() != nil || (order.GetScript() != nil && order.GetScript().GetPlain() != "")

	if isScripted {
		if err := state.addCounter(ledger, usagestore.CounterNumscriptExecution, 1); err != nil {
			return err
		}
	}

	if ref := order.GetNumscriptReference(); ref != nil {
		// Prefer the order's client-supplied timestamp so template usage
		// tracks the wall clock the client cares about; when omitted, fall
		// back to the effective timestamp the FSM stamped on the transaction
		// or on the metadata-only ledger log. Either way we end up with a
		// deterministic non-nil timestamp on every replay.
		ts := order.GetTimestamp()
		if ts == nil {
			ts = ann.txTimestamp
		}
		state.addTemplateUsage(ledger, ref.GetName(), ts)
	}

	return nil
}

// dispatchRevertTransaction updates revert and posting counters.
// Resolved reverse-postings live on the produced log.
func (b *Builder) dispatchRevertTransaction(
	ctx context.Context,
	logs dal.PebbleReader,
	ledger string,
	logSeq uint64,
	state *batchState,
) error {
	ann, err := b.readLog(ctx, logs, logSeq)
	if err != nil {
		return err
	}

	// A skipped RevertTransaction produces an OrderSkipped log; only a produced
	// RevertedTransaction is a successful revert. Gate the revert counter on it so
	// a skipped revert does not inflate the count. (Posting counts below come from the produced log
	// and are already zero for a skip.)
	if ann.isRevertedTx {
		if err := state.addCounter(ledger, usagestore.CounterRevert, 1); err != nil {
			return err
		}
	}

	if ann.postings > 0 {
		if err := state.addCounter(ledger, usagestore.CounterPosting, uint64(ann.postings)); err != nil {
			return err
		}
	}

	return nil
}

// logTransactionAnnotations carries resolved posting counts and transaction timing.
type logTransactionAnnotations struct {
	postings    int
	txTimestamp *commonpb.Timestamp // Transaction.Timestamp on Created/Reverted logs

	// Kind of the produced log. All false when the order was skipped.
	isCreatedTx    bool
	isRevertedTx   bool
	isMetadataOnly bool
}

func readReferencedLog(ctx context.Context, logs dal.PebbleReader, logSeq uint64) (*commonpb.Log, error) {
	log, err := query.ReadLogBySequence(ctx, logs, logSeq)
	if err != nil {
		return nil, fmt.Errorf("reading log at seq %d: %w", logSeq, err)
	}

	if log == nil {
		return nil, fmt.Errorf("missing log referenced by audit item at seq %d", logSeq)
	}

	return log, nil
}

// readLog reads the transaction annotations from a referenced log.
func (b *Builder) readLog(ctx context.Context, logs dal.PebbleReader, logSeq uint64) (logTransactionAnnotations, error) {
	log, err := readReferencedLog(ctx, logs, logSeq)
	if err != nil {
		return logTransactionAnnotations{}, err
	}

	apply, ok := log.GetPayload().GetType().(*commonpb.LogPayload_Apply)
	if !ok || apply.Apply == nil {
		return logTransactionAnnotations{}, nil
	}

	ledgerLog := apply.Apply.GetLog()
	if ledgerLog == nil {
		return logTransactionAnnotations{}, nil
	}

	// Posting counts and timestamps come from the produced log.
	result := logTransactionAnnotations{}

	if ledgerLog.GetData() == nil {
		return result, nil
	}

	switch p := ledgerLog.GetData().GetPayload().(type) {
	case *commonpb.LedgerLogPayload_CreatedTransaction:
		tx := p.CreatedTransaction.GetTransaction()
		result.postings = len(tx.GetPostings())
		result.txTimestamp = tx.GetTimestamp()
		result.isCreatedTx = true
	case *commonpb.LedgerLogPayload_RevertedTransaction:
		tx := p.RevertedTransaction.GetRevertTransaction()
		result.postings = len(tx.GetPostings())
		result.txTimestamp = tx.GetTimestamp()
		result.isRevertedTx = true
	case *commonpb.LedgerLogPayload_AccountMetadataUpdated:
		result.txTimestamp = ledgerLog.GetDate()
		result.isMetadataOnly = true
	}

	return result, nil
}

// commitBatch applies the accumulated counter / template deltas to the
// usagestore and advances the cursor — all in a single Pebble batch commit.
//
// Ordering inside the batch: DeleteRange cascade FIRST, then counter /
// template Puts. Pebble batches apply operations in enqueue order at commit,
// so any Put on a key inside a DeleteRange range enqueued earlier still lands
// (later ops shadow earlier ones). Combined with markLedgerDeleted clearing
// in-batch counters for the deleted ledger, this yields the correct semantic
// for a delete+recreate sequence within the same audit batch: every
// pre-batch row for the old incarnation is wiped, while any post-recreate
// Puts on the recycled name survive.
func (b *Builder) commitBatch(state *batchState, cursor uint64) error {
	batch := b.usageStore.NewBatch()

	// Ledger deletions first — see the function comment.
	for ledger := range state.deletedLedgers {
		if err := usagestore.DeleteLedger(batch, ledger); err != nil {
			_ = batch.Cancel()

			return fmt.Errorf("dropping usage rows for deleted ledger %q: %w", ledger, err)
		}
	}

	// Counter deltas: read-modify-write against the usagestore. Not the
	// FSM's Pebble — invariant #3 does not apply here.
	for ledger, counters := range state.counters {
		// If this batch also deleted the ledger, the DeleteRange enqueued
		// above logically zeroes every counter for the recycled name. But
		// GetCounter reads the committed DB, not the pending batch, so it
		// would return the OLD incarnation's value and we'd write
		// old+delta on top of the DeleteRange — resurrecting stale counts
		// for a same-batch delete+recreate. Treat the baseline as 0 for a
		// deleted ledger so only the post-recreate deltas survive.
		_, deleted := state.deletedLedgers[ledger]

		for counterID, delta := range counters {
			var current uint64
			if !deleted {
				var err error
				current, err = b.usageStore.GetCounter(ledger, counterID)
				if err != nil {
					_ = batch.Cancel()

					return fmt.Errorf("reading counter %#x for ledger %q: %w", counterID, ledger, err)
				}
			}

			next, err := addCount(current, delta)
			if err != nil {
				_ = batch.Cancel()

				return fmt.Errorf("updating counter %#x for ledger %q: %w", counterID, ledger, err)
			}

			if err := b.usageStore.PutCounter(batch, ledger, counterID, next); err != nil {
				_ = batch.Cancel()

				return fmt.Errorf("writing counter %#x for ledger %q: %w", counterID, ledger, err)
			}
		}
	}

	// Template deltas: same read-modify-write pattern on the TemplateUsage
	// proto. count is additive; last_used is max(previous, batch max).
	for k, delta := range state.templates {
		// Same same-batch delete+recreate hazard as counters above: for a
		// ledger this batch deleted, the DeleteRange zeroes the recycled
		// name, so ignore the persisted (old incarnation) value and start
		// from a nil baseline.
		var current *commonpb.TemplateUsage
		if _, deleted := state.deletedLedgers[k.ledger]; !deleted {
			var err error
			current, err = b.usageStore.GetTemplateUsage(k.ledger, k.template)
			if err != nil {
				_ = batch.Cancel()

				return fmt.Errorf("reading template usage %q/%q: %w", k.ledger, k.template, err)
			}
		}

		next := mergeTemplateUsage(current, delta)

		if err := b.usageStore.PutTemplateUsage(batch, k.ledger, k.template, next); err != nil {
			_ = batch.Cancel()

			return fmt.Errorf("writing template usage %q/%q: %w", k.ledger, k.template, err)
		}
	}

	if err := b.usageStore.WriteProgress(batch, cursor); err != nil {
		_ = batch.Cancel()

		return fmt.Errorf("writing usage progress: %w", err)
	}

	if err := batch.Commit(); err != nil {
		_ = batch.Cancel()

		return fmt.Errorf("committing usage batch: %w", err)
	}

	return nil
}

// addCount checks unsigned counter addition before changing the projection.
func addCount(current, delta uint64) (uint64, error) {
	if delta > math.MaxUint64-current {
		return 0, errors.New("usage counter overflow")
	}

	return current + delta, nil
}

// mergeTemplateUsage folds a per-batch delta into the persisted TemplateUsage.
// A nil `current` (no persisted entry yet) is treated as {count: 0, lastUsed: nil}.
func mergeTemplateUsage(current *commonpb.TemplateUsage, delta templateDelta) *commonpb.TemplateUsage {
	next := &commonpb.TemplateUsage{}
	if current != nil {
		next.Count = current.GetCount() + delta.count
		next.LastUsed = current.GetLastUsed()
	} else {
		next.Count = delta.count
	}

	if delta.lastUsed != nil && (next.GetLastUsed() == nil || timestampGreater(delta.lastUsed, next.GetLastUsed())) {
		next.LastUsed = delta.lastUsed
	}

	return next
}
