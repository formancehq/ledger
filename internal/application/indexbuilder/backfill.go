package indexbuilder

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"github.com/cockroachdb/pebble/v2"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

// backfillTask tracks the progress of backfilling a single index.
type backfillTask struct {
	ledger             string // ledger name (used for BB keys, readstore keys, logging)
	index              *commonpb.IndexID
	cursor             uint64 // current position (persisted in Pebble)
	appliedProposalSeq uint64 // safe AppliedProposal resume sequence for transient-account filtering
	bbKey              []byte // precomputed key for progress persistence

	// Progress logging state.
	lastProgressLog time.Time // last time a progress log was emitted
	lastProgressSeq uint64    // cursor value at last progress log
}

// backfillIndexName returns a human-readable name for a backfill index ID.
func backfillIndexName(id *commonpb.IndexID) string {
	if id == nil {
		return "unknown"
	}

	switch k := id.GetKind().(type) {
	case *commonpb.IndexID_TxBuiltin:
		return "tx:" + k.TxBuiltin.String()
	case *commonpb.IndexID_LogBuiltin:
		return "log:" + k.LogBuiltin.String()
	case *commonpb.IndexID_AccountBuiltin:
		return "acct:" + k.AccountBuiltin.String()
	case *commonpb.IndexID_Metadata:
		switch k.Metadata.GetTarget() {
		case commonpb.TargetType_TARGET_TYPE_ACCOUNT:
			return "acct:metadata:" + k.Metadata.GetKey()
		case commonpb.TargetType_TARGET_TYPE_TRANSACTION:
			return "tx:metadata:" + k.Metadata.GetKey()
		default:
			return "metadata:" + k.Metadata.GetKey()
		}
	}

	return "unknown"
}

// backfillBBKey builds the key for persisting backfill progress.
// Format:
//
//	TxBuiltin:    [ledgerName padded 64B]b[builtin_byte]
//	TxMetadata:   [ledgerName padded 64B]T[key]
//	AcctBuiltin:  [ledgerName padded 64B]A[builtin_byte]
//	AcctMetadata: [ledgerName padded 64B]a[key]
//	LogBuiltin:   [ledgerName padded 64B]l[builtin_byte]
func backfillBBKey(ledgerName string, id *commonpb.IndexID) []byte {
	if id == nil {
		return nil
	}

	var prefix [dal.LedgerNameFixedSize]byte
	copy(prefix[:], ledgerName)

	switch k := id.GetKind().(type) {
	case *commonpb.IndexID_TxBuiltin:
		return readstore.BackfillBuiltinKey(ledgerName, readstore.BackfillKindTxBuiltin, byte(k.TxBuiltin)) // #nosec G115 -- The index key stores this enum in its canonical single-byte representation.
	case *commonpb.IndexID_LogBuiltin:
		return readstore.BackfillBuiltinKey(ledgerName, readstore.BackfillKindLogBuiltin, byte(k.LogBuiltin)) // #nosec G115 -- The index key stores this enum in its canonical single-byte representation.
	case *commonpb.IndexID_AccountBuiltin:
		return readstore.BackfillBuiltinKey(ledgerName, readstore.BackfillKindAcctBuiltin, byte(k.AccountBuiltin)) // #nosec G115 -- The index key stores this enum in its canonical single-byte representation.
	case *commonpb.IndexID_Metadata:
		switch k.Metadata.GetTarget() {
		case commonpb.TargetType_TARGET_TYPE_TRANSACTION:
			key := make([]byte, 0, dal.LedgerNameFixedSize+1+len(k.Metadata.GetKey()))
			key = append(key, prefix[:]...)
			key = append(key, readstore.BackfillKindTxMetadata)
			key = append(key, k.Metadata.GetKey()...)

			return key
		case commonpb.TargetType_TARGET_TYPE_ACCOUNT:
			key := make([]byte, 0, dal.LedgerNameFixedSize+1+len(k.Metadata.GetKey()))
			key = append(key, prefix[:]...)
			key = append(key, readstore.BackfillKindAcctMetadata)
			key = append(key, k.Metadata.GetKey()...)

			return key
		}
	}

	return nil
}

// addBackfillTask is a helper that creates a backfill task for the given IndexID,
// avoiding duplicates by checking the precomputed progress key.
func (b *Builder) addBackfillTask(ledgerName string, id *commonpb.IndexID) {
	bbKey := backfillBBKey(ledgerName, id)
	for _, t := range b.backfillTasks {
		if string(t.bbKey) == string(bbKey) {
			return
		}
	}

	b.backfillTasks = append(b.backfillTasks, &backfillTask{
		ledger: ledgerName,
		index:  id,
		cursor: 0,
		bbKey:  bbKey,
	})
}

// addBackfillTaskForTxBuiltin creates a backfill task for a transaction builtin index.
func (b *Builder) addBackfillTaskForTxBuiltin(ledgerName string, index commonpb.TransactionBuiltinIndex) {
	b.addBackfillTask(ledgerName, indexes.TxBuiltinID(index))
}

// addBackfillTaskForTxMetadata creates a backfill task for a transaction metadata index.
func (b *Builder) addBackfillTaskForTxMetadata(ledgerName string, key string) {
	b.addBackfillTask(ledgerName, indexes.MetadataID(commonpb.TargetType_TARGET_TYPE_TRANSACTION, key))
}

// addBackfillTaskForAcctMetadata creates a backfill task for an account metadata index.
func (b *Builder) addBackfillTaskForAcctMetadata(ledgerName string, key string) {
	b.addBackfillTask(ledgerName, indexes.MetadataID(commonpb.TargetType_TARGET_TYPE_ACCOUNT, key))
}

// addBackfillTaskForAccountBuiltin creates a backfill task for an account builtin index.
func (b *Builder) addBackfillTaskForAccountBuiltin(ledgerName string, index commonpb.AccountBuiltinIndex) {
	b.addBackfillTask(ledgerName, indexes.AccountBuiltinID(index))
}

// addBackfillTaskForLogBuiltin creates a backfill task for a log builtin index.
func (b *Builder) addBackfillTaskForLogBuiltin(ledgerName string, index commonpb.LogBuiltinIndex) {
	b.addBackfillTask(ledgerName, indexes.LogBuiltinID(index))
}

// removeBackfillTask removes a backfill task matching (ledger, index ID)
// and deletes its persisted progress. Matching by IndexID alone would
// drop an unrelated ledger's backfill when two ledgers index the same
// metadata key — that ledger's index would then stay BUILDING forever.
func (b *Builder) removeBackfillTask(ledgerName string, id *commonpb.IndexID) error {
	for i, t := range b.backfillTasks {
		if t.ledger != ledgerName || !indexes.Equal(t.index, id) {
			continue
		}

		return removeTaskAndProgress(
			b,
			&b.backfillTasks,
			i,
			t.bbKey,
			fmt.Sprintf("backfill cursor for %q/%s", ledgerName, backfillIndexName(id)),
		)
	}

	return nil
}

// removeTaskAndProgress atomically removes one in-memory task and its durable
// cursor. The rollback closure restores the exact task ordering when the fold
// batch later fails.
func removeTaskAndProgress[T any](b *Builder, tasks *[]*T, idx int, bbKey []byte, description string) error {
	if b.wb != nil && b.wb.Batch() != nil {
		if err := b.readStore.DeleteBackfillProgressInBatch(b.wb.Batch(), bbKey); err != nil {
			return fmt.Errorf("deleting %s: %w", description, err)
		}
	} else if err := b.readStore.DeleteBackfillProgress(bbKey); err != nil {
		return fmt.Errorf("deleting standalone %s: %w", description, err)
	}

	prior := slices.Clone(*tasks)
	b.recordFoldRollback(func() { *tasks = prior })
	current := *tasks
	current[idx] = current[len(current)-1]
	*tasks = current[:len(current)-1]

	return nil
}

// schemaRewriteTask tracks the progress of re-encoding metadata index entries
// when a SetMetadataFieldType schema change occurs. Instead of scanning the
// entire reverse map inline during processLogs (hot path), the rewrite is
// deferred and processed in batches alongside backfill tasks.
//
// The task is removed from the slice once the atomic switch fires.
// In the common case the switch lands in the same batch as the last
// v_pending writes; when the read-store cursor is behind the FSM at
// scan-exhaust time (see requiredIndexedSeq below) the switch is
// deferred to a later tick — the scan-complete flag keeps the task
// alive across ticks until the gate releases it.
type schemaRewriteTask struct {
	ledger     string
	targetType commonpb.TargetType   // account or transaction
	key        string                // metadata field name
	toType     commonpb.MetadataType // target type
	rmapCursor []byte                // last reverse map key processed (nil = start)
	bbKey      []byte                // precomputed key for persistence

	lastProgressLog time.Time
	processedCount  uint64

	// requiredIndexedSeq is the highest FSM log sequence sampled at
	// the start of any batch this task has run. The rewrite reads raw
	// stored values from the FSM Pebble store (via fetchStoredMetadataValue);
	// the FSM is always at least as fresh as the read store, so a value
	// the rewrite encodes can reflect log state newer than what
	// processLogs has ingested into the read index. Holding the atomic
	// switch until `readStore.LastIndexedSequence() >= requiredIndexedSeq`
	// guarantees that when CurrentVersion flips to v_new, every entry in
	// the v_new keyspace corresponds to a log sequence the read index
	// has already processed — preserving the contiguous-prefix invariant
	// every aligned indexed query relies on.
	//
	// Sampled per batch (not per task lifetime) so it tracks the
	// freshest FSM state any batch could have observed. Reset on a
	// retype landing on an existing task (addSchemaRewriteTask):
	// the previous high-water mark no longer applies once toType
	// changes.
	requiredIndexedSeq uint64

	// scanComplete flips when the rmap iteration exhausts. After this
	// point processSchemaRewrite skips the scan and only tries the
	// atomic switch + GC; the task survives in the slice until the
	// requiredIndexedSeq gate releases it. Reset on retype.
	scanComplete bool
}

// schemaRewriteBBKey builds the key for persisting schema rewrite progress.
// Format: [ledgerName padded 64B]S[targetType_byte][key].
func schemaRewriteBBKey(ledgerName string, targetType commonpb.TargetType, key string) []byte {
	bbKey := make([]byte, 0, dal.LedgerNameFixedSize+2+len(key))

	var prefix [dal.LedgerNameFixedSize]byte
	copy(prefix[:], ledgerName)

	bbKey = append(bbKey, prefix[:]...)
	bbKey = append(bbKey, readstore.BackfillKindSchemaRewrite, byte(targetType)) // #nosec G115 -- The index key stores this enum in its canonical single-byte representation.
	bbKey = append(bbKey, key...)

	return bbKey
}

// addSchemaRewriteTask creates a deferred schema rewrite task for a SetMetadataFieldType
// log entry, avoiding duplicates. The ledger name is captured so the
// task's readstore writes and version-state keys address the right
// ledger.
//
// Returns an error if persisting the bumped pending_version (or the
// reset backfill cursor) fails — the caller propagates so the batch
// aborts rather than continuing with a desynced cache vs. read store.
func (b *Builder) addSchemaRewriteTask(cfg *ledgerIndexConfig, ledgerName string, smft *commonpb.SetMetadataFieldTypeLog) error {
	// If a backfill is in flight for the same (ledger, metadata index),
	// reset its cursor to 0 instead of enqueueing a separate
	// schemaRewriteTask. The backfill replays the logs via the
	// per-batch schemaResolver, which reads the current declared_type
	// and writes the forward index under the new type directly — no
	// separate rewrite is needed. This branch runs first because
	// stripBuildingIndexes can temporarily hide the BUILDING index from
	// cfg during initial catch-up: relying solely on cfg.isMetadataIndexed
	// would let a stale backfill resume after a crash-recovered retype.
	//
	// The pending version is BUMPED, orphaning whatever the backfill wrote
	// so far, and the restart fills a fresh keyspace. Refolding the same
	// keyspace under the new type re-encodes each value at its original log
	// sequence, and the retraction of the old encoding lands at that same
	// sequence — where it loses the op-ordering tie to the standing ADD,
	// permanently. A value whose two encodings differ (an out-of-range int,
	// a null that now parses) then stays a member of the abandoned encoding
	// forever. The orphaned half-keyspace is reaped by purgeOrphanVersions.
	indexID := indexes.MetadataID(smft.GetTargetType(), smft.GetKey())
	for _, bt := range b.backfillTasks {
		if bt.ledger != ledgerName || !indexes.Equal(bt.index, indexID) {
			continue
		}

		// The persisted cursor reset must land in the SAME batch as the
		// bumped pending_version. Deleting it out-of-band would leave a
		// window where the new pending version commits while the old
		// non-zero cursor survives: a crash there reloads that cursor for
		// a fresh, empty keyspace, and boot deliberately schedules no
		// reverse-map rewrite for a current_version == 0 state
		// (scheduleResumedRewrites) — so nothing would ever fill the
		// skipped prefix and the promoted index would permanently omit
		// every log below the stale cursor.
		batch := b.wb.Batch()
		if batch == nil {
			// Same contract as bumpPendingVersion below: addSchemaRewriteTask
			// is only ever called with an active batch. Surface it loudly per
			// CLAUDE.md invariant #7.
			return errors.New("invariant: addSchemaRewriteTask called without an active write batch")
		}

		if err := b.readStore.DeleteBackfillProgressInBatch(batch, bt.bbKey); err != nil {
			return fmt.Errorf("resetting persisted backfill cursor on retype: %w", err)
		}

		if err := b.bumpPendingVersion(ledgerName, indexID, smft.GetType()); err != nil {
			return fmt.Errorf("bumping pending_version on retype during backfill: %w", err)
		}

		priorCursor := bt.cursor
		priorAppliedProposalSeq := bt.appliedProposalSeq
		priorLastProgressSeq := bt.lastProgressSeq
		b.recordFoldRollback(func() {
			bt.cursor = priorCursor
			bt.appliedProposalSeq = priorAppliedProposalSeq
			bt.lastProgressSeq = priorLastProgressSeq
		})

		bt.cursor = 0
		bt.appliedProposalSeq = 0
		bt.lastProgressSeq = 0

		return nil
	}

	// No in-flight backfill: only enqueue a rewrite if the index is
	// actually registered (READY). isMetadataIndexed is nil-safe so an
	// unknown ledger (cfg == nil) short-circuits here.
	if !cfg.isMetadataIndexed(smft.GetTargetType(), smft.GetKey()) {
		return nil
	}

	// Bump pending_version in the in-memory cache and persist it in the
	// current batch. The rewrite task will read pending_version from
	// the cache at processSchemaRewrite time to know its target
	// keyspace, and the live write path will dual-write into it.
	if err := b.bumpPendingVersion(ledgerName, indexID, smft.GetType()); err != nil {
		return fmt.Errorf("bumping pending_version on retype: %w", err)
	}

	bbKey := schemaRewriteBBKey(ledgerName, smft.GetTargetType(), smft.GetKey())
	for _, t := range b.schemaRewriteTasks {
		if string(t.bbKey) == string(bbKey) {
			// Type changed again while a rewrite is in flight — restart
			// from scratch since already-processed entries used the old
			// type. The previously-targeted v_pending keyspace becomes
			// an orphan; the bumpPendingVersion call above already
			// promoted pending to a fresh version, and purgeOrphan-
			// Versions cleans the abandoned one at the next boot.
			//
			// requiredIndexedSeq + scanComplete must also clear: the
			// high-water mark and "scan exhausted" flag from the
			// previous declared type no longer reflect what this
			// new rewrite will observe. Keeping scanComplete=true
			// across a retype would let the new rewrite skip its
			// scan entirely and switch into v_new without writing
			// any entries.
			priorTask := *t
			priorTask.rmapCursor = cloneBytes(t.rmapCursor)
			b.recordFoldRollback(func() { *t = priorTask })

			t.toType = smft.GetType()
			t.rmapCursor = nil
			t.processedCount = 0
			t.requiredIndexedSeq = 0
			t.scanComplete = false

			return nil
		}
	}

	task := &schemaRewriteTask{
		ledger:     ledgerName,
		targetType: smft.GetTargetType(),
		key:        smft.GetKey(),
		toType:     smft.GetType(),
		bbKey:      bbKey,
	}
	b.schemaRewriteTasks = append(b.schemaRewriteTasks, task)
	b.recordFoldRollback(func() {
		for i, candidate := range b.schemaRewriteTasks {
			if candidate == task {
				b.schemaRewriteTasks = append(b.schemaRewriteTasks[:i], b.schemaRewriteTasks[i+1:]...)

				return
			}
		}
	})

	return nil
}

// bumpPendingVersion advances the per-replica pending_version for an
// index by 1 (or by max(current,pending)+1 when a rewrite is already
// in flight) and persists the resulting IndexVersionState into the
// current batch. Mirrors the FSM-side increment of
// Index.ForwardEncodingVersion in processSetMetadataFieldType — each
// replica derives its own pending the same way, so the two converge as
// long as every log is seen.
func (b *Builder) bumpPendingVersion(ledgerName string, indexID *commonpb.IndexID, toType commonpb.MetadataType) error {
	canonical := indexes.Canonical(indexID)
	prior, priorExists := b.versionStateFor(ledgerName, canonical)

	base := max(prior.PendingVersion, prior.CurrentVersion, prior.HighWater)
	if base == ^uint32(0) {
		return fmt.Errorf("invariant: IndexVersionState high-water exhausted for %q/%s", ledgerName, canonical)
	}

	// CurrentVersion keeps everything that describes it: its activation
	// sequence and its bound type both belong to the version still being
	// served, and dropping them here would let a stale pin resolve the
	// promoted keyspace as complete (activation) or re-encode live writes
	// under the wrong type mid-window (bound type). A retained previous
	// version stays too — its keyspace is on disk until retirePrevious
	// purges it, and a queued retirement matches on it. Only the pending
	// slot is new: the rewrite's target version, bound to the retype's
	// target type, with a fresh cursor.
	newState := prior
	newState.PendingVersion = base + 1
	newState.HighWater = base + 1
	newState.PendingType, newState.PendingTypeDeclared = toType, true

	batch := b.wb.Batch()
	if batch == nil {
		// addSchemaRewriteTask is only ever called with an active batch
		// (processLogs / indexLogEntry both Init the WriteBatch before
		// dispatching log payloads). A nil batch here means the call
		// site is broken — surface it loudly per CLAUDE.md invariant #7.
		return errors.New("invariant: bumpPendingVersion called without an active write batch")
	}

	if err := b.readStore.WriteIndexVersionState(batch, ledgerName, canonical, newState); err != nil {
		return fmt.Errorf("persisting IndexVersionState: %w", err)
	}

	b.putVersionState(ledgerName, canonical, newState)
	b.recordFoldRollback(func() {
		if priorExists {
			b.putVersionState(ledgerName, canonical, prior)

			return
		}

		if inner := b.indexVersions[ledgerName]; inner != nil {
			delete(inner, canonical)
			if len(inner) == 0 {
				delete(b.indexVersions, ledgerName)
			}
		}
	})

	return nil
}

// removeSchemaRewriteTask removes a schema rewrite task and deletes its persisted progress.
func (b *Builder) removeSchemaRewriteTask(idx int) error {
	task := b.schemaRewriteTasks[idx]

	return removeTaskAndProgress(
		b,
		&b.schemaRewriteTasks,
		idx,
		task.bbKey,
		fmt.Sprintf("schema rewrite cursor for %q/%s", task.ledger, task.key),
	)
}

func (b *Builder) discardCompletedSchemaRewriteTask(idx int) {
	b.schemaRewriteTasks[idx] = b.schemaRewriteTasks[len(b.schemaRewriteTasks)-1]
	b.schemaRewriteTasks = b.schemaRewriteTasks[:len(b.schemaRewriteTasks)-1]
}

// scheduleResumedRewrites reconstructs the in-flight rewrite task list
// at boot from the persisted per-replica state. Every IndexVersionState
// entry with current_version != 0 and pending_version != 0 belongs to a
// schema rewrite that had not reached the atomic switch when this replica
// stopped. A state with current_version == 0 is a creation backfill,
// including one reset into a fresh pending version by a mid-backfill retype;
// loadIndexRegistry already schedules its backfill task. Treating it as a
// reverse-map rewrite would violate that fresh-version contract. For rewrites,
// the dual-write path was active and v_pending was being populated. The
// resumed task carries the same target keyspace (read from the cache),
// the new declared_type (IndexVersionState.PendingType — the value the
// atomic switch will promote into CurrentType) and the rmap cursor
// (read from the persisted BackfillCursor written at the previous
// batch), and continues the rmap scan from where it left off.
func (b *Builder) scheduleResumedRewrites() {
	for ledgerName, inner := range b.indexVersions {
		cfg := b.ledgerConfig(ledgerName)
		if cfg == nil {
			continue
		}

		for canonical, state := range inner {
			if state.CurrentVersion == 0 || state.PendingVersion == 0 {
				continue
			}

			idx, ok := cfg.byCanonical[canonical]
			if !ok || idx.GetId() == nil {
				continue
			}

			meta, ok := idx.GetId().GetKind().(*commonpb.IndexID_Metadata)
			if !ok || meta.Metadata == nil {
				// pending_version on a non-metadata index is impossible
				// under the current versioning rules — surface it as
				// invariant-violated rather than silently swallowing.
				b.logger.WithFields(map[string]any{
					"ledger":    ledgerName,
					"canonical": canonical,
				}).Errorf("invariant: IndexVersionState with pending_version != 0 on non-metadata index")

				continue
			}

			target := meta.Metadata.GetTarget()
			key := meta.Metadata.GetKey()

			bbKey := schemaRewriteBBKey(ledgerName, target, key)

			rawCursor, hasCursor := b.readStore.ReadBackfillCursor(bbKey)

			// The persisted IndexVersionState is the authority on the
			// pending version's bound type: bumpPendingVersion commits
			// PendingType in the same batch that enqueues the rewrite,
			// and the atomic switch copies it into CurrentType — so the
			// rewrite must encode v_pending under exactly this type.
			toType := state.PendingType

			var rmapCursor []byte

			if hasCursor && len(rawCursor) >= 1 {
				// The cursor's leading type byte is a cross-check: it
				// commits in the same batch as the version state, so a
				// mismatch means corrupted persisted artifacts. The scan
				// then restarts from zero under the authoritative type —
				// resuming would extend a keyspace half-encoded under
				// another one.
				if got := commonpb.MetadataType(rawCursor[0]); got != state.PendingType {
					b.logger.WithFields(map[string]any{
						"ledger":      ledgerName,
						"key":         key,
						"cursorType":  got.String(),
						"pendingType": state.PendingType.String(),
					}).Errorf("invariant: resumed rewrite cursor type disagrees with IndexVersionState.PendingType")
				} else if len(rawCursor) > 1 {
					rmapCursor = make([]byte, len(rawCursor)-1)
					copy(rmapCursor, rawCursor[1:])
				}
			}

			b.schemaRewriteTasks = append(b.schemaRewriteTasks, &schemaRewriteTask{
				ledger:     ledgerName,
				targetType: target,
				key:        key,
				toType:     toType,
				bbKey:      bbKey,
				rmapCursor: rmapCursor,
			})

			b.logger.WithFields(map[string]any{
				"ledger":         ledgerName,
				"key":            key,
				"target":         target.String(),
				"pendingVersion": state.PendingVersion,
				"resumeCursor":   len(rmapCursor),
			}).Infof("Resumed in-flight schema rewrite from persisted state")
		}
	}
}

// removeSchemaRewriteTaskByField cancels any in-flight rewrite task matching
// (ledger, target, key). Called when the schema field is removed: the index
// it was rewriting no longer exists, so the task must be discarded
// instead of scanning toward a keyspace nothing will ever serve.
func (b *Builder) removeSchemaRewriteTaskByField(ledgerName string, target commonpb.TargetType, key string) error {
	for i, t := range b.schemaRewriteTasks {
		if t.ledger == ledgerName && t.targetType == target && t.key == key {
			return b.removeSchemaRewriteTask(i)
		}
	}

	return nil
}

// processSchemaRewrite processes a batch of reverse map entries for a schema rewrite task.
// Returns true when the rewrite is complete (no more entries to process).
//
// Versioning: the task targets the v_pending keyspace declared in the
// per-replica IndexVersionState cache (set by addSchemaRewriteTask in
// the same FSM batch that ingested the SetMetadataFieldType log). Live
// dual-writes mirror updates into v_pending as the rewrite progresses;
// v_current entries are left untouched until the atomic switch fires
// on completion.
func (b *Builder) processSchemaRewrite(task *schemaRewriteTask, maxEntries int, stop <-chan struct{}, deadline time.Time) (bool, error) {
	var ns string

	switch task.targetType {
	case commonpb.TargetType_TARGET_TYPE_ACCOUNT:
		ns = readstore.NamespaceAccount
	case commonpb.TargetType_TARGET_TYPE_TRANSACTION:
		ns = readstore.NamespaceTransaction
	default:
		return true, nil
	}

	canonical := indexes.Canonical(indexes.MetadataID(task.targetType, task.key))
	currentVersion, pendingVersion := b.versionFor(task.ledger, canonical)

	if pendingVersion == 0 {
		// The schemaRewriteTask exists but the IndexVersionState cache
		// has no pending_version recorded — addSchemaRewriteTask must
		// have populated it. Surface loudly per CLAUDE.md invariant #7
		// rather than spinning silently: a missing pending here means
		// the rewrite would target the same keyspace as live writes,
		// which can't be right.
		return true, fmt.Errorf("invariant: schemaRewriteTask for %s has no pending_version in the cache", canonical)
	}

	// effectiveCurrentVersion's 0→1 promotion mirrors what the live
	// path uses: a never-built-yet index still has its rmap entries
	// under v=1 (the default the non-V helpers embed).
	if currentVersion == 0 {
		currentVersion = 1
	}

	if currentVersion == pendingVersion {
		// Edge case — task would write into the same keyspace it reads.
		// Treat as already-done so the loop cleans it up.
		return true, nil
	}

	// If a prior batch already exhausted the rmap scan, nothing left to
	// rewrite — only the atomic switch stands between us and the new
	// keyspace. Skip the scan setup (snap + fsmHandle + iter) entirely
	// and try the gated switch directly. This is the second-half of the
	// "scan, then maybe switch later" split forced by the requiredIndexedSeq
	// gate: once the gate fires, the task can finally retire.
	if task.scanComplete {
		return b.tryCommitScanCompleteSwitch(task, canonical, currentVersion, pendingVersion)
	}

	return b.scanSchemaRewrite(task, canonical, ns, currentVersion, pendingVersion, maxEntries, stop, deadline)
}

// schemaRewriteSnapshots pair a read-store view with the canonical FSM view.
type schemaRewriteSnapshots struct {
	read   *pebble.Snapshot
	fsm    *dal.ReadHandle
	fsmSeq uint64
}

func (s *schemaRewriteSnapshots) close() {
	_ = s.fsm.Close()
	_ = s.read.Close()
}

// openSchemaRewriteSnapshots samples the FSM watermark from the same handle
// used to fetch canonical values during this scan slice.
func (b *Builder) openSchemaRewriteSnapshots() (*schemaRewriteSnapshots, error) {
	// Pair two Pebble snapshots: one on the read store (rmap, forward
	// index) and one on the FSM Pebble store (canonical stored values).
	// Both are taken inside processBackgroundTasks, which only runs after
	// processLogs has drained — there are no concurrent FSM writers, so the
	// FSM snapshot is at least as fresh as the rmap snapshot. Sourcing the
	// re-encoded value from the raw stored value (not from the rmap, which
	// may already hold a lossy projection from a previous retype) makes the
	// rewrite a pure function of stored state. Cancel-and-restart on a new
	// SetMetadataFieldType is therefore safe: re-running with a new toType
	// always produces the same result for the same stored value.
	snap := b.readStore.NewSnapshot()

	fsmHandle, err := b.pebbleStore.NewReadHandle()
	if err != nil {
		_ = snap.Close()

		return nil, fmt.Errorf("opening FSM snapshot for schema rewrite: %w", err)
	}

	// Sample the highest FSM log sequence this batch could read from.
	// fetchStoredMetadataValue below returns FSM-latest values, so the
	// forward entries we'll write may reflect log state newer than what
	// processLogs has ingested into the read store. Hold the atomic
	// switch (further down) until LastIndexedSequence catches up to
	// this watermark — otherwise post-switch the v_new keyspace would
	// serve rows reflecting state ahead of the read-store cursor,
	// breaking the contiguous-prefix invariant aligned readers rely on.
	//
	// Sampled per batch and accumulated as a max so the gate tracks
	// the freshest FSM state any of this task's batches could have
	// observed.
	fsmSeq, sampleErr := query.ReadLastSequence(fsmHandle)
	if sampleErr != nil {
		_ = fsmHandle.Close()
		_ = snap.Close()

		return nil, fmt.Errorf("sampling FSM log sequence for schema-rewrite gate: %w", sampleErr)
	}

	return &schemaRewriteSnapshots{read: snap, fsm: fsmHandle, fsmSeq: fsmSeq}, nil
}

// scanSchemaRewrite owns the two snapshots and the write batch for one
// cursor-bounded slice. The cursor is committed with the pending-version rows.
func (b *Builder) scanSchemaRewrite(
	task *schemaRewriteTask, canonical, ns string, currentVersion, pendingVersion uint32,
	maxEntries int, stop <-chan struct{}, deadline time.Time,
) (bool, error) {
	kb := dal.NewKeyBuilder()
	done := false

	rmapPrefix := readstore.ReverseMapVersionPrefix(kb, task.ledger, ns, task.key, currentVersion)
	upper := readstore.IncrementBytes(rmapPrefix)

	snapshots, err := b.openSchemaRewriteSnapshots()
	if err != nil {
		return false, err
	}
	defer snapshots.close()

	fsmSeq := snapshots.fsmSeq

	if fsmSeq > task.requiredIndexedSeq {
		task.requiredIndexedSeq = fsmSeq
	}

	var lowerBound []byte
	if len(task.rmapCursor) > 0 {
		lowerBound = task.rmapCursor
	} else {
		lowerBound = rmapPrefix
	}

	iter, err := snapshots.read.NewIter(&pebble.IterOptions{
		LowerBound: lowerBound,
		UpperBound: upper,
	})
	if err != nil {
		return false, err
	}

	defer func() { _ = iter.Close() }()

	// Seek to (or past) the cursor. iterValid tracks whether there's
	// anything left to scan after this seek; an empty / fully-cursored
	// rmap sets iterValid=false → the scan loop is a no-op and the
	// switch path below sees done=true. We deliberately do NOT
	// early-return here any more (pre-F3 the function returned done=true
	// before opening the batch, skipping the seq gate and firing the
	// switch unconditionally on empty rmap).
	iterValid := false
	if len(task.rmapCursor) > 0 {
		if iter.First() {
			iterValid = true
			// If the first key equals the cursor, skip it (already processed).
			if string(iter.Key()) == string(task.rmapCursor) {
				iterValid = iter.Next()
			}
		}
	} else {
		iterValid = iter.First()
	}

	// Bind the WriteBatch to a fresh Pebble batch so the rewrite can
	// use the version-aware helpers (ReplaceMetadataIndexV /
	// DeleteMetadataEntryWithPreviousV) and benefit from the
	// read-your-writes rmap overlay across multiple entities within
	// the same batch. Cancel-on-error / Commit-on-success below
	// guarantees we never leave the batch dangling.
	batch := b.readStore.NewBatch()
	b.initBatch(batch)
	committed := false

	// The rewrite stamps events with the FSM state it reads from; the
	// atomic switch is gated on the read-store cursor reaching that same
	// sequence, so every queryable pin at v_pending sees these events.
	b.wb.SetEventSequence(fsmSeq)

	defer func() {
		if !committed {
			b.discardBatch(batch)
		}
	}()

	if !iterValid {
		// Nothing to scan in this batch — the rmap is empty for this
		// (ns, key) or the cursor already covers everything. Fall
		// through to the switch path so the seq gate decides whether
		// to retire the task now or defer to a later tick.
		done = true
	}

	scanned := 0
	rewritten := 0
	var lastScannedKey []byte

scan:
	for ; iter.Valid(); iter.Next() {
		if scanned >= maxEntries || !time.Now().Before(deadline) {
			break
		}

		k := iter.Key()

		select {
		case <-stop:
			break scan
		default:
		}

		lastScannedKey = cloneBytes(k)
		scanned++

		if err := b.rewriteSchemaEntry(task, kb, snapshots.fsm, ns, currentVersion, pendingVersion, k); err != nil {
			return false, err
		}
		rewritten++
	}

	// Check if we've exhausted the prefix.
	if !iter.Valid() {
		done = true
	}

	task.processedCount += uint64(rewritten)

	// Persist cursor into the same batch.
	if lastScannedKey != nil {
		task.rmapCursor = lastScannedKey
		// Value format: [toType_byte][rmapCursor...]
		val := make([]byte, 1+len(lastScannedKey))
		val[0] = byte(task.toType) // #nosec G115 -- The index key stores this enum in its canonical single-byte representation.
		copy(val[1:], lastScannedKey)

		if err := b.readStore.WriteBackfillCursor(batch, task.bbKey, val); err != nil {
			return false, err
		}
	}

	done, err = b.commitSchemaRewriteScan(task, batch, canonical, currentVersion, pendingVersion, done, &committed)
	if err != nil {
		return false, err
	}

	return done, nil
}

// commitSchemaRewriteScan commits pending rows and cursor, promoting in the same
// batch only when the scan and both activation gates have completed.
func (b *Builder) commitSchemaRewriteScan(
	task *schemaRewriteTask, batch *dal.WriteSession, canonical string,
	currentVersion, pendingVersion uint32, done bool, committed *bool,
) (bool, error) {
	// Atomic switch: when the rewrite has just finished its last entry,
	// promote v_pending to local_current_version. v_old stays on disk,
	// named by the state as the retained previous version, so a read the
	// promotion cannot yet serve — its flush is pending, or the read is
	// pinned below the activation — is answered from v_old; retirePrevious
	// purges it once neither applies.
	//
	// The switch is GATED on `LastIndexedSequence >= requiredIndexedSeq`
	// (the FSM watermark accumulated during the scan above) and on no
	// earlier promotion of the index still being unflushed or retained
	// (promotionBlocked). If either holds, freeze the task in the
	// scanComplete state — the next call to processSchemaRewrite will
	// route through tryCommitScanCompleteSwitch and fire the switch
	// once the gates release. Splitting the switch into its own batch
	// in the laggy case is safe: v_pending is fully populated and
	// v_current keeps serving queries.
	var (
		didSwitch bool
		newState  readstore.IndexVersionState
	)

	if done {
		task.scanComplete = true

		lastSeq, seqErr := b.readStore.LastIndexedSequence()
		if seqErr != nil {
			return false, fmt.Errorf("reading indexer progress for schema-rewrite gate: %w", seqErr)
		}

		if lastSeq < task.requiredIndexedSeq || b.promotionBlocked(task.ledger, canonical) {
			// Read store is behind the FSM we observed, or an earlier
			// promotion is still in flight or retained — defer the switch.
			// Commit only what's in `batch` (cursor + v_pending writes
			// from this scan iteration). The task survives to the next
			// tick via the scanComplete branch at the top of the function.
			done = false
		} else {
			prior, _ := b.versionStateFor(task.ledger, canonical)
			newState = promotedState(prior, pendingVersion, task.requiredIndexedSeq, lastSeq)

			if err := b.writePromotion(batch, task.ledger, canonical, newState); err != nil {
				return false, fmt.Errorf("persisting atomic version switch: %w", err)
			}
			if err := b.readStore.DeleteBackfillProgressInBatch(batch, task.bbKey); err != nil {
				return false, fmt.Errorf("deleting completed schema-rewrite cursor: %w", err)
			}

			didSwitch = true
		}
	}

	var commitErr error
	if didSwitch {
		commitErr = b.commitPromotion(task.ledger, canonical, pendingVersion, b.flushWriteBatch)
	} else {
		commitErr = b.flushWriteBatch()
	}

	if commitErr != nil {
		return false, fmt.Errorf("committing schema rewrite batch: %w", commitErr)
	}
	*committed = true

	if didSwitch {
		b.finishPromotion(task.ledger, canonical, newState)
		b.logger.WithFields(map[string]any{
			"ledger":          task.ledger,
			"key":             task.key,
			"toType":          task.toType.String(),
			"fromVersion":     currentVersion,
			"toVersion":       pendingVersion,
			"retainedVersion": currentVersion,
			"processedCount":  task.processedCount,
		}).Infof("Schema rewrite atomic switch — local_current_version advanced")
	}

	return done, nil
}

// rewriteSchemaEntry replaces one pending-version row from canonical FSM state.
func (b *Builder) rewriteSchemaEntry(
	task *schemaRewriteTask, kb *dal.KeyBuilder, fsmHandle dal.PebbleReader, ns string,
	currentVersion, pendingVersion uint32, k []byte,
) error {
	rk, err := parseScopedReverseMapKey(k, task.ledger, ns)
	if err != nil {
		return fmt.Errorf("schema rewrite: %w", err)
	}

	entityID, entryVersion := rk.EntityID, rk.Version

	// The iterator is bounded to exactly (field, v_current). A mismatch
	// means either the stored key or the key-range contract is corrupt;
	// silently skipping would allow an incomplete rewrite to switch.
	if rk.MetadataKey != task.key || entryVersion != currentVersion {
		return fmt.Errorf(
			"invariant: schema rewrite range for field %q v=%d yielded field %q v=%d",
			task.key, currentVersion, rk.MetadataKey, entryVersion,
		)
	}

	rawValue, lookupErr := b.fetchStoredMetadataValue(fsmHandle, task.ledger, task.targetType, task.key, entityID)
	if lookupErr != nil {
		return fmt.Errorf("reading stored metadata from FSM at key %x: %w", k, lookupErr)
	}

	// The v_pending rmap may already hold an entry for this entity
	// (live dual-write touched it between retype and the rewrite).
	// Look that up so we delete the matching forward / eidx rows
	// before writing the rewrite's value — otherwise leftover live
	// entries shadow the rewrite under a stale encoding.
	pendingRmapKey := metadataReverseMapKeyV(kb, task.ledger, task.targetType, entityID, task.key, pendingVersion)

	pendingOldEncoded, lookupErr := b.reverseMapValue(pendingRmapKey)
	if lookupErr != nil {
		return fmt.Errorf("reading pending-version reverse map: %w", lookupErr)
	}

	// If the FSM has nothing for this entity (deleted between writes
	// and rewrite), drop the v_pending entry (if any). v_current is
	// left intact — queries that still read v_current keep working
	// against the existing snapshot, and v_current's GC happens
	// when the atomic switch fires.
	if rawValue == nil {
		if pendingOldEncoded != nil {
			if derr := b.wb.DeleteMetadataEntryWithPreviousV(
				kb, pendingRmapKey,
				task.ledger, ns, task.key, pendingVersion,
				pendingOldEncoded, entityID,
			); derr != nil {
				return fmt.Errorf("deleting v_pending entry for missing FSM value: %w", derr)
			}
		}

		return nil
	}

	newMV := commonpb.ConvertMetadataValue(rawValue, task.toType)
	newEncoded := readstore.EncodeMetadataValue(nil, newMV)

	// ReplaceMetadataIndexV at v_pending deletes the old v_pending
	// forward/eidx (if any), writes the new ones, and updates the
	// v_pending rmap row. v_current is untouched.
	if err := b.wb.ReplaceMetadataIndexV(
		kb, pendingRmapKey,
		task.ledger, ns, task.key, pendingVersion,
		newEncoded, pendingOldEncoded, entityID,
	); err != nil {
		return fmt.Errorf("writing v_pending metadata entry: %w", err)
	}

	return nil
}

// tryCommitScanCompleteSwitch handles the second half of a rewrite
// whose rmap scan exhausted in a prior batch (task.scanComplete=true)
// but whose atomic switch was deferred because the read-store cursor
// hadn't caught up to the FSM log seq the rewrite observed, or an
// earlier promotion of the index was still in flight or retained. Each
// tick re-checks the gates; once both release it opens a small batch
// with just `WriteIndexVersionState` and commits.
//
// Returns (true, nil) when the switch committed and the task can be
// retired; (false, nil) when a gate hasn't released yet (keep the
// task alive); (false, err) on commit failure.
func (b *Builder) tryCommitScanCompleteSwitch(
	task *schemaRewriteTask, canonical string,
	currentVersion, pendingVersion uint32,
) (bool, error) {
	lastSeq, err := b.readStore.LastIndexedSequence()
	if err != nil {
		return false, fmt.Errorf("reading indexer progress for schema-rewrite gate: %w", err)
	}

	if lastSeq < task.requiredIndexedSeq || b.promotionBlocked(task.ledger, canonical) {
		// Gate still closed — task survives, retry next tick.
		return false, nil
	}

	batch := b.readStore.NewBatch()
	b.initBatch(batch)
	committed := false

	defer func() {
		if !committed {
			b.discardBatch(batch)
		}
	}()

	prior, _ := b.versionStateFor(task.ledger, canonical)
	newState := promotedState(prior, pendingVersion, task.requiredIndexedSeq, lastSeq)

	if err := b.writePromotion(batch, task.ledger, canonical, newState); err != nil {
		return false, fmt.Errorf("persisting atomic version switch: %w", err)
	}
	if err := b.readStore.DeleteBackfillProgressInBatch(batch, task.bbKey); err != nil {
		return false, fmt.Errorf("deleting completed schema-rewrite cursor: %w", err)
	}

	if err := b.commitPromotion(task.ledger, canonical, pendingVersion, b.flushWriteBatch); err != nil {
		return false, fmt.Errorf("committing deferred schema-rewrite switch: %w", err)
	}

	committed = true

	b.finishPromotion(task.ledger, canonical, newState)
	b.logger.WithFields(map[string]any{
		"ledger":             task.ledger,
		"key":                task.key,
		"toType":             task.toType.String(),
		"fromVersion":        currentVersion,
		"toVersion":          pendingVersion,
		"retainedVersion":    currentVersion,
		"processedCount":     task.processedCount,
		"requiredIndexedSeq": task.requiredIndexedSeq,
		"lastIndexedSeq":     lastSeq,
	}).Infof("Schema rewrite deferred atomic switch — gate released, local_current_version advanced")

	return true, nil
}

// promotedState is the version state after a rewrite switch: pending becomes
// current under its bound type, and the version it replaces is retained with
// its own binding and activation until retirePrevious purges it. validThrough
// is the fold cursor at the switch — the last log the replaced keyspace
// received, past which PinnedVersionResolver refuses to serve it.
func promotedState(prior readstore.IndexVersionState, pending uint32, activation, validThrough uint64) readstore.IndexVersionState {
	return readstore.IndexVersionState{
		CurrentVersion:             pending,
		ActivationSequence:         activation,
		HighWater:                  pending,
		CurrentType:                prior.PendingType,
		CurrentTypeDeclared:        prior.PendingTypeDeclared,
		PreviousVersion:            prior.CurrentVersion,
		PreviousType:               prior.CurrentType,
		PreviousTypeDeclared:       prior.CurrentTypeDeclared,
		PreviousActivationSequence: prior.ActivationSequence,
		PreviousValidThrough:       validThrough,
	}
}

// metadataReverseMapKeyV returns the reverse-map key for an entity at a
// given forward-encoding version. entityID is the raw byte form held by
// the rmap key (account address bytes for accounts, 8-byte BE txID for
// transactions).
func metadataReverseMapKeyV(
	kb *dal.KeyBuilder,
	ledger string,
	target commonpb.TargetType,
	entityID []byte,
	metaKey string,
	version uint32,
) []byte {
	switch target {
	case commonpb.TargetType_TARGET_TYPE_ACCOUNT:
		return readstore.AccountReverseMapKeyV(kb, ledger, string(entityID), metaKey, version)
	case commonpb.TargetType_TARGET_TYPE_TRANSACTION:
		if len(entityID) != 8 {
			return nil
		}

		txID := binary.BigEndian.Uint64(entityID)

		return readstore.TransactionReverseMapKeyV(kb, ledger, txID, metaKey, version)
	}

	return nil
}

// processBackgroundTasks advances both backfill and schema rewrite tasks using
// round-robin scheduling with a time budget.
// When a backfill catches up to globalCursor, completeBackfill performs the
// local atomic switch and the task is dropped.
func (b *Builder) processBackgroundTasks(ctx context.Context, stop <-chan struct{}, globalCursor uint64) {
	b.processBackfills(ctx, stop, globalCursor)
	b.processSchemaRewrites(ctx, stop)
}

// processSchemaRewrites advances schema rewrite tasks with a time budget.
//
// A task lives in the slice while the rmap scan is still consuming
// entries. processSchemaRewrite returns done==true on the final batch,
// in which the atomic switch (current ← pending, v_old retained) has
// already landed. We remove the task immediately on that same iteration
// — no cluster-wide IndexReady proposal, no waiting, no Phase 2/3.
// The local replica's IndexVersionState is the source of truth for
// queries; the atomic switch's batch commit is the "rewrite complete"
// signal.
func (b *Builder) processSchemaRewrites(ctx context.Context, stop <-chan struct{}) {
	if len(b.schemaRewriteTasks) == 0 {
		return
	}

	deadline := time.Now().Add(b.backfillBudget)
	maxEntriesPerBatch := 500

	i := 0
	for i < len(b.schemaRewriteTasks) && time.Now().Before(deadline) {
		select {
		case <-stop:
			return
		default:
		}

		task := b.schemaRewriteTasks[i]

		done, err := b.processSchemaRewrite(task, maxEntriesPerBatch, stop, deadline)
		if err != nil {
			b.logger.WithFields(map[string]any{
				"ledger": task.ledger,
				"key":    task.key,
				"error":  err,
			}).Errorf("Error processing schema rewrite")

			i++

			continue
		}

		now := time.Now()
		if task.lastProgressLog.IsZero() || now.Sub(task.lastProgressLog) >= 10*time.Second {
			b.logger.WithFields(map[string]any{
				"ledger":       task.ledger,
				"key":          task.key,
				"toType":       task.toType.String(),
				"processed":    task.processedCount,
				"scanComplete": task.scanComplete,
			}).Infof("Schema rewrite progress")

			task.lastProgressLog = now
		}

		if done {
			b.logger.WithFields(map[string]any{
				"ledger":    task.ledger,
				"key":       task.key,
				"toType":    task.toType.String(),
				"processed": task.processedCount,
			}).Infof("Schema rewrite complete")

			b.discardCompletedSchemaRewriteTask(i)

			continue
		}

		i++
	}
}

// processBackfills advances backfill tasks using round-robin scheduling with a
// time budget. Each task gets an equal share of the budget per tick, preventing
// starvation when multiple indexes are building concurrently.
// When a backfill catches up to globalCursor, completeBackfill performs the
// local atomic switch and the task is dropped.
func (b *Builder) processBackfills(ctx context.Context, stop <-chan struct{}, globalCursor uint64) {
	if len(b.backfillTasks) == 0 {
		return
	}

	deadline := time.Now().Add(b.backfillBudget)
	perTaskBudget := b.backfillBudget / time.Duration(len(b.backfillTasks))
	tasksProcessed := 0

	for tasksProcessed < len(b.backfillTasks) && time.Now().Before(deadline) {
		select {
		case <-stop:
			return
		default:
		}

		// Wrap around.
		if b.nextBackfillIdx >= len(b.backfillTasks) {
			b.nextBackfillIdx = 0
		}

		task := b.backfillTasks[b.nextBackfillIdx]

		if task.cursor >= globalCursor {
			// Backfill caught up to the global indexer cursor. Every index
			// kind (metadata and builtin tx/account/log) uses the same
			// per-replica IndexVersionState, so completeBackfill promotes
			// pending → current locally and then the task is dropped.
			if err := b.completeBackfill(task); err != nil {
				b.logger.WithFields(map[string]any{
					"ledger": task.ledger,
					"index":  backfillIndexName(task.index),
					"error":  err,
				}).Errorf("Failed to finalize backfill")

				b.nextBackfillIdx++
				tasksProcessed++

				continue
			}

			b.logger.WithFields(map[string]any{
				"ledger": task.ledger,
				"index":  backfillIndexName(task.index),
				"cursor": task.cursor,
			}).Infof("Backfill complete — local atomic switch applied")

			b.backfillTasks[b.nextBackfillIdx] = b.backfillTasks[len(b.backfillTasks)-1]
			b.backfillTasks = b.backfillTasks[:len(b.backfillTasks)-1]

			continue
		}

		// Process this task with its share of the budget.
		taskDeadline := time.Now().Add(perTaskBudget)

		var err error
		if isPostingIndex(task.index) {
			err = b.processBackfillPostings(ctx, stop, task, taskDeadline)
		} else {
			err = b.processBackfill(ctx, stop, task, taskDeadline)
		}

		if err != nil {
			b.logger.WithFields(map[string]any{
				"ledger": task.ledger,
				"index":  backfillIndexName(task.index),
				"cursor": task.cursor,
				"error":  err,
			}).Errorf("Error processing backfill")
		}

		// Periodic progress logging.
		now := time.Now()
		if task.lastProgressLog.IsZero() || now.Sub(task.lastProgressLog) >= 10*time.Second {
			elapsed := now.Sub(task.lastProgressLog).Seconds()

			var rate float64
			if !task.lastProgressLog.IsZero() && elapsed > 0 {
				rate = float64(task.cursor-task.lastProgressSeq) / elapsed
			}

			var pct float64
			if globalCursor > 0 {
				pct = float64(task.cursor) / float64(globalCursor) * 100
			}

			b.logger.WithFields(map[string]any{
				"ledger": task.ledger,
				"index":  backfillIndexName(task.index),
				"cursor": task.cursor,
				"target": globalCursor,
				"pct":    fmt.Sprintf("%.1f%%", pct),
				"rate":   fmt.Sprintf("%.0f entries/s", rate),
			}).Infof("Backfill progress")

			task.lastProgressLog = now
			task.lastProgressSeq = task.cursor
		}

		b.nextBackfillIdx++
		tasksProcessed++
	}
}

// backfillBatchSize is the number of log entries per Pebble batch commit
// during backfill. Larger than DefaultBatchSize to amortize write overhead
// while keeping memory bounded.
const backfillBatchSize = 10_000

// completeBackfill finalizes a backfill task that has caught up to the
// global indexer cursor. Performs the local atomic switch
// (current ← pending, pending ← 0) in a fresh batch and updates the
// in-memory cache after commit. Covers both metadata indexes (where
// the dual-write path also targets v_pending) and builtin indexes
// (tx/account/log) — the unified IndexVersionState is the per-replica
// "this index is ready to serve queries" signal.
//
// Note: nothing is retained here because a backfill builds v_pending
// from scratch — there's no v_old on this replica. (The only versioned
// predecessor that exists is the never-built v=0 sentinel, which has no
// on-disk keyspace.)
func (b *Builder) completeBackfill(task *backfillTask) error {
	canonical := indexes.Canonical(task.index)
	_, pending := b.versionFor(task.ledger, canonical)

	if pending == 0 {
		// No pending version was ever recorded — handleCreatedIndexLog
		// always allocates pending=HighWater+1 for a fresh CreateIndex.
		// This branch means the cache lost the entry (snapshot install, manual
		// state drop). Surface loudly per the project's invariant rule:
		// the backfill ran but has nowhere to promote into.
		return fmt.Errorf("invariant: backfill complete on %s/%s but IndexVersionState has no pending_version",
			task.ledger, canonical)
	}

	prior, _ := b.versionStateFor(task.ledger, canonical)
	newState := readstore.IndexVersionState{
		CurrentVersion:      pending,
		PendingVersion:      0,
		HighWater:           pending,
		CurrentType:         prior.PendingType,
		CurrentTypeDeclared: prior.PendingTypeDeclared,
	}

	batch := b.readStore.NewBatch()
	if err := b.writePromotion(batch, task.ledger, canonical, newState); err != nil {
		b.discardBatch(batch)

		return fmt.Errorf("persisting backfill atomic switch: %w", err)
	}
	if err := b.readStore.DeleteBackfillProgressInBatch(batch, task.bbKey); err != nil {
		_ = batch.Cancel()

		return fmt.Errorf("deleting completed backfill cursor: %w", err)
	}

	if err := b.commitPromotion(task.ledger, canonical, pending, batch.Commit); err != nil {
		b.discardBatch(batch)

		return fmt.Errorf("committing backfill atomic switch: %w", err)
	}

	b.finishPromotion(task.ledger, canonical, newState)

	return nil
}

// processBackfill reads logs from Pebble using a single iterator and indexes
// them in batches using only the backfilling index's configuration.
// The iterator stays open across batches to avoid repeated NewIter/First
// overhead during catch-up. Processing continues until the deadline is reached
// or EOF. Existence writes are skipped.
func (b *Builder) processBackfill(ctx context.Context, stop <-chan struct{}, task *backfillTask, deadline time.Time) error {
	handle, err := b.pebbleStore.NewDirectReadHandle()
	if err != nil {
		return fmt.Errorf("creating read handle for backfill: %w", err)
	}

	defer func() { _ = handle.Close() }()

	// Per-batch schema resolver shared with the replay below. Without it,
	// historical SavedMetadata/CreatedTransaction logs replayed during a
	// metadata-index backfill would skip the declared-type coercion and
	// the forward index would key entries under the raw client type.
	b.batchSchema = newSchemaResolver(handle, b.attrs)
	defer func() { b.batchSchema = nil }()

	logsCursor, err := query.ReadLogsSince(ctx, handle, task.cursor, dal.WithReuse(), dal.WithResetFunc(resetLogForReuse))
	if err != nil {
		return err
	}

	defer func() { _ = logsCursor.Close() }()

	// Build a temporary index config with only the backfilling index enabled.
	cfg := b.buildBackfillConfig(task)

	var proposals *appliedProposalSync
	if cfg.indexesPostingAddressMappings() {
		proposals, err = newAppliedProposalSync(ctx, handle, task.appliedProposalSeq)
		if err != nil {
			return fmt.Errorf("creating applied proposal sync for backfill: %w", err)
		}

		defer func() { _ = proposals.close() }()
	}

	for time.Now().Before(deadline) {
		select {
		case <-stop:
			return nil
		default:
		}

		var (
			batchCount int
			lastSeq    uint64
			eof        bool
		)

		batch := b.readStore.NewBatch()
		b.initBatch(batch)

		for batchCount < backfillBatchSize {
			log, err := logsCursor.Next()
			if err != nil {
				if errors.Is(err, io.EOF) {
					eof = true

					break
				}

				_ = batch.Cancel()

				return err
			}
			lastSeq = log.GetSequence()
			batchCount++

			if deleted := log.GetPayload().GetDeleteLedger(); deleted != nil {
				if deleted.GetName() == task.ledger {
					if err := b.purgeBackfillTaskGeneration(task); err != nil {
						_ = batch.Cancel()

						return err
					}
					b.clearAccountAssetDedupAfterLedgerDelete()
				}

				continue
			}

			// This task only builds task.ledger's index, but the cursor
			// replays the GLOBAL log and indexLogEntry keys writes by the
			// log's own ledger — a foreign log would pass the task config's
			// gates and write forward+rmap rows into ITS ledger's keyspace
			// for a field that ledger never indexed. Skip foreign logs,
			// exactly as processBackfillPostings does.
			apply := log.GetPayload().GetApply()
			if apply == nil || apply.GetLedgerName() != task.ledger {
				continue
			}
			ledgerLog := apply.GetLog()
			if ledgerLog == nil || ledgerLog.GetData() == nil {
				_ = batch.Cancel()

				return fmt.Errorf("invariant: ledger %q has malformed log payload at global sequence %d", task.ledger, log.GetSequence())
			}

			// log_date is intentionally broader than business HISTORY: it indexes
			// every ledger-local log, including CONTROL. Write only the date row;
			// dispatching CONTROL payloads would replay config handlers.
			if isLogDateIndex(task.index) {
				if err := b.backfillLogDateRow(cfg, log); err != nil {
					_ = batch.Cancel()

					return err
				}

				continue
			}

			category := commonpb.LedgerLogCategoryOf(ledgerLog.GetData())
			if category == commonpb.LedgerLogCategory_LEDGER_LOG_CATEGORY_UNSPECIFIED {
				_ = batch.Cancel()

				return fmt.Errorf("invariant: unclassified ledger log payload %T at global sequence %d", ledgerLog.GetData().GetPayload(), log.GetSequence())
			}
			if !isHistoryLog(log) {
				// A CONTROL log can carry a terminal account purge (for
				// example, AddAccountType). Fold the annotation without
				// replaying the control handler during index backfill.
				if len(ledgerLog.GetPurgedAccounts()) > 0 {
					b.wb.SetEventSequence(log.GetSequence())
					if err := b.indexPurgedAccounts(cfg, task.ledger, ledgerLog.GetPurgedAccounts()); err != nil {
						_ = batch.Cancel()

						return err
					}
				}

				continue
			}

			if err := b.indexLogEntry(cfg, log, proposals); err != nil {
				_ = batch.Cancel()

				return err
			}
		}

		// AppliedProposal cursor errors set during indexLogEntry must be
		// surfaced BEFORE the batch is flushed: every excludedForLog call
		// in this batch could have stashed an iterErr (coverage mismatch
		// or corrupt proto) and returned an empty exclusion set, in which
		// case the per-log mappings already written into b.wb are
		// incomplete. Committing them would persist account->tx mappings
		// for volumes that should have been excluded.
		if proposals != nil {
			if err := proposals.err(); err != nil {
				_ = batch.Cancel()

				return fmt.Errorf("applied proposal cursor failed: %w", err)
			}
		}

		// Persist backfill cursor and flush.
		if batchCount > 0 {
			if err := b.readStore.WriteBackfillProgress(batch, task.bbKey, lastSeq); err != nil {
				_ = batch.Cancel()

				return err
			}

			if err := b.flushWriteBatch(); err != nil {
				return err
			}
		} else {
			_ = batch.Cancel()
		}

		if batchCount == 0 {
			break
		}

		task.cursor = lastSeq
		if proposals != nil {
			proposals.advanceBefore(lastSeq + 1)
			if err := proposals.err(); err != nil {
				return fmt.Errorf("applied proposal cursor failed: %w", err)
			}
			task.appliedProposalSeq = proposals.resumeSequence()
		}

		if eof {
			break
		}
	}

	return nil
}

// buildBackfillConfig creates a temporary ledgerIndexConfig containing only
// the backfilling index enabled.
func (b *Builder) buildBackfillConfig(task *backfillTask) *ledgerIndexConfig {
	cfg := newLedgerIndexConfig()
	cfg.initialBackfill = true
	if task.index == nil {
		return cfg
	}

	cfg.byCanonical[indexes.Canonical(task.index)] = &commonpb.Index{
		Id: task.index,
	}

	return cfg
}

// isHistoryLog delegates the business-history decision to the exhaustive
// protobuf annotation table generated by protoc-gen-ledger-log-category.
func isHistoryLog(log *commonpb.Log) bool {
	if log.GetPayload() == nil {
		return false
	}

	applyLog, ok := log.GetPayload().GetType().(*commonpb.LogPayload_Apply)
	if !ok {
		return false
	}

	if applyLog.Apply.GetLog() == nil || applyLog.Apply.GetLog().GetData() == nil {
		return false
	}

	return commonpb.IsLedgerHistoryPayload(applyLog.Apply.GetLog().GetData())
}

func (b *Builder) purgeBackfillTaskGeneration(task *backfillTask) error {
	if task == nil || task.index == nil || b.wb == nil || b.wb.Batch() == nil {
		return errors.New("invariant: historical DeleteLedger reached backfill without an active task batch")
	}

	deletePrefix := func(prefix byte) error {
		return readstore.DeleteLedgerIndexPrefix(b.wb.Batch(), prefix, task.ledger)
	}

	switch kind := task.index.GetKind().(type) {
	case *commonpb.IndexID_TxBuiltin:
		switch kind.TxBuiltin {
		case commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_ID:
			// Transaction IDs are inherent in the primary transaction key and
			// own no readstore projection to purge. Crossing the generation
			// boundary is nevertheless valid for this scheduled index kind.
			return nil
		case commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_ADDRESS:
			return deletePrefix(readstore.PrefixAccountTx)
		case commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_SOURCE_ADDRESS:
			return deletePrefix(readstore.PrefixSourceAccountTx)
		case commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_DESTINATION_ADDRESS:
			return deletePrefix(readstore.PrefixDestinationAccountTx)
		case commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_REFERENCE:
			return deletePrefix(readstore.PrefixTransactionReference)
		case commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_TIMESTAMP:
			return deletePrefix(readstore.PrefixTransactionTimestamp)
		case commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_INSERTED_AT:
			return deletePrefix(readstore.PrefixTransactionInsertedAt)
		case commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_REVERTED_AT:
			return deletePrefix(readstore.PrefixTransactionRevertedAt)
		default:
			return fmt.Errorf("invariant: unsupported transaction backfill index %v", kind.TxBuiltin)
		}
	case *commonpb.IndexID_AccountBuiltin:
		if kind.AccountBuiltin != commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_ASSET {
			return fmt.Errorf("invariant: unsupported account backfill index %v", kind.AccountBuiltin)
		}

		return b.deleteAccountAssetIndexes(task.ledger)
	case *commonpb.IndexID_LogBuiltin:
		if kind.LogBuiltin != commonpb.LogBuiltinIndex_LOG_BUILTIN_INDEX_DATE {
			return fmt.Errorf("invariant: unsupported log backfill index %v", kind.LogBuiltin)
		}

		return deletePrefix(readstore.PrefixLedgerLogDate)
	case *commonpb.IndexID_Metadata:
		if kind.Metadata == nil {
			return errors.New("invariant: nil metadata backfill index")
		}
		ns := namespaceForTarget(kind.Metadata.GetTarget())
		if ns == "" {
			return fmt.Errorf("invariant: unsupported metadata backfill target %v", kind.Metadata.GetTarget())
		}
		key := kind.Metadata.GetKey()
		if err := deleteReadStoreRange(b.wb.Batch(), readstore.MetadataIndexFieldPrefix(b.kb, task.ledger, ns, key)); err != nil {
			return err
		}
		if err := deleteReadStoreRange(b.wb.Batch(), readstore.EntityExistsFieldPrefix(b.kb, task.ledger, ns, key)); err != nil {
			return err
		}

		return b.purgeReverseMapForKey(b.kb, task.ledger, ns, key)
	default:
		return fmt.Errorf("invariant: unsupported backfill index kind %T", task.index.GetKind())
	}
}

// fetchStoredMetadataValue reads the raw stored metadata value from the FSM
// Pebble zone for a given (ledger, target, key, entityID). Returns nil when
// the value is not present (entity deleted, key never set, transaction state
// gone). The schema rewrite uses this as its canonical source so re-encoding
// is a pure function of stored state — independent of what the rmap currently
// holds (which may be a lossy projection from a prior retype).
func (b *Builder) fetchStoredMetadataValue(
	reader dal.PebbleReader,
	ledgerName string,
	targetType commonpb.TargetType,
	key string,
	entityID []byte,
) (*commonpb.MetadataValue, error) {
	switch targetType {
	case commonpb.TargetType_TARGET_TYPE_ACCOUNT:
		canonicalKey := domain.MetadataKey{
			AccountKey: domain.AccountKey{
				LedgerName: ledgerName,
				Account:    string(entityID),
			},
			Key: key,
		}.Bytes()

		v, err := b.attrs.Metadata.Get(reader, canonicalKey)
		if errors.Is(err, domain.ErrNotFound) {
			return nil, nil
		}

		if err != nil {
			return nil, err
		}

		return v, nil
	case commonpb.TargetType_TARGET_TYPE_TRANSACTION:
		if len(entityID) != 8 {
			return nil, fmt.Errorf("invalid transaction entityID length %d (want 8)", len(entityID))
		}

		txID := binary.BigEndian.Uint64(entityID)

		canonicalKey := domain.TransactionKey{
			LedgerName: ledgerName,
			ID:         txID,
		}.Bytes()

		state, err := b.attrs.Transaction.Get(reader, canonicalKey)
		if errors.Is(err, domain.ErrNotFound) {
			return nil, nil
		}

		if err != nil {
			return nil, err
		}

		v, ok := state.GetMetadata()[key]
		if !ok || v == nil {
			return nil, nil
		}

		return v, nil
	default:
		return nil, fmt.Errorf("unsupported target type %v", targetType)
	}
}
