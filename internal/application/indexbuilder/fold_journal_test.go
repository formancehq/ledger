package indexbuilder

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/pkg/signal"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

func TestFoldJournalCompletionOwnsHistoryAndUndo(t *testing.T) {
	t.Parallel()
	for _, commit := range []bool{false, true} {
		name := "abort"
		if commit {
			name = "commit"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			committed := map[string]ledgerHistoryState{"ledger": ledgerHistoryEmpty, "removed": ledgerHistoryNonEmpty}
			journal := newFoldJournal()
			journal.stageHistory("ledger", ledgerHistoryMutation{state: ledgerHistoryNonEmpty})
			journal.stageHistory("removed", ledgerHistoryMutation{deleted: true})
			journal.stageHistory("created", ledgerHistoryMutation{state: ledgerHistoryEmpty})
			var undone []int
			journal.recordUndo(func() {
				require.Equal(t, foldJournalAborted, journal.state)
				// History remains visible until every undo callback has completed.
				_, exists := journal.lookupHistory("created")
				require.True(t, exists)
				undone = append(undone, 1)
			})
			journal.recordUndo(func() { undone = append(undone, 2) })
			require.Equal(t, ledgerHistoryEmpty, committed["ledger"])
			if commit {
				journal.commitHistory(committed)
				require.Equal(t, foldJournalCommitted, journal.state)
				require.Equal(t, map[string]ledgerHistoryState{"ledger": ledgerHistoryNonEmpty, "created": ledgerHistoryEmpty}, committed)
			} else {
				journal.abort()
				require.Equal(t, foldJournalAborted, journal.state)
				require.Equal(t, []int{2, 1}, undone)
				require.Equal(t, map[string]ledgerHistoryState{"ledger": ledgerHistoryEmpty, "removed": ledgerHistoryNonEmpty}, committed)
			}
			journal.abort() // Deferred or repeated cleanup must never undo a commit twice.
			if commit {
				require.Empty(t, undone)
			} else {
				require.Equal(t, []int{2, 1}, undone)
			}
			require.Nil(t, journal.history)
			require.Nil(t, journal.undo)
			require.PanicsWithValue(t, "invariant: index fold journal already completed", func() { journal.stageHistory("late", ledgerHistoryMutation{}) })
			require.PanicsWithValue(t, "invariant: index fold journal already completed", func() { journal.recordUndo(func() {}) })
			require.PanicsWithValue(t, "invariant: index fold journal already completed", func() { journal.commitHistory(committed) })
		})
	}
}

func TestFoldSessionCleanupFencesUndoAndReleasesScratch(t *testing.T) {
	t.Parallel()
	b := newTestBuilderWithStore(t)
	fold := b.beginFold(b.readStore.NewBatch())
	defer fold.close()
	require.PanicsWithValue(t, "invariant: index fold already active", func() { b.beginFold(fold.batch) })
	require.NoError(t, b.observeCreatedLedger("aborted"))
	b.wb.SetEventSequence(17)
	undos := 0
	b.recordFoldRollback(func() {
		state, exists := b.historyStateFor("aborted")
		require.True(t, exists, "undo must retain the provisional history view")
		require.Equal(t, ledgerHistoryEmpty, state)
		undos++
		b.recordFoldRollback(func() { t.Error("undo must not enqueue more undo") })
	})
	fold.close()
	fold.close()
	require.Equal(t, 1, undos)
	require.Nil(t, b.fold)
	require.Nil(t, b.wb.Batch())
	require.Zero(t, b.wb.EventSequence())
	require.NotContains(t, b.indexConfig, "aborted")
	_, exists := b.historyStateFor("aborted")
	require.False(t, exists)
	b.recordFoldRollback(func() { t.Error("ordinary batches do not own a fold undo journal") })

	committed := b.beginFold(b.readStore.NewBatch())
	defer committed.close()
	require.NoError(t, b.observeCreatedLedger("committed"))
	require.NotContains(t, b.ledgerHistory, "committed", "staging must not publish committed history")
	require.NoError(t, committed.commit())
	committed.close()
	require.Equal(t, ledgerHistoryEmpty, b.ledgerHistory["committed"])
	require.Contains(t, b.indexConfig, "committed", "cleanup must not undo the committed config")
	require.Zero(t, b.wb.EventSequence())
	require.Nil(t, b.fold)
	require.Nil(t, b.wb.Batch())
	require.PanicsWithValue(t, "invariant: index fold journal already completed", func() { _ = committed.commit() })
}

func TestFoldAuditBatchCommitFailureRetriesWithoutPublishing(t *testing.T) {
	t.Parallel()
	b := newTestBuilderWithStore(t)
	b.notifications = signal.NewNotifications()
	b.batchSize = DefaultBatchSize
	const (
		ledger    = "session-retry"
		activeKey = "status"
	)
	declareFieldType(t, b, ledger, activeKey, commonpb.MetadataType_METADATA_TYPE_STRING)
	activeID := indexes.MetadataID(commonpb.TargetType_TARGET_TYPE_ACCOUNT, activeKey)
	activeCanonical := indexes.Canonical(activeID)
	id := indexes.MetadataID(commonpb.TargetType_TARGET_TYPE_ACCOUNT, "role")
	canonical := indexes.Canonical(id)
	writeLogToFSM(t, b, &commonpb.Log{Sequence: 1, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreateLedger{
		CreateLedger: &commonpb.CreatedLedgerLog{Name: ledger},
	}}})
	// Creating this index while the ledger is EMPTY makes it active before the
	// metadata log, so both event zones must be dirty when the commit fails.
	writeLogToFSM(t, b, ledgerPayloadLog(2, ledger, 1, &commonpb.LedgerLogPayload_CreateIndex{CreateIndex: &commonpb.CreatedIndexLog{Id: activeID}}, 20))
	metadataLog := makeSavedAccountMetadataLog(3, ledger, "accounts:1", activeKey, "open")
	metadataLog.GetPayload().GetApply().GetLog().Id = 2
	writeLogToFSM(t, b, metadataLog)
	writeLogToFSM(t, b, ledgerPayloadLog(4, ledger, 3, &commonpb.LedgerLogPayload_OrderSkipped{OrderSkipped: &commonpb.OrderSkippedLog{}}, 40))
	writeLogToFSM(t, b, ledgerPayloadLog(5, ledger, 4, &commonpb.LedgerLogPayload_CreateIndex{CreateIndex: &commonpb.CreatedIndexLog{Id: id}}, 50))

	writable := b.readStore
	checkpoint := filepath.Join(t.TempDir(), "readindex")
	require.NoError(t, writable.CreateCheckpoint(checkpoint))
	readOnly, err := readstore.OpenReadOnly(checkpoint, noopLogger{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, readOnly.Close()) })
	b.readStore = readOnly
	attempts := 0
	run := func() (uint64, error) {
		attempts++

		return b.processLogs(context.Background(), 0, time.Time{})
	}
	cursor, err := run()
	require.ErrorContains(t, err, "committing business projection through audit 5")
	require.Zero(t, cursor)
	require.Zero(t, b.lastAuditSequence.Load())
	require.Zero(t, b.lastIndexedSeq.Load())
	require.Zero(t, b.logsIndexed.Load())
	require.Zero(t, b.eventGCWriteEpoch[readstore.PrefixMetadataIndex], "failed commit must not advance the dirty metadata zone")
	require.Zero(t, b.eventGCWriteEpoch[readstore.PrefixEntityExists], "failed commit must not advance the dirty exists zone")
	require.Nil(t, b.fold)
	require.Nil(t, b.wb.Batch())
	require.NotContains(t, b.ledgerHistory, ledger)
	require.NotContains(t, b.indexConfig, ledger)
	require.Empty(t, b.backfillTasks)
	require.False(t, liveMembership(t, b, ledger, activeKey, 1, "accounts:1", 5), "failed commit must leave no metadata event")
	_, activeExists, err := readOnly.ReadIndexVersionState(ledger, activeCanonical)
	require.NoError(t, err)
	require.False(t, activeExists)
	_, exists, err := readOnly.ReadIndexVersionState(ledger, canonical)
	require.NoError(t, err)
	require.False(t, exists)
	persistedCursor, err := readOnly.LastIndexedSequence()
	require.NoError(t, err)
	require.Zero(t, persistedCursor)

	b.readStore = writable
	cursor, err = run()
	require.NoError(t, err)
	require.Equal(t, 2, attempts)
	require.Equal(t, uint64(5), cursor)
	require.Equal(t, uint64(5), b.lastAuditSequence.Load())
	require.Equal(t, uint64(5), b.lastIndexedSeq.Load())
	require.Equal(t, uint64(1), b.eventGCWriteEpoch[readstore.PrefixMetadataIndex], "retry must advance the dirty metadata zone exactly once")
	require.Equal(t, uint64(1), b.eventGCWriteEpoch[readstore.PrefixEntityExists], "retry must advance the dirty exists zone exactly once")
	require.Zero(t, b.eventGCWriteEpoch[readstore.PrefixAccountByAsset], "unaffected zones must not advance")
	require.True(t, liveMembership(t, b, ledger, activeKey, 1, "accounts:1", cursor))
	require.Equal(t, uint32(1), mustReadVersionState(t, b, ledger, activeCanonical).CurrentVersion)
	require.Equal(t, ledgerHistoryNonEmpty, b.ledgerHistory[ledger])
	require.Len(t, b.backfillTasks, 1)
	require.NotZero(t, mustReadVersionState(t, b, ledger, canonical).PendingVersion)
	persistedCursor, err = writable.LastIndexedSequence()
	require.NoError(t, err)
	require.Equal(t, uint64(5), persistedCursor)
	require.Nil(t, b.fold)
	require.Nil(t, b.wb.Batch())
}
