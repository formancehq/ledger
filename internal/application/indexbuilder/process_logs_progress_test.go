package indexbuilder

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/signal"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

func seedLogTarget(t *testing.T, b *Builder, appliedIndex uint64, count int) {
	t.Helper()

	logs := make([]*commonpb.Log, 0, count)
	for sequence := 1; sequence <= count; sequence++ {
		logs = append(logs, &commonpb.Log{Sequence: uint64(sequence)})
	}

	batch := b.pebbleStore.OpenWriteSession()
	if len(logs) > 0 {
		require.NoError(t, state.AppendLogs(batch, logs))
	}
	require.NoError(t, state.SetAppliedIndex(batch, appliedIndex))
	require.NoError(t, batch.Commit())
}

func seedQueryCheckpointState(t *testing.T, b *Builder, checkpointID, appliedIndex uint64, restored bool) {
	t.Helper()

	batch := b.pebbleStore.OpenWriteSession()
	key := dal.NewKeyBuilder().
		PutZonePrefix(dal.ZoneGlobal, dal.SubGlobQueryCheckpoint).
		PutUint64(checkpointID).
		Build()
	require.NoError(t, batch.SetProto(key, &raftcmdpb.QueryCheckpointState{
		CheckpointId:       checkpointID,
		AppliedIndex:       appliedIndex,
		RestoredFromBackup: restored,
	}))
	require.NoError(t, batch.Commit())
}

func TestProcessLogsCertifiesAppliedEntryWithoutLogMovement(t *testing.T) {
	t.Parallel()

	b := newTestBuilderWithStore(t)
	b.notifications = signal.NewNotifications()
	b.batchSize = 1
	seedLogTarget(t, b, 9, 0)

	cursor, err := b.processLogs(context.Background(), 0, time.Time{})
	require.NoError(t, err)
	require.Zero(t, cursor)

	progress, err := b.readStore.ReadRaftProgress()
	require.NoError(t, err)
	require.Equal(t, uint64(9), progress,
		"a failed, no-op, or technical-only Raft entry must still advance the projection certificate")
}

func TestProcessLogsRejectsCorruptTargetLog(t *testing.T) {
	t.Parallel()

	b := newTestBuilderWithStore(t)
	b.notifications = signal.NewNotifications()
	batch := b.pebbleStore.OpenWriteSession()
	key := dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, dal.SubHistoryLog).PutUint64(1).Build()
	require.NoError(t, batch.SetBytes(key, []byte{0xff}))
	require.NoError(t, state.SetAppliedIndex(batch, 9))
	require.NoError(t, batch.Commit())

	_, err := b.processLogs(context.Background(), 0, time.Time{})
	require.ErrorContains(t, err, "reading target log sequence")
}

func TestProjectionTargetSnapshotExcludesCommitBetweenReads(t *testing.T) {
	t.Parallel()

	b := newTestBuilderWithStore(t)
	seedLogTarget(t, b, 9, 0)

	handle, err := b.pebbleStore.NewReadHandle()
	require.NoError(t, err)
	defer func() { _ = handle.Close() }()

	appliedIndex, err := query.ReadLastAppliedIndex(handle)
	require.NoError(t, err)
	require.Equal(t, uint64(9), appliedIndex)

	seedLogTarget(t, b, 10, 1)
	sequence, err := query.ReadLastSequence(handle)
	require.NoError(t, err)
	require.Zero(t, sequence,
		"the target sequence read must share the snapshot captured before the concurrent commit")
}

func TestPinProjectionTargetKeepsFirstSnapshotAcrossContinuation(t *testing.T) {
	t.Parallel()
	b := newTestBuilderWithStore(t)
	seedLogTarget(t, b, 9, 2)
	handle, err := b.pebbleStore.NewReadHandle()
	require.NoError(t, err)
	require.NoError(t, b.pinProjectionTarget(handle))
	require.NoError(t, handle.Close())
	require.Equal(t, uint64(9), b.projectionTargetAppliedIndex)
	require.Equal(t, uint64(2), b.projectionTargetSequence)

	seedLogTarget(t, b, 10, 3)
	handle, err = b.pebbleStore.NewReadHandle()
	require.NoError(t, err)
	defer func() { _ = handle.Close() }()
	require.NoError(t, b.pinProjectionTarget(handle))
	require.Equal(t, uint64(9), b.projectionTargetAppliedIndex)
	require.Equal(t, uint64(2), b.projectionTargetSequence)
}

func TestCheckpointHorizonUsesDestinationForRestoredOrDeletedState(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		seed     bool
		restored bool
		want     uint64
	}{
		{name: "live", seed: true, want: 7},
		{name: "restored", seed: true, restored: true, want: 11},
		{name: "deleted in snapshot", want: 11},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			b := newTestBuilderWithStore(t)
			if tc.seed {
				seedQueryCheckpointState(t, b, 3, 7, tc.restored)
			}
			handle, err := b.pebbleStore.NewReadHandle()
			require.NoError(t, err)
			defer func() { _ = handle.Close() }()
			horizon, restored, err := checkpointHorizon(handle, 3, 7, 11)
			require.NoError(t, err)
			require.Equal(t, tc.want, horizon)
			require.Equal(t, tc.restored || !tc.seed, restored)
		})
	}
}

func TestProcessLogsPublishesRaftHorizonOnlyAfterFinalNativeBatch(t *testing.T) {
	t.Parallel()

	b := newTestBuilderWithStore(t)
	b.notifications = signal.NewNotifications()
	b.batchSize = 1
	seedLogTarget(t, b, 23, 3)

	// An expired yield deadline makes each call stop after one batch. This
	// models a crash/restart boundary without timing or sleeps.
	cursor, err := b.processLogs(context.Background(), 0, time.Unix(1, 0))
	require.NoError(t, err)
	require.Equal(t, uint64(1), cursor)
	native, err := b.readStore.LastIndexedSequence()
	require.NoError(t, err)
	require.Equal(t, cursor, native)
	progress, err := b.readStore.ReadRaftProgress()
	require.NoError(t, err)
	require.Zero(t, progress, "an intermediate native batch must not certify the fixed target")

	// Advance the main store after the target was captured. Continuation calls
	// must finish the original (H=23, seq=3) target rather than chase this newer
	// head; the next target is captured only after H=23 is published.
	batch := b.pebbleStore.OpenWriteSession()
	require.NoError(t, state.AppendLogs(batch, []*commonpb.Log{{Sequence: 4}}))
	require.NoError(t, state.SetAppliedIndex(batch, 24))
	require.NoError(t, batch.Commit())

	// Resume from the durable native cursor, as a restarted builder does.
	cursor, err = b.processLogs(context.Background(), native, time.Unix(1, 0))
	require.NoError(t, err)
	require.Equal(t, uint64(2), cursor)
	progress, err = b.readStore.ReadRaftProgress()
	require.NoError(t, err)
	require.Zero(t, progress, "a crash between batches must leave the target unpublished")

	cursor, err = b.processLogs(context.Background(), cursor, time.Unix(1, 0))
	require.NoError(t, err)
	require.Equal(t, uint64(3), cursor)
	progress, err = b.readStore.ReadRaftProgress()
	require.NoError(t, err)
	require.Equal(t, uint64(23), progress,
		"only the target-completing batch may atomically publish the Raft horizon")

	cursor, err = b.processLogs(context.Background(), cursor, time.Unix(1, 0))
	require.NoError(t, err)
	require.Equal(t, uint64(4), cursor)
	progress, err = b.readStore.ReadRaftProgress()
	require.NoError(t, err)
	require.Equal(t, uint64(24), progress,
		"a later call captures and certifies the head that arrived after the fixed target")
}

func TestProcessLogsEmptyBatchDoesNotCrossFixedTargetOnContinuation(t *testing.T) {
	t.Parallel()

	b := newTestBuilderWithStore(t)
	b.notifications = signal.NewNotifications()
	b.batchSize = 2

	const (
		checkpointID      = uint64(47)
		originalHorizon   = uint64(50)
		checkpointHorizon = uint64(60)
	)
	seedLogTarget(t, b, originalHorizon, 5)

	// Capture the original target and stop after one empty batch. The durable
	// cursor advances to two while the builder retains (seq=5, H=50) as the
	// fixed target for its continuation.
	cursor, err := b.processLogs(context.Background(), 0, time.Unix(1, 0))
	require.NoError(t, err)
	require.Equal(t, uint64(2), cursor)

	// A newer snapshot contains a checkpoint immediately beyond the retained
	// target. The continuation must consume only sequences 3..5 even though its
	// first batch (3..4) produces no projection writes.
	batch := b.pebbleStore.OpenWriteSession()
	require.NoError(t, state.AppendLogs(batch, []*commonpb.Log{{
		Sequence: 6,
		Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreatedQueryCheckpoint{
			CreatedQueryCheckpoint: &commonpb.CreatedQueryCheckpointLog{
				CheckpointId: checkpointID,
				MaxSequence:  6,
				AppliedIndex: checkpointHorizon,
			},
		}},
	}}))
	require.NoError(t, state.SetAppliedIndex(batch, checkpointHorizon))
	require.NoError(t, batch.Commit())
	seedQueryCheckpointState(t, b, checkpointID, checkpointHorizon, false)

	auditBatch := b.readStore.NewBatch()
	require.NoError(t, b.readStore.WriteAuditRaftProgress(auditBatch, checkpointHorizon))
	require.NoError(t, auditBatch.Commit())

	cursor, err = b.processLogs(context.Background(), cursor, time.Time{})
	require.NoError(t, err)
	require.Equal(t, uint64(5), cursor, "the continuation must stop at its fixed native target")
	require.False(t, dal.CheckpointDirReady(b.pebbleStore.QueryCheckpointReadIndexDir(checkpointID)),
		"a checkpoint beyond the fixed target must remain untouched")

	// The next call captures the newer target and can now materialize the
	// checkpoint with its own matching projection certificate.
	cursor, err = b.processLogs(context.Background(), cursor, time.Time{})
	require.NoError(t, err)
	require.Equal(t, uint64(6), cursor)
	dir := b.pebbleStore.QueryCheckpointReadIndexDir(checkpointID)
	require.True(t, dal.CheckpointDirReady(dir))
	frozen, err := readstore.OpenReadOnly(dir, noopLogger{})
	require.NoError(t, err)
	defer func() { _ = frozen.Close() }()
	frozenProgress, err := frozen.ReadRaftProgress()
	require.NoError(t, err)
	require.Equal(t, checkpointHorizon, frozenProgress,
		"the checkpoint must freeze its own projection horizon")
}

func TestProcessLogsWaitsForAuditBeforeFreezingQueryCheckpoint(t *testing.T) {
	t.Parallel()

	b := newTestBuilderWithStore(t)
	b.notifications = signal.NewNotifications()
	b.batchSize = 1

	const (
		checkpointID = uint64(41)
		horizon      = uint64(31)
	)
	batch := b.pebbleStore.OpenWriteSession()
	require.NoError(t, state.AppendLogs(batch, []*commonpb.Log{{
		Sequence: 1,
		Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreatedQueryCheckpoint{
			CreatedQueryCheckpoint: &commonpb.CreatedQueryCheckpointLog{
				CheckpointId: checkpointID,
				MaxSequence:  1,
				AppliedIndex: horizon,
			},
		}},
	}}))
	require.NoError(t, state.SetAppliedIndex(batch, horizon))
	require.NoError(t, batch.Commit())
	seedQueryCheckpointState(t, b, checkpointID, horizon, false)

	type result struct {
		cursor uint64
		err    error
	}
	done := make(chan result, 1)
	go func() {
		cursor, err := b.processLogs(context.Background(), 0, time.Time{})
		done <- result{cursor: cursor, err: err}
	}()

	require.Eventually(t, func() bool {
		progress, err := b.readStore.ReadRaftProgress()

		return err == nil && progress == horizon
	}, 5*time.Second, 10*time.Millisecond,
		"the normal projection must reach the checkpoint log before waiting for audit")
	require.False(t, dal.CheckpointDirReady(b.pebbleStore.QueryCheckpointReadIndexDir(checkpointID)),
		"the checkpoint must not be exposed while audit is behind")

	auditBatch := b.readStore.NewBatch()
	require.NoError(t, b.readStore.WriteAuditRaftProgress(auditBatch, horizon))
	require.NoError(t, auditBatch.Commit())
	b.readStore.NotifyProgress()

	select {
	case got := <-done:
		require.NoError(t, got.err)
		require.Equal(t, uint64(1), got.cursor)
	case <-time.After(5 * time.Second):
		t.Fatal("processLogs did not resume after audit reached the fixed checkpoint horizon")
	}

	dir := b.pebbleStore.QueryCheckpointReadIndexDir(checkpointID)
	require.True(t, dal.CheckpointDirReady(dir))
	frozen, err := readstore.OpenReadOnly(dir, noopLogger{})
	require.NoError(t, err)
	defer func() { _ = frozen.Close() }()
	frozenAuditProgress, err := frozen.ReadAuditRaftProgress()
	require.NoError(t, err)
	require.Equal(t, horizon, frozenAuditProgress,
		"the ready checkpoint must contain the audit certificate it promised")
}

func TestProcessLogsWaitsWhenAuditStartsRebuilding(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		b := newTestBuilderWithStore(t)
		b.notifications = signal.NewNotifications()
		b.batchSize = 1

		const (
			checkpointID = uint64(42)
			horizon      = uint64(32)
		)
		batch := b.pebbleStore.OpenWriteSession()
		require.NoError(t, state.AppendLogs(batch, []*commonpb.Log{{
			Sequence: 1,
			Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreatedQueryCheckpoint{
				CreatedQueryCheckpoint: &commonpb.CreatedQueryCheckpointLog{
					CheckpointId: checkpointID,
					MaxSequence:  1,
					AppliedIndex: horizon,
				},
			}},
		}}))
		require.NoError(t, state.SetAppliedIndex(batch, horizon))
		require.NoError(t, batch.Commit())
		seedQueryCheckpointState(t, b, checkpointID, horizon, false)

		type result struct {
			cursor uint64
			err    error
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan result, 1)
		go func() {
			cursor, err := b.processLogs(ctx, 0, time.Time{})
			done <- result{cursor: cursor, err: err}
		}()

		// Wait returns once processLogs is parked on the audit wait.
		synctest.Wait()
		progress, err := b.readStore.ReadRaftProgress()
		require.NoError(t, err)
		require.Equal(t, horizon, progress)
		b.readStore.SetAuditProjectionState(false, true)
		auditBatch := b.readStore.NewBatch()
		require.NoError(t, b.readStore.WriteAuditRaftProgress(auditBatch, horizon))
		require.NoError(t, auditBatch.Commit())
		b.readStore.NotifyProgress()

		// Wait returns only after processLogs has observed the rebuilding
		// projection and parked again.
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("processLogs must not abandon a checkpoint while the audit projection rebuilds")
		default:
		}
		require.False(t, dal.CheckpointDirReady(b.pebbleStore.QueryCheckpointReadIndexDir(checkpointID)),
			"a rebuilding audit projection must keep the checkpoint unmaterialized")

		b.readStore.SetAuditProjectionState(false, false)
		select {
		case got := <-done:
			require.NoError(t, got.err)
			require.Equal(t, uint64(1), got.cursor)
		case <-time.After(5 * time.Second):
			t.Fatal("processLogs did not resume after the audit projection became ready")
		}
		require.True(t, dal.CheckpointDirReady(b.pebbleStore.QueryCheckpointReadIndexDir(checkpointID)))
	})
}

func TestProcessLogsLeavesCheckpointUnavailableWhenAuditIsDisabled(t *testing.T) {
	t.Parallel()

	b := newTestBuilderWithStore(t)
	b.notifications = signal.NewNotifications()
	b.batchSize = 1
	b.readStore.SetAuditProjectionState(true, false)

	const (
		checkpointID = uint64(43)
		horizon      = uint64(33)
	)
	batch := b.pebbleStore.OpenWriteSession()
	require.NoError(t, state.AppendLogs(batch, []*commonpb.Log{{
		Sequence: 1,
		Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreatedQueryCheckpoint{
			CreatedQueryCheckpoint: &commonpb.CreatedQueryCheckpointLog{
				CheckpointId: checkpointID,
				MaxSequence:  1,
				AppliedIndex: horizon,
			},
		}},
	}}))
	require.NoError(t, state.SetAppliedIndex(batch, horizon))
	require.NoError(t, batch.Commit())
	seedQueryCheckpointState(t, b, checkpointID, horizon, false)

	cursor, err := b.processLogs(context.Background(), 0, time.Time{})
	require.NoError(t, err)
	require.Equal(t, uint64(1), cursor)
	require.False(t, dal.CheckpointDirReady(b.pebbleStore.QueryCheckpointReadIndexDir(checkpointID)))
}

func TestProcessLogsRetriesCheckpointMaterializationWithoutReplayingCommittedBatch(t *testing.T) {
	t.Parallel()

	b := newTestBuilderWithStore(t)
	b.notifications = signal.NewNotifications()
	b.batchSize = 2

	const (
		checkpointID = uint64(48)
		horizon      = uint64(38)
		ledger       = "checkpoint-retry"
		laterLedger  = "after-checkpoint"
	)
	batch := b.pebbleStore.OpenWriteSession()
	require.NoError(t, state.AppendLogs(batch, []*commonpb.Log{
		{
			Sequence: 1,
			Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreateLedger{
				CreateLedger: &commonpb.CreatedLedgerLog{Name: ledger},
			}},
		},
		{
			Sequence: 2,
			Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreatedQueryCheckpoint{
				CreatedQueryCheckpoint: &commonpb.CreatedQueryCheckpointLog{
					CheckpointId: checkpointID,
					MaxSequence:  2,
					AppliedIndex: horizon,
				},
			}},
		},
		{
			Sequence: 3,
			Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreateLedger{
				CreateLedger: &commonpb.CreatedLedgerLog{Name: laterLedger},
			}},
		},
	}))
	require.NoError(t, state.SetAppliedIndex(batch, horizon))
	require.NoError(t, batch.Commit())
	seedQueryCheckpointState(t, b, checkpointID, horizon, false)
	auditBatch := b.readStore.NewBatch()
	require.NoError(t, b.readStore.WriteAuditRaftProgress(auditBatch, horizon))
	require.NoError(t, auditBatch.Commit())

	finalDir := b.pebbleStore.QueryCheckpointReadIndexDir(checkpointID)
	checkpointDir := filepath.Dir(finalDir)
	require.NoError(t, os.MkdirAll(filepath.Dir(checkpointDir), 0o750))
	require.NoError(t, os.WriteFile(checkpointDir, []byte("block first attempt"), 0o600))

	cursor, err := b.processLogs(context.Background(), 0, time.Time{})
	require.ErrorContains(t, err, "clearing stale read index checkpoint")
	require.Equal(t, uint64(1), cursor, "the projection batch committed; the cursor stays before the checkpoint log until its materialization succeeds")
	require.Equal(t, checkpointID, b.pendingCheckpointMaterialization.id)
	state, exists := b.historyStateFor(ledger)
	require.True(t, exists)
	require.Equal(t, ledgerHistoryEmpty, state)
	_, exists = b.historyStateFor(laterLedger)
	require.False(t, exists, "logs after the checkpoint must stay behind the failed materialization")

	require.NoError(t, os.Remove(checkpointDir))
	require.NoError(t, os.Mkdir(checkpointDir, 0o750))
	cursor, err = b.processLogs(context.Background(), cursor, time.Time{})
	require.NoError(t, err)
	require.Equal(t, uint64(3), cursor)
	require.Zero(t, b.pendingCheckpointMaterialization.id)
	require.True(t, dal.CheckpointDirReady(finalDir))
	_, exists = b.historyStateFor(laterLedger)
	require.True(t, exists)

	frozen, err := readstore.OpenReadOnly(finalDir, noopLogger{})
	require.NoError(t, err)
	defer func() { require.NoError(t, frozen.Close()) }()
	frozenProgress, err := frozen.ReadRaftProgress()
	require.NoError(t, err)
	require.Equal(t, horizon, frozenProgress)
	frozenSnapshot := frozen.NewSnapshot()
	defer func() { require.NoError(t, frozenSnapshot.Close()) }()
	entries, err := readstore.ReadAllLedgerHistoryStatesFrom(frozenSnapshot)
	require.NoError(t, err)
	require.Equal(t, []readstore.LedgerHistoryStateEntry{{LedgerName: ledger, State: byte(ledgerHistoryEmpty)}}, entries,
		"the retried checkpoint must remain frozen before later ledger mutations")
}

func TestProcessLogsContinuesPastCheckpointWhenAuditCannotCertify(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name     string
		setState func(*readstore.Store)
	}{
		{"failed", (*readstore.Store).SetAuditProjectionFailed},
		{"disabled", func(s *readstore.Store) { s.SetAuditProjectionState(true, false) }},
		{"rebuilding", func(s *readstore.Store) { s.SetAuditProjectionState(false, true) }},
		{"lagging", func(*readstore.Store) {}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				b := newTestBuilderWithStore(t)
				b.notifications = signal.NewNotifications()
				b.batchSize = 1
				tc.setState(b.readStore)

				const (
					checkpointID = uint64(46)
					horizon      = uint64(36)
				)
				batch := b.pebbleStore.OpenWriteSession()
				require.NoError(t, state.AppendLogs(batch, []*commonpb.Log{
					{
						Sequence: 1,
						Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreatedQueryCheckpoint{
							CreatedQueryCheckpoint: &commonpb.CreatedQueryCheckpointLog{
								CheckpointId: checkpointID,
								MaxSequence:  1,
								AppliedIndex: horizon,
							},
						}},
					},
					{
						Sequence: 2,
						Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreateLedger{
							CreateLedger: &commonpb.CreatedLedgerLog{Name: "after-uncertified-checkpoint"},
						}},
					},
				}))
				require.NoError(t, state.SetAppliedIndex(batch, horizon))
				require.NoError(t, batch.Commit())
				seedQueryCheckpointState(t, b, checkpointID, horizon, false)

				cursor, err := b.processLogs(t.Context(), 0, time.Time{})
				require.NoError(t, err)
				require.Equal(t, uint64(2), cursor,
					"uncertified audit progress must not park subsequent normal projection progress")
				history, exists := b.historyStateFor("after-uncertified-checkpoint")
				require.True(t, exists)
				require.Equal(t, ledgerHistoryEmpty, history)
				require.False(t, dal.CheckpointDirReady(b.pebbleStore.QueryCheckpointReadIndexDir(checkpointID)))
			})
		})
	}
}

func TestProcessLogsCertifiesCheckpointHorizonBeforeLaterTarget(t *testing.T) {
	t.Parallel()

	b := newTestBuilderWithStore(t)
	b.notifications = signal.NewNotifications()
	b.batchSize = 1

	const (
		checkpointID      = uint64(44)
		checkpointHorizon = uint64(34)
		targetHorizon     = uint64(35)
	)
	batch := b.pebbleStore.OpenWriteSession()
	require.NoError(t, state.AppendLogs(batch, []*commonpb.Log{
		{
			Sequence: 1,
			Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreatedQueryCheckpoint{
				CreatedQueryCheckpoint: &commonpb.CreatedQueryCheckpointLog{
					CheckpointId: checkpointID,
					MaxSequence:  1,
					AppliedIndex: checkpointHorizon,
				},
			}},
		},
		{Sequence: 2},
	}))
	require.NoError(t, state.SetAppliedIndex(batch, targetHorizon))
	require.NoError(t, batch.Commit())
	seedQueryCheckpointState(t, b, checkpointID, checkpointHorizon, false)

	auditBatch := b.readStore.NewBatch()
	require.NoError(t, b.readStore.WriteAuditRaftProgress(auditBatch, checkpointHorizon))
	require.NoError(t, auditBatch.Commit())

	cursor, err := b.processLogs(context.Background(), 0, time.Unix(1, 0))
	require.NoError(t, err)
	require.Equal(t, uint64(1), cursor)
	progress, err := b.readStore.ReadRaftProgress()
	require.NoError(t, err)
	require.Equal(t, checkpointHorizon, progress,
		"the checkpoint log may certify its own horizon without certifying the later fixed target")
	require.True(t, dal.CheckpointDirReady(b.pebbleStore.QueryCheckpointReadIndexDir(checkpointID)))

	cursor, err = b.processLogs(context.Background(), cursor, time.Unix(1, 0))
	require.NoError(t, err)
	require.Equal(t, uint64(2), cursor)
	progress, err = b.readStore.ReadRaftProgress()
	require.NoError(t, err)
	require.Equal(t, targetHorizon, progress)
}

func TestProcessLogsUsesRestoreProvenanceAfterNewRaftOvertakesSourceCheckpoint(t *testing.T) {
	t.Parallel()

	b := newTestBuilderWithStore(t)
	b.notifications = signal.NewNotifications()
	b.batchSize = 1

	// Checkpoint restore carries the source-cluster applied index, while the
	// restored node enters a new Raft domain. The new
	// domain may already have overtaken that numeric source index before the
	// read-index builder catches up, so numeric ordering cannot identify restore
	// provenance.
	const (
		checkpointID            = uint64(45)
		sourceCheckpointHorizon = uint64(110)
		restoredTargetHorizon   = uint64(120)
	)
	batch := b.pebbleStore.OpenWriteSession()
	require.NoError(t, state.AppendLogs(batch, []*commonpb.Log{
		{
			Sequence: 1,
			Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreatedQueryCheckpoint{
				CreatedQueryCheckpoint: &commonpb.CreatedQueryCheckpointLog{
					CheckpointId: checkpointID,
					MaxSequence:  1,
					AppliedIndex: sourceCheckpointHorizon,
				},
			},
			}},
		{Sequence: 2},
	}))
	require.NoError(t, state.SetAppliedIndex(batch, restoredTargetHorizon))
	require.NoError(t, batch.Commit())
	seedQueryCheckpointState(t, b, checkpointID, sourceCheckpointHorizon, true)

	auditBatch := b.readStore.NewBatch()
	require.NoError(t, b.readStore.WriteAuditRaftProgress(auditBatch, restoredTargetHorizon))
	require.NoError(t, auditBatch.Commit())

	cursor, err := b.processLogs(context.Background(), 0, time.Unix(1, 0))
	require.NoError(t, err)
	require.Equal(t, uint64(1), cursor,
		"the restored checkpoint must not wait for new-cluster writes")
	require.True(t, dal.CheckpointDirReady(b.pebbleStore.QueryCheckpointReadIndexDir(checkpointID)))

	progress, err := b.readStore.ReadRaftProgress()
	require.NoError(t, err)
	require.Zero(t, progress,
		"crossing a restored checkpoint must not certify later restored logs")

	cursor, err = b.processLogs(context.Background(), cursor, time.Unix(1, 0))
	require.NoError(t, err)
	require.Equal(t, uint64(2), cursor,
		"restored indexing must reach the tail without additional writes")
	progress, err = b.readStore.ReadRaftProgress()
	require.NoError(t, err)
	require.Equal(t, restoredTargetHorizon, progress,
		"the read projection must never publish a source-cluster Raft index")
}
