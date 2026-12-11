package indexbuilder

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/signal"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

func createCheckpointLog(sequence, checkpointID, appliedIndex uint64) *commonpb.Log {
	return &commonpb.Log{
		Sequence: sequence,
		Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreatedQueryCheckpoint{
			CreatedQueryCheckpoint: &commonpb.CreatedQueryCheckpointLog{
				CheckpointId: checkpointID,
				MaxSequence:  sequence - 1,
				AppliedIndex: appliedIndex,
			},
		}},
	}
}

func deleteCheckpointLog(sequence, checkpointID uint64) *commonpb.Log {
	return &commonpb.Log{
		Sequence: sequence,
		Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_DeletedQueryCheckpoint{
			DeletedQueryCheckpoint: &commonpb.DeletedQueryCheckpointLog{CheckpointId: checkpointID},
		}},
	}
}

// seedCheckpointScenario writes the given logs at applied index appliedIndex
// and registers every checkpoint created by them.
func seedCheckpointScenario(t *testing.T, b *Builder, appliedIndex uint64, logs ...*commonpb.Log) {
	t.Helper()

	batch := b.pebbleStore.OpenWriteSession()
	require.NoError(t, appendAuditedTestLogs(batch, logs))
	require.NoError(t, state.SetAppliedIndex(batch, appliedIndex))
	require.NoError(t, batch.Commit())

	for _, log := range logs {
		if cqc, ok := log.GetPayload().GetType().(*commonpb.LogPayload_CreatedQueryCheckpoint); ok {
			seedQueryCheckpointState(t, b, cqc.CreatedQueryCheckpoint.GetCheckpointId(), appliedIndex, false)
		}
	}
}

func certifyAudit(t *testing.T, b *Builder, appliedIndex uint64) {
	t.Helper()

	batch := b.readStore.NewBatch()
	require.NoError(t, b.readStore.WriteAuditRaftProgress(batch, appliedIndex))
	require.NoError(t, batch.Commit())
	b.readStore.NotifyProgress()
}

func durableCursor(t *testing.T, b *Builder) uint64 {
	t.Helper()

	cursor, err := b.readStore.LastIndexedSequence()
	require.NoError(t, err)

	return cursor
}

// A builder interrupted while waiting for audit has already committed the
// audit entry. Boot reloads the pending action and retries only materialization.
func TestProcessLogsResumesCheckpointActionAfterInterrupt(t *testing.T) {
	t.Parallel()

	b := newTestBuilderWithStore(t)
	b.notifications = signal.NewNotifications()
	b.batchSize = 1

	const (
		checkpointID = uint64(51)
		horizon      = uint64(31)
	)
	seedCheckpointScenario(t, b, horizon, &commonpb.Log{Sequence: 1}, createCheckpointLog(2, checkpointID, horizon))

	readIndexDir := b.pebbleStore.QueryCheckpointReadIndexDir(checkpointID)
	artifactDir := filepath.Dir(readIndexDir)
	require.NoError(t, os.MkdirAll(filepath.Dir(artifactDir), 0o750))
	require.NoError(t, os.WriteFile(artifactDir, nil, 0o600))
	reached, err := b.processLogs(t.Context(), 0, time.Time{})
	require.ErrorContains(t, err, "clearing stale read index checkpoint")
	require.Equal(t, uint64(2), reached)
	require.Equal(t, uint64(2), durableCursor(t, b))
	require.False(t, dal.CheckpointDirReady(readIndexDir))
	require.NoError(t, os.Remove(artifactDir))

	// Discard the worker's local positions and load both from Pebble.
	b.lastAuditSequence.Store(0)
	b.pendingCheckpointLog = 0
	b.projectionTargetActive = false
	cursor, _, err := b.bootInit(t.Context())
	require.NoError(t, err)
	require.Equal(t, uint64(2), b.lastAuditSequence.Load())
	require.Equal(t, uint64(2), b.pendingCheckpointLog)
	cursor, err = b.processLogs(t.Context(), cursor, time.Time{})
	require.NoError(t, err)
	require.Equal(t, uint64(2), cursor)
	require.Equal(t, uint64(2), durableCursor(t, b))
	require.True(t, dal.CheckpointDirReady(readIndexDir))

	frozen, err := readstore.OpenReadOnly(readIndexDir, noopLogger{})
	require.NoError(t, err)
	defer func() { _ = frozen.Close() }()
	frozenProgress, err := frozen.ReadRaftProgress()
	require.NoError(t, err)
	require.Equal(t, horizon, frozenProgress, "the frozen read index must carry the certificate it promised")
}

// Recovering a pending action after the marker was published preserves
// the marked directory and clears the pending position.
func TestProcessLogsPendingActionKeepsMarkedReadIndex(t *testing.T) {
	t.Parallel()

	b := newTestBuilderWithStore(t)
	b.notifications = signal.NewNotifications()
	b.batchSize = 1

	const (
		checkpointID = uint64(52)
		horizon      = uint64(32)
	)
	seedCheckpointScenario(t, b, horizon, &commonpb.Log{Sequence: 1}, createCheckpointLog(2, checkpointID, horizon))
	certifyAudit(t, b, horizon)

	cursor, err := b.processLogs(context.Background(), 0, time.Time{})
	require.NoError(t, err)
	require.Equal(t, uint64(2), cursor)
	readIndexDir := b.pebbleStore.QueryCheckpointReadIndexDir(checkpointID)
	require.True(t, dal.CheckpointDirReady(readIndexDir))

	// Recreate the state after publishing the marker and before the
	// pending action was cleared.
	batch := b.readStore.NewBatch()
	require.NoError(t, b.readStore.WritePendingCheckpointLog(batch, 2))
	require.NoError(t, batch.Commit())
	sentinel := filepath.Join(readIndexDir, "sentinel")
	require.NoError(t, os.WriteFile(sentinel, nil, 0o600))

	cursor, _, err = b.bootInit(t.Context())
	require.NoError(t, err)
	require.Equal(t, uint64(2), b.pendingCheckpointLog)
	cursor, err = b.processLogs(t.Context(), cursor, time.Time{})
	require.NoError(t, err)
	require.Zero(t, b.pendingCheckpointLog)
	require.Equal(t, uint64(2), cursor)
	require.Equal(t, uint64(2), durableCursor(t, b))
	require.FileExists(t, sentinel, "a marked read index must not be rebuilt on the re-cross")
}

func TestProcessLogsMaterializesCheckpointOnlyWithPrimaryCapture(t *testing.T) {
	t.Parallel()
	for _, missedCapture := range []bool{false, true} {
		name := "capture arrives at creation index"
		if missedCapture {
			name = "primary passes the creation index without capture"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			b := newTestBuilderWithStore(t)
			b.notifications = signal.NewNotifications()
			b.readStore.UseRegisteredAuditIndexes()

			const checkpoint, later, horizon = uint64(71), uint64(72), uint64(31)
			seedCheckpointScenario(t, b, horizon, createCheckpointLog(1, checkpoint, horizon))
			cursor, err := b.processLogs(t.Context(), 0, time.Time{})
			require.ErrorContains(t, err, "primary query checkpoint 71 is unavailable")
			require.EqualValues(t, 1, cursor)
			require.EqualValues(t, 1, b.pendingCheckpointLog)

			if missedCapture {
				seedCheckpointScenario(t, b, horizon+1, createCheckpointLog(2, later, horizon+1))
				_, err = b.pebbleStore.CreateQueryCheckpoint(later)
				require.NoError(t, err)
			} else {
				_, err = b.pebbleStore.CreateQueryCheckpoint(checkpoint)
				require.NoError(t, err)
			}

			cursor, err = b.processLogs(t.Context(), cursor, time.Time{})
			require.NoError(t, err)
			require.Zero(t, b.pendingCheckpointLog)
			require.Equal(t, !missedCapture, dal.CheckpointDirReady(b.pebbleStore.QueryCheckpointReadIndexDir(checkpoint)))

			if missedCapture {
				cursor, err = b.processLogs(t.Context(), cursor, time.Time{})
				require.NoError(t, err)
				require.EqualValues(t, 2, cursor)
				require.EqualValues(t, 2, durableCursor(t, b))
				require.True(t, dal.CheckpointDirReady(b.pebbleStore.QueryCheckpointReadIndexDir(later)))
			}
		})
	}
}

// An entry with a checkpoint action ends the fold batch before any later
// entry can affect the filesystem action or the captured read store.
func TestProcessLogsEndsBatchAfterCheckpointEntry(t *testing.T) {
	t.Parallel()

	b := newTestBuilderWithStore(t)
	b.notifications = signal.NewNotifications()
	b.batchSize = 10

	const (
		createdID = uint64(53)
		deletedID = uint64(54)
		horizon   = uint64(33)
	)
	seedCheckpointScenario(t, b, horizon,
		&commonpb.Log{Sequence: 1},
		&commonpb.Log{Sequence: 2},
		createCheckpointLog(3, createdID, horizon),
		&commonpb.Log{Sequence: 4},
		deleteCheckpointLog(5, deletedID),
		&commonpb.Log{Sequence: 6},
	)
	certifyAudit(t, b, horizon)
	// A stale directory for the deleted checkpoint, to observe the deletion.
	deletedDir := b.pebbleStore.QueryCheckpointReadIndexDir(deletedID)
	require.NoError(t, os.MkdirAll(deletedDir, 0o750))

	// An expired deadline stops each call after one batch.
	expired := time.Unix(1, 0)
	want := []uint64{3, 5, 6}
	cursor := uint64(0)
	for _, wantCursor := range want {
		var err error
		cursor, err = b.processLogs(context.Background(), cursor, expired)
		require.NoError(t, err)
		require.Equal(t, wantCursor, cursor)
		require.Equal(t, wantCursor, durableCursor(t, b))
	}

	require.True(t, dal.CheckpointDirReady(b.pebbleStore.QueryCheckpointReadIndexDir(createdID)))
	require.NoDirExists(t, deletedDir)
}

func TestProcessLogsRetriesFailedCheckpointDeletionAfterRestart(t *testing.T) {
	t.Parallel()

	b := newTestBuilderWithStore(t)
	b.notifications = signal.NewNotifications()
	const checkpointID, horizon = uint64(55), uint64(34)
	seedCheckpointScenario(t, b, horizon, deleteCheckpointLog(1, checkpointID), &commonpb.Log{Sequence: 2})

	readDir := b.pebbleStore.QueryCheckpointReadIndexDir(checkpointID)
	mainDir := b.pebbleStore.QueryCheckpointMainDir(checkpointID)
	root := filepath.Dir(filepath.Dir(readDir))
	parked := root + ".parked"
	require.NoError(t, os.MkdirAll(readDir, 0o750))
	require.NoError(t, os.MkdirAll(mainDir, 0o750))
	require.NoError(t, os.Rename(root, parked))
	// A non-directory parent fails removal even when the tests run as root.
	require.NoError(t, os.WriteFile(root, nil, 0o600))

	ctx := t.Context()
	cursor, err := b.processLogs(ctx, 0, time.Time{})
	require.ErrorContains(t, err, "deleting query checkpoint 55")
	require.EqualValues(t, 1, cursor)
	require.Equal(t, cursor, durableCursor(t, b))
	pending, err := b.readStore.ReadPendingCheckpointLogFrom(b.readStore.DB())
	require.NoError(t, err)
	require.Equal(t, cursor, pending)

	require.NoError(t, os.Remove(root))
	require.NoError(t, os.Rename(parked, root))
	require.DirExists(t, mainDir)
	require.DirExists(t, readDir)

	// Recover the committed deletion and its pending action from Pebble.
	b.lastAuditSequence.Store(0)
	b.pendingCheckpointLog = 0
	b.projectionTargetActive = false
	cursor, _, err = b.bootInit(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1, cursor)
	require.Equal(t, cursor, b.pendingCheckpointLog)
	cursor, err = b.processLogs(ctx, cursor, time.Time{})
	require.NoError(t, err)
	require.EqualValues(t, 2, cursor)
	require.Equal(t, cursor, durableCursor(t, b))
	require.NoDirExists(t, filepath.Dir(readDir))
	pending, err = b.readStore.ReadPendingCheckpointLogFrom(b.readStore.DB())
	require.NoError(t, err)
	require.Zero(t, pending)
}
