package readstore

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// TestCheckpointDirReadyRequiresMarker verifies readiness is keyed on the
// sentinel marker, not mere directory existence. A directory that exists but
// lacks the marker (a mid-checkpoint / half-linked state, EN-1460) must read
// as not-ready.
func TestCheckpointDirReadyRequiresMarker(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()

	// A directory that exists but has no marker is not ready.
	require.False(t, dal.CheckpointDirReady(dir))

	require.NoError(t, dal.MarkCheckpointReady(dir))
	require.True(t, dal.CheckpointDirReady(dir))
}

// TestCreateCheckpointThenMarkIsOpenable mirrors what the index builder does
// (CreateCheckpoint + MarkCheckpointReady) and asserts the resulting directory
// is a valid, openable read-only Pebble read index — i.e. once the marker is
// present the checkpoint is genuinely readable, not just present on disk.
func TestCreateCheckpointThenMarkIsOpenable(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)

	destDir := filepath.Join(t.TempDir(), "readindex")
	require.NoError(t, s.CreateCheckpoint(destDir))
	require.NoError(t, dal.MarkCheckpointReady(destDir))
	require.True(t, dal.CheckpointDirReady(destDir))

	ro, err := OpenReadOnly(destDir, logging.NopZap())
	require.NoError(t, err)
	require.NoError(t, ro.Close())
}

func TestCheckpointMarkerRequiresStableAuditGeneration(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)
	dir := t.TempDir()
	_, generation := s.AuditProjectionStateWithGeneration()

	s.SetAuditProjectionState(true)
	ready, err := s.MarkCheckpointReadyAtAuditGeneration(dir, generation)
	require.NoError(t, err)
	require.False(t, ready)
	require.False(t, dal.CheckpointDirReady(dir),
		"a rebuild that starts during materialization must keep the checkpoint unavailable")

	s.SetAuditProjectionState(false)
	ready, err = s.MarkCheckpointReadyAtAuditGeneration(dir, generation)
	require.NoError(t, err)
	require.False(t, ready, "a completed rebuild must also invalidate the old generation")
	_, generation = s.AuditProjectionStateWithGeneration()
	ready, err = s.MarkCheckpointReadyAtAuditGeneration(dir, generation)
	require.NoError(t, err)
	require.True(t, ready)
	require.True(t, dal.CheckpointDirReady(dir))
}

// TestCreateCheckpointFailsIfDirExists documents the pebble contract the index
// builder relies on: CreateCheckpoint errors when the destination already
// exists, so the atomic materialization builds into a temp dir and renames.
// A recreate over a cleared path succeeds.
func TestCreateCheckpointFailsIfDirExists(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)
	destDir := filepath.Join(t.TempDir(), "readindex")

	require.NoError(t, s.CreateCheckpoint(destDir))

	// Second create over the existing dir fails (pebble ErrExist).
	require.Error(t, s.CreateCheckpoint(destDir))

	// After clearing, recreate succeeds — the idempotency the builder depends on.
	require.NoError(t, os.RemoveAll(destDir))
	require.NoError(t, s.CreateCheckpoint(destDir))
}

// TestCreateCheckpointIncludesUnflushedRows pins the WAL-less contract: a row
// committed just before CreateCheckpoint sits only in the memtable, and the
// frozen store must still hold it (EN-1978).
func TestCreateCheckpointIncludesUnflushedRows(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)

	batch := s.NewBatch()
	require.NoError(t, s.WriteProgress(batch, 42))
	require.NoError(t, batch.Commit())

	destDir := filepath.Join(t.TempDir(), "readindex")
	require.NoError(t, s.CreateCheckpoint(destDir))

	ro, err := OpenReadOnly(destDir, logging.NopZap())
	require.NoError(t, err)

	defer func() { require.NoError(t, ro.Close()) }()

	progress, err := ro.ReadProgress()
	require.NoError(t, err)
	require.Equal(t, uint64(42), progress)
}

// TestWaitForCheckpointFastPath returns immediately when the marker already
// exists.
func TestWaitForCheckpointFastPath(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)
	dir := t.TempDir()
	require.NoError(t, dal.MarkCheckpointReady(dir))

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	require.NoError(t, s.WaitForCheckpoint(ctx, dir, dir, 0, nil))
}

// TestWaitForCheckpointBlocksUntilMarker reproduces the EN-1460 create-side
// race: CreateQueryCheckpoint waits on the creator node's marker; the wait must
// unblock only once the marker exists (after the atomic materialization + the
// builder's NotifyProgress), never on a bare directory.
func TestWaitForCheckpointBlocksUntilMarker(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		s := newTestStore(t)
		dir := t.TempDir()

		waitErr := make(chan error, 1)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			waitErr <- s.WaitForCheckpoint(ctx, dir, dir, 0, nil)
		}()

		// The waiter must not return yet — the marker is absent. Wait returns
		// once it is parked in progressCond.
		synctest.Wait()
		select {
		case err := <-waitErr:
			t.Fatalf("WaitForCheckpoint returned before marker was written: %v", err)
		default:
		}

		// Simulate the builder finishing the checkpoint: write the marker, then
		// broadcast progress exactly as the inline path does after materialization.
		require.NoError(t, dal.MarkCheckpointReady(dir))
		s.NotifyProgress()

		select {
		case err := <-waitErr:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("WaitForCheckpoint did not return after marker was written")
		}
	})
}

func TestWaitForCheckpointWaitsForPendingFilesystemAction(t *testing.T) {
	t.Parallel()
	for _, publish := range []bool{false, true} {
		name := "abandoned"
		if publish {
			name = "published"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				store := newTestStore(t)
				mainDir, readDir := t.TempDir(), t.TempDir()
				require.NoError(t, dal.MarkCheckpointReady(mainDir))
				const sequence = 7
				batch := store.NewBatch()
				require.NoError(t, store.WriteProgress(batch, sequence))
				require.NoError(t, store.WritePendingCheckpointLog(batch, sequence))
				require.NoError(t, batch.Commit())

				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				done := make(chan error, 1)
				go func() { done <- store.WaitForCheckpoint(ctx, mainDir, readDir, sequence, nil) }()
				synctest.Wait()
				select {
				case err := <-done:
					t.Fatalf("wait returned with filesystem work still pending: %v", err)
				default:
				}

				if publish {
					require.NoError(t, dal.MarkCheckpointReady(readDir))
				}
				batch = store.NewBatch()
				require.NoError(t, store.WritePendingCheckpointLog(batch, 0))
				require.NoError(t, batch.Commit())
				store.NotifyProgress()
				select {
				case err := <-done:
					if publish {
						require.NoError(t, err)
					} else {
						require.ErrorIs(t, err, ErrCheckpointMaterializationSkipped)
					}
				case <-time.After(time.Second):
					t.Fatal("wait did not return after completing the filesystem action")
				}
			})
		})
	}
}

// TestWaitForCheckpointContextCancel unblocks on context cancellation and
// returns the context error rather than hanging. Exercises the missed-wakeup
// fix: the cancellation broadcast is delivered while holding progressMu, so a
// cancel that lands in the narrow window around cond.Wait() is never lost.
func TestWaitForCheckpointContextCancel(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		s := newTestStore(t)
		dir := t.TempDir() // never marked ready

		ctx, cancel := context.WithCancel(context.Background())

		waitErr := make(chan error, 1)
		go func() {
			waitErr <- s.WaitForCheckpoint(ctx, dir, dir, 0, nil)
		}()

		synctest.Wait()
		select {
		case err := <-waitErr:
			t.Fatalf("WaitForCheckpoint returned before cancel: %v", err)
		default:
		}

		cancel()

		select {
		case err := <-waitErr:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(5 * time.Second):
			t.Fatal("WaitForCheckpoint did not return after context cancel")
		}
	})
}

// Deletion must release a waiter even when the index builder sends no progress.
func TestWaitForCheckpointDeletedWhileWaiting(t *testing.T) {
	t.Parallel()
	// The 100ms lifecycle poll runs on the bubble's fake clock.
	synctest.Test(t, func(t *testing.T) {
		s := newTestStore(t)
		dir := t.TempDir()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		checked := make(chan struct{}, 1)
		var deleted atomic.Bool
		waitErr := make(chan error, 1)
		go func() {
			waitErr <- s.WaitForCheckpoint(ctx, dir, dir, 0, func() (CheckpointPrimaryState, error) {
				value := deleted.Load()
				select {
				case checked <- struct{}{}:
				default:
				}

				return CheckpointPrimaryState{Deleted: value}, nil
			})
		}()
		select {
		case <-checked:
		case <-ctx.Done():
			t.Fatal("checkpoint lifecycle was never checked")
		}
		select {
		case err := <-waitErr:
			t.Fatalf("wait returned while checkpoint was still live: %v", err)
		default:
		}
		deleted.Store(true)
		select {
		case err := <-waitErr:
			require.NoError(t, err)
		case <-ctx.Done():
			t.Fatal("deletion did not release checkpoint wait")
		}
		require.False(t, dal.CheckpointDirReady(dir))
	})
}

func TestWaitForCheckpointDeletionCheckError(t *testing.T) {
	t.Parallel()
	s := newTestStore(t)
	dir := t.TempDir()
	// The lifecycle check must not be bypassed by the ready-marker fast path.
	require.NoError(t, dal.MarkCheckpointReady(dir))
	wantErr := errors.New("checkpoint lifecycle unavailable")
	err := s.WaitForCheckpoint(context.Background(), dir, dir, 0, func() (CheckpointPrimaryState, error) {
		return CheckpointPrimaryState{}, wantErr
	})
	require.ErrorIs(t, err, wantErr)
}

func TestWaitForCheckpointDeletionSupersedesMissedReadCapture(t *testing.T) {
	t.Parallel()
	s := newTestStore(t)
	mainDir, readDir := t.TempDir(), t.TempDir()
	require.NoError(t, dal.MarkCheckpointReady(mainDir))
	require.NoError(t, dal.MarkCheckpointReady(readDir))
	batch := s.NewBatch()
	const sequence = 7
	require.NoError(t, s.WriteProgress(batch, sequence))
	require.NoError(t, batch.Commit())

	checks := 0
	err := s.WaitForCheckpoint(t.Context(), mainDir, readDir, sequence, func() (CheckpointPrimaryState, error) {
		checks++
		if checks == 1 {
			// The first snapshot saw a live checkpoint. Deletion commits
			// and cleans up the markers before the waiter observes them.
			require.NoError(t, os.RemoveAll(mainDir))
			require.NoError(t, os.RemoveAll(readDir))

			return CheckpointPrimaryState{}, nil
		}

		return CheckpointPrimaryState{Deleted: true}, nil
	})
	require.NoError(t, err)
	require.Equal(t, 2, checks)
}

func TestWaitForCheckpointChecksMainMarkerAfterPrimaryProgress(t *testing.T) {
	t.Parallel()
	s := newTestStore(t)
	mainDir, readDir := t.TempDir(), t.TempDir()
	require.NoError(t, dal.MarkCheckpointReady(readDir))

	err := s.WaitForCheckpoint(t.Context(), mainDir, readDir, 0, func() (CheckpointPrimaryState, error) {
		// The applier published the marker and then advanced the cursor
		// before the waiter sampled the primary snapshot.
		require.NoError(t, dal.MarkCheckpointReady(mainDir))

		return CheckpointPrimaryState{PastCreation: true}, nil
	})
	require.NoError(t, err)
}

func TestWaitForCheckpointReturnsTerminalProjectionFailure(t *testing.T) {
	t.Parallel()

	dir := filepath.Join(t.TempDir(), "pending")
	s := newTestStore(t)
	waitErr := make(chan error, 1)
	go func() {
		waitErr <- s.WaitForCheckpoint(context.Background(), dir, dir, 0, nil)
	}()

	s.SetReadProjectionFailed()
	require.ErrorIs(t, <-waitErr, ErrReadProjectionFailed)
}
