package wal

import (
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/client/pkg/v3/fileutil"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.uber.org/zap"
)

// lockClosedWALSegment creates a closed etcd WAL and locks its segment through
// another open file description, as a forked child that has not exec'd yet.
func lockClosedWALSegment(t *testing.T) (string, *fileutil.LockedFile) {
	t.Helper()

	dir := filepath.Join(t.TempDir(), etcdWalDir)
	w, err := wal.Create(zap.NewNop(), dir, nil)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	segments, err := filepath.Glob(filepath.Join(dir, "*.wal"))
	require.NoError(t, err)
	require.Len(t, segments, 1)
	held, err := fileutil.TryLockFile(segments[0], os.O_RDWR, fileutil.PrivateFileMode)
	require.NoError(t, err)

	return dir, held
}

func TestOpenWAL_WaitsForReleasedSegmentLock(t *testing.T) {
	t.Parallel()

	dir, held := lockClosedWALSegment(t)
	synctest.Test(t, func(t *testing.T) {
		const holdFor = time.Second
		go func() {
			time.Sleep(holdFor)
			_ = held.Close() // Releasing the lock is the point; a close error would surface as a failed open.
		}()

		start := time.Now()
		w, err := openWAL(zap.NewNop(), dir, &walpb.Snapshot{})
		require.NoError(t, err)
		require.GreaterOrEqual(t, time.Since(start), holdFor)
		require.NoError(t, w.Close())
	})
}

func TestOpenWAL_GivesUpOnHeldSegmentLock(t *testing.T) {
	t.Parallel()

	dir, held := lockClosedWALSegment(t)
	t.Cleanup(func() { _ = held.Close() })
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		_, err := openWAL(zap.NewNop(), dir, &walpb.Snapshot{})
		require.ErrorIs(t, err, fileutil.ErrLocked)
		elapsed := time.Since(start)
		require.GreaterOrEqual(t, elapsed, 5*time.Second)
		require.LessOrEqual(t, elapsed, 5*time.Second+walLockRetryInterval)
	})
}
