package dal

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
)

func TestSSTPrehasherFromPebbleFlush(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	store.PauseSSTPrehash()
	store.ResumeSSTPrehash()
	batch := store.OpenWriteSession()
	require.NoError(t, batch.SetBytes([]byte("prehash-key"), []byte("prehash-value")))
	require.NoError(t, batch.Commit())
	require.NoError(t, store.Flush())

	checkpoint, err := store.CreateTemporaryCheckpoint("prehash-test")
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.RemoveTemporaryCheckpoint("prehash-test") })
	entries, err := os.ReadDir(checkpoint)
	require.NoError(t, err)
	var name string
	for _, entry := range entries {
		if filepath.Ext(entry.Name()) == ".sst" {
			name = entry.Name()

			break
		}
	}
	require.NotEmpty(t, name)
	path := filepath.Join(checkpoint, name)
	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		_, ok := store.LookupPrehashedSST(name, info)

		return ok
	}, 5*time.Second, 10*time.Millisecond)
	hash, ok := store.LookupPrehashedSST(name, info)
	require.True(t, ok)
	actual, err := hashCompletedSST(path)
	require.NoError(t, err)
	require.Equal(t, actual.hash, hash)
}

func TestSSTPrehasherRejectsReplacementDeletionAndRestore(t *testing.T) {
	t.Parallel()
	live := t.TempDir()
	tracker := newSSTPrehasher(live, logging.Testing())
	tracker.beginBackup()
	tracker.endBackup()
	listener := tracker.listener()
	name := "000010.sst"
	path := filepath.Join(live, name)
	require.NoError(t, os.WriteFile(path, []byte("old"), 0o600))
	listener.TableCreated(pebble.TableCreateInfo{JobID: 1, Path: path})
	listener.CompactionEnd(pebble.CompactionInfo{JobID: 1})
	oldInfo, err := os.Stat(path)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		_, ok := tracker.lookup(name, oldInfo)

		return ok
	}, 5*time.Second, 10*time.Millisecond)

	replacement := filepath.Join(live, "replacement")
	require.NoError(t, os.WriteFile(replacement, []byte("new"), 0o600))
	require.NoError(t, os.Rename(replacement, path))
	newInfo, err := os.Stat(path)
	require.NoError(t, err)
	_, ok := tracker.lookup(name, newInfo)
	require.False(t, ok, "same name and size with different inode must not reuse a hash")
	listener.TableDeleted(pebble.TableDeleteInfo{Path: path})
	_, ok = tracker.lookup(name, oldInfo)
	require.False(t, ok)

	listener.TableCreated(pebble.TableCreateInfo{JobID: 2, Path: path})
	listener.FlushEnd(pebble.FlushInfo{JobID: 2})
	require.Eventually(t, func() bool {
		_, ok := tracker.lookup(name, newInfo)

		return ok
	}, 5*time.Second, 10*time.Millisecond)
	tracker.reset()
	_, ok = tracker.lookup(name, newInfo)
	require.False(t, ok, "checkpoint restore must invalidate prior identities")
	tracker.close()
}

func TestSSTPrehasherSkipsFailedJob(t *testing.T) {
	t.Parallel()
	live := t.TempDir()
	tracker := newSSTPrehasher(live, logging.Testing())
	tracker.beginBackup()
	tracker.endBackup()
	name := "000011.sst"
	path := filepath.Join(live, name)
	require.NoError(t, os.WriteFile(path, []byte("data"), 0o600))
	listener := tracker.listener()
	listener.TableCreated(pebble.TableCreateInfo{JobID: 3, Path: path})
	listener.FlushEnd(pebble.FlushInfo{JobID: 3, Err: os.ErrInvalid})
	info, err := os.Stat(path)
	require.NoError(t, err)
	_, ok := tracker.lookup(name, info)
	require.False(t, ok)
	tracker.close()
}

func TestSSTPrehasherPausesDuringBackup(t *testing.T) {
	t.Parallel()
	live := t.TempDir()
	tracker := newSSTPrehasher(live, logging.Testing())
	tracker.beginBackup()
	name := "000013.sst"
	path := filepath.Join(live, name)
	require.NoError(t, os.WriteFile(path, []byte("data"), 0o600))
	listener := tracker.listener()
	listener.TableCreated(pebble.TableCreateInfo{JobID: 1, Path: path})
	listener.FlushEnd(pebble.FlushInfo{JobID: 1})
	info, err := os.Stat(path)
	require.NoError(t, err)
	_, ok := tracker.lookup(name, info)
	require.False(t, ok)
	tracker.endBackup()
	listener.TableCreated(pebble.TableCreateInfo{JobID: 2, Path: path})
	listener.FlushEnd(pebble.FlushInfo{JobID: 2})
	require.Eventually(t, func() bool {
		_, ok := tracker.lookup(name, info)

		return ok
	}, 5*time.Second, 10*time.Millisecond)
	tracker.close()
}

func TestSSTPrehasherHandlesIngestedTable(t *testing.T) {
	t.Parallel()
	live := t.TempDir()
	tracker := newSSTPrehasher(live, logging.Testing())
	tracker.beginBackup()
	tracker.endBackup()
	name := "000014.sst"
	path := filepath.Join(live, name)
	require.NoError(t, os.WriteFile(path, []byte("ingested"), 0o600))
	listener := tracker.listener()
	listener.TableCreated(pebble.TableCreateInfo{JobID: 4, Path: path, Reason: "ingesting"})
	listener.TableIngested(pebble.TableIngestInfo{JobID: 4})
	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		_, ok := tracker.lookup(name, info)

		return ok
	}, 5*time.Second, 10*time.Millisecond)
	tracker.close()
}

func TestSSTPrehasherQueueIsBounded(t *testing.T) {
	t.Parallel()
	tracker := newSSTPrehasher(t.TempDir(), logging.Testing())
	tracker.beginBackup()
	tracker.endBackup()
	tracker.mu.Lock()
	tracker.running = true // Hold the worker so the test can inspect backlog size.
	tracker.mu.Unlock()
	listener := tracker.listener()
	for i := range maxQueuedSSTHashes * 2 {
		path := filepath.Join(tracker.liveDir, fmt.Sprintf("%06d.sst", i))
		listener.TableCreated(pebble.TableCreateInfo{JobID: i, Path: path})
		listener.FlushEnd(pebble.FlushInfo{JobID: i})
	}
	tracker.mu.Lock()
	queued := len(tracker.queue)
	tracker.mu.Unlock()
	require.Equal(t, maxQueuedSSTHashes, queued)
	tracker.close()
}

func TestSSTPrehasherPendingJobsAreBounded(t *testing.T) {
	t.Parallel()
	tracker := newSSTPrehasher(t.TempDir(), logging.Testing())
	tracker.beginBackup()
	tracker.endBackup()
	listener := tracker.listener()
	for i := range maxQueuedSSTHashes * 2 {
		path := filepath.Join(tracker.liveDir, fmt.Sprintf("%06d.sst", i))
		listener.TableCreated(pebble.TableCreateInfo{JobID: i, Path: path})
	}
	tracker.mu.Lock()
	pending := tracker.pending
	jobs := len(tracker.jobs)
	tracker.mu.Unlock()
	require.Equal(t, maxQueuedSSTHashes, pending)
	require.Equal(t, maxQueuedSSTHashes, jobs)
	tracker.close()
}

func TestStoreCloseWaitsForActiveSSTPrehash(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	tracker := store.sstPrehasher
	started := make(chan struct{})
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)
	tracker.hash = func(path string) (sstDigest, error) {
		close(started)
		<-release

		return hashCompletedSST(path)
	}
	store.PauseSSTPrehash()
	store.ResumeSSTPrehash()
	path := filepath.Join(tracker.liveDir, "900001.sst")
	require.NoError(t, os.WriteFile(path, []byte("completed SST"), 0o600))
	tracker.created(pebble.TableCreateInfo{JobID: 1, Path: path})
	tracker.finished(1, nil)
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("prehash did not start")
	}

	closed := make(chan error, 1)
	go func() { closed <- store.Close() }()
	require.Eventually(t, func() bool {
		tracker.mu.Lock()
		defer tracker.mu.Unlock()

		return tracker.closed
	}, 5*time.Second, time.Millisecond)
	require.Never(t, func() bool { return len(closed) != 0 }, 25*time.Millisecond, time.Millisecond,
		"Store.Close must wait for the in-flight prehash")
	unblock()
	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Store.Close did not return after prehash exited")
	}
}
