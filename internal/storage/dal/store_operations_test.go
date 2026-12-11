package dal

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
)

func TestStore_DataDir(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)
	require.NotEmpty(t, s.DataDir())
}

func TestStore_Flush(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)

	// Write some data and flush
	batch := s.OpenWriteSession()
	require.NoError(t, batch.SetBytes([]byte("flush-key"), []byte("flush-val")))
	require.NoError(t, batch.Commit())

	require.NoError(t, s.Flush())

	// Verify data is still accessible
	val, closer, err := s.Get([]byte("flush-key"))
	require.NoError(t, err)
	require.Equal(t, []byte("flush-val"), val)
	require.NoError(t, closer.Close())
}

func TestStore_CreateTemporaryCheckpoint(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)

	// Write some data
	batch := s.OpenWriteSession()
	require.NoError(t, batch.SetBytes([]byte("tmp-key"), []byte("tmp-val")))
	require.NoError(t, batch.Commit())

	// Create temporary checkpoint
	path, err := s.CreateTemporaryCheckpoint("test-backup")
	require.NoError(t, err)
	require.NotEmpty(t, path)

	// Verify the directory exists
	_, err = os.Stat(path)
	require.NoError(t, err)

	// TemporaryCheckpointPath should find it
	gotPath, exists := s.TemporaryCheckpointPath("test-backup")
	require.True(t, exists)
	require.Equal(t, path, gotPath)
}

func TestStore_RemoveTemporaryCheckpoint(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)

	// Create and remove
	_, err := s.CreateTemporaryCheckpoint("to-remove")
	require.NoError(t, err)

	require.NoError(t, s.RemoveTemporaryCheckpoint("to-remove"))

	// Should no longer exist
	_, exists := s.TemporaryCheckpointPath("to-remove")
	require.False(t, exists)
}

func TestStore_TemporaryCheckpointPath_NotFound(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)

	_, exists := s.TemporaryCheckpointPath("nonexistent")
	require.False(t, exists)
}

func TestStore_RestoreCheckpoint(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)

	// Write some data
	batch := s.OpenWriteSession()
	require.NoError(t, batch.SetBytes([]byte("pre-restore"), []byte("should-exist")))
	require.NoError(t, batch.Commit())

	// Create a checkpoint
	checkpoint := filepath.Join(t.TempDir(), "checkpoint")
	require.NoError(t, s.Checkpoint(checkpoint))

	// Write more data after the checkpoint
	batch2 := s.OpenWriteSession()
	require.NoError(t, batch2.SetBytes([]byte("post-snapshot"), []byte("after")))
	require.NoError(t, batch2.Commit())

	// Restore from the checkpoint
	require.NoError(t, s.restoreCheckpoint(checkpoint))

	// Data from before the checkpoint should exist
	val, closer, err := s.Get([]byte("pre-restore"))
	require.NoError(t, err)
	require.Equal(t, []byte("should-exist"), val)
	require.NoError(t, closer.Close())
}

func TestStore_RestoreCheckpoint_NonExistent(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)

	err := s.restoreCheckpoint(filepath.Join(t.TempDir(), "missing"))
	require.Error(t, err)
}

func TestStore_RestoreCheckpoint_PreservesPersistedConfig(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)

	// Write a persisted config key (simulates node identity)
	configKey := []byte{ZoneClusterPersistent, SubGlobPersistedConfig}
	configVal := []byte(`{"nodeId":"node-1","clusterId":"cluster-1"}`)

	batch := s.OpenWriteSession()
	require.NoError(t, batch.SetBytes(configKey, configVal))
	require.NoError(t, batch.SetBytes([]byte("other-data"), []byte("value")))
	require.NoError(t, batch.Commit())

	// Create a snapshot
	checkpoint := filepath.Join(t.TempDir(), "checkpoint")
	require.NoError(t, s.Checkpoint(checkpoint))

	// Write new data and a DIFFERENT config after the snapshot
	batch2 := s.OpenWriteSession()
	require.NoError(t, batch2.SetBytes(configKey, []byte(`{"nodeId":"node-2"}`)))
	require.NoError(t, batch2.SetBytes([]byte("post-snapshot-data"), []byte("new")))
	require.NoError(t, batch2.Commit())

	// Restore from the checkpoint. The code should preserve the CURRENT node's config
	// (node-2) even though the checkpoint has node-1.
	require.NoError(t, s.restoreCheckpoint(checkpoint))

	// The persisted config should be the one from BEFORE restore (node-2),
	// because RestoreCheckpoint reads and re-writes the current node's config.
	val, closer, err := s.Get(configKey)
	require.NoError(t, err)
	// The preserved config is whatever was in the DB before close, which was node-2
	require.JSONEq(t, `{"nodeId":"node-2"}`, string(val))
	require.NoError(t, closer.Close())
}

func TestStore_Checkpoint(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)

	// Write some data
	batch := s.OpenWriteSession()
	require.NoError(t, batch.SetBytes([]byte("cp-key"), []byte("cp-val")))
	require.NoError(t, batch.Commit())

	// Create a standalone checkpoint
	destDir := filepath.Join(t.TempDir(), "standalone-cp")
	require.NoError(t, s.Checkpoint(destDir))

	// Verify we can open it
	db, err := pebble.Open(destDir, &pebble.Options{
		Logger:   DiscardPebbleLogger(),
		ReadOnly: true,
	})
	require.NoError(t, err)

	val, closer, err := db.Get([]byte("cp-key"))
	require.NoError(t, err)
	require.Equal(t, []byte("cp-val"), val)
	require.NoError(t, closer.Close())
	require.NoError(t, db.Close())
}

func TestStore_CleansPartialIncomingCheckpointOnStartup(t *testing.T) {
	t.Parallel()

	ctx := logging.TestingContext()
	logger := logging.FromContext(ctx)
	meter := noop.NewMeterProvider().Meter("test")

	dataDir := t.TempDir()
	incoming := filepath.Join(dataDir, "incoming-checkpoint")
	require.NoError(t, os.MkdirAll(incoming, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(incoming, "partial"), []byte("x"), 0o644))

	s, err := NewStore(dataDir, logger, meter, DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })

	_, err = os.Stat(incoming)
	require.ErrorIs(t, err, os.ErrNotExist, "startup must remove partial follower-sync staging")
}

// TestStore_PrepareIncomingRestoreLocation pins the new staging path so a
// future move is caught by tests, not by surprise on production restore.
func TestStore_PrepareIncomingRestoreLocation(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)

	dir, err := s.PrepareIncomingRestore()
	require.NoError(t, err)
	require.Equal(t, filepath.Join(s.DataDir(), "incoming-checkpoint"), dir)

	info, err := os.Stat(dir)
	require.NoError(t, err)
	require.True(t, info.IsDir())
}

func TestIncomingRestoreReleasesTransferWithoutNumberedCheckpoints(t *testing.T) {
	t.Parallel()

	donor := newTestStore(t)
	receiver := newTestStore(t)
	restore := NewIncomingRestoreFactory(receiver)
	checkpointsPath := filepath.Join(receiver.DataDir(), checkpointsDir)

	for _, value := range []string{"first image", "second image"} {
		batch := donor.OpenWriteSession()
		require.NoError(t, batch.SetBytes([]byte("checkpoint-key"), []byte(value)))
		require.NoError(t, batch.Commit())

		err := restore.Run(func(stagingDir string) error {
			if err := os.Remove(stagingDir); err != nil {
				return err
			}

			return donor.Checkpoint(stagingDir)
		})
		require.NoError(t, err)
		require.NoDirExists(t, filepath.Join(receiver.DataDir(), incomingCheckpointDir))
		require.NoDirExists(t, checkpointsPath)
		got, closer, err := receiver.Get([]byte("checkpoint-key"))
		require.NoError(t, err)
		require.Equal(t, []byte(value), got)
		require.NoError(t, closer.Close())
	}
}

func TestStore_NewIter(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)

	batch := s.OpenWriteSession()
	require.NoError(t, batch.SetBytes([]byte("iter-a"), []byte("1")))
	require.NoError(t, batch.SetBytes([]byte("iter-b"), []byte("2")))
	require.NoError(t, batch.Commit())

	handle, err := s.NewDirectReadHandle()
	require.NoError(t, err)
	defer func() { _ = handle.Close() }()

	iter, err := handle.NewIter(&pebble.IterOptions{
		LowerBound: []byte("iter-"),
		UpperBound: []byte("iter-\xff"),
	})
	require.NoError(t, err)

	defer func() { _ = iter.Close() }()

	var keys []string
	for iter.First(); iter.Valid(); iter.Next() {
		keys = append(keys, string(iter.Key()))
	}

	require.NoError(t, iter.Error())
	require.Equal(t, []string{"iter-a", "iter-b"}, keys)
}

func TestStore_OpenReadOnly(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)

	// Write data
	batch := s.OpenWriteSession()
	require.NoError(t, batch.SetBytes([]byte("ro-key"), []byte("ro-val")))
	require.NoError(t, batch.Commit())

	// Create a checkpoint we can open read-only
	cpDir := filepath.Join(t.TempDir(), "ro-cp")
	require.NoError(t, s.Checkpoint(cpDir))

	ctx := logging.TestingContext()
	logger := logging.FromContext(ctx)

	roStore, err := OpenReadOnly(cpDir, logger)
	require.NoError(t, err)

	defer func() { _ = roStore.Close() }()

	val, closer, err := roStore.Get([]byte("ro-key"))
	require.NoError(t, err)
	require.Equal(t, []byte("ro-val"), val)
	require.NoError(t, closer.Close())

	// Regression: OpenReadOnly is used as a secondary store during full
	// backups while the primary still holds its working set. MaxOpenFiles
	// must stay capped so Pebble does not warm up table metadata for every
	// SST in large stores (observed pushing pods past their memory limit
	// on a 290 GB checkpoint).
	require.Equal(t, 32, roStore.opts.MaxOpenFiles,
		"OpenReadOnly must bound MaxOpenFiles to keep the secondary store's table-metadata footprint small")
}

func TestStore_OpenDirect(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)

	// Write data
	batch := s.OpenWriteSession()
	require.NoError(t, batch.SetBytes([]byte("direct-key"), []byte("direct-val")))
	require.NoError(t, batch.Commit())

	// Create a checkpoint we can open directly
	cpDir := filepath.Join(t.TempDir(), "direct-cp")
	require.NoError(t, s.Checkpoint(cpDir))

	ctx := logging.TestingContext()
	logger := logging.FromContext(ctx)

	directStore, err := OpenDirect(cpDir, logger)
	require.NoError(t, err)

	defer func() { _ = directStore.Close() }()

	val, closer, err := directStore.Get([]byte("direct-key"))
	require.NoError(t, err)
	require.Equal(t, []byte("direct-val"), val)
	require.NoError(t, closer.Close())
}

func TestStore_NewStoreReopensExisting(t *testing.T) {
	t.Parallel()

	ctx := logging.TestingContext()
	logger := logging.FromContext(ctx)
	meter := noop.NewMeterProvider().Meter("test")
	dir := t.TempDir()

	// Create store and write data
	s1, err := NewStore(dir, logger, meter, DefaultConfig())
	require.NoError(t, err)

	batch := s1.OpenWriteSession()
	require.NoError(t, batch.SetBytes([]byte("persist-key"), []byte("persist-val")))
	require.NoError(t, batch.Commit())

	// A staged restore seed must not override an existing live store.
	require.NoError(t, s1.Checkpoint(filepath.Join(dir, checkpointsDir, "0")))

	require.NoError(t, s1.Close())

	// Reopen the store
	s2, err := NewStore(dir, logger, meter, DefaultConfig())
	require.NoError(t, err)

	defer func() { _ = s2.Close() }()

	val, closer, err := s2.Get([]byte("persist-key"))
	require.NoError(t, err)
	require.Equal(t, []byte("persist-val"), val)
	require.NoError(t, closer.Close())
}

func TestStoreRefusesObsoleteNumberedCheckpointWithoutLive(t *testing.T) {
	t.Parallel()

	dataDir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dataDir, checkpointsDir, "1"), 0o755))

	store, err := NewStore(dataDir, logging.NopZap(), noop.NewMeterProvider().Meter("test"), DefaultConfig())
	require.ErrorContains(t, err, "unexpected checkpoints already exist")
	require.Nil(t, store)
	require.NoDirExists(t, filepath.Join(dataDir, liveDir))
}

// TestDeleteQueryCheckpointFilesDefersRemovalForAcquiredReader reproduces
// EN-2047: Pebble can open an SST lazily after a checkpoint reader is acquired,
// so neither component may be unlinked until that reader releases its lease.
func TestDeleteQueryCheckpointFilesDefersRemovalForAcquiredReader(t *testing.T) {
	t.Parallel()

	dataDir := t.TempDir()
	store, err := NewStore(dataDir, logging.NopZap(), noop.NewMeterProvider().Meter("test"), DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	const checkpointID = uint64(41)
	mainFile := filepath.Join(store.QueryCheckpointMainDir(checkpointID), "main.sst")
	readIndexFile := filepath.Join(store.QueryCheckpointReadIndexDir(checkpointID), "read-index.sst")
	for _, path := range []string{mainFile, readIndexFile} {
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
		require.NoError(t, os.WriteFile(path, []byte("still-readable"), 0o640))
	}

	release, acquired := store.AcquireQueryCheckpoint(checkpointID)
	require.True(t, acquired)
	require.NoError(t, store.DeleteQueryCheckpointFiles(checkpointID))

	for _, path := range []string{mainFile, readIndexFile} {
		contents, readErr := os.ReadFile(path)
		require.NoError(t, readErr)
		require.Equal(t, []byte("still-readable"), contents)
	}

	_, acquired = store.AcquireQueryCheckpoint(checkpointID)
	require.False(t, acquired, "deletion must reject readers that arrive after the commit")

	release()
	_, err = os.Stat(filepath.Dir(filepath.Dir(mainFile)))
	require.True(t, os.IsNotExist(err), "the last release must remove both checkpoint components")
}

func TestDeleteQueryCheckpointFilesWaitsForConcurrentReaders(t *testing.T) {
	t.Parallel()

	dataDir := t.TempDir()
	store, err := NewStore(dataDir, logging.NopZap(), noop.NewMeterProvider().Meter("test"), DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	const checkpointID = uint64(42)
	checkpointDir := filepath.Dir(store.QueryCheckpointMainDir(checkpointID))
	require.NoError(t, os.MkdirAll(checkpointDir, 0o750))

	releaseFirst, acquired := store.AcquireQueryCheckpoint(checkpointID)
	require.True(t, acquired)
	releaseSecond, acquired := store.AcquireQueryCheckpoint(checkpointID)
	require.True(t, acquired)
	require.NoError(t, store.DeleteQueryCheckpointFiles(checkpointID))

	firstReleased := make(chan struct{})
	go func() {
		releaseFirst()
		close(firstReleased)
	}()
	<-firstReleased
	_, err = os.Stat(checkpointDir)
	require.NoError(t, err, "one remaining reader must keep the checkpoint")

	secondReleased := make(chan struct{})
	go func() {
		releaseSecond()
		close(secondReleased)
	}()
	<-secondReleased
	_, err = os.Stat(checkpointDir)
	require.True(t, os.IsNotExist(err), "the concurrent final release must remove the checkpoint")
}
