package backup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
)

type manifestReadForbiddenStorage struct{ *inMemoryBackupStorage }

func (s *manifestReadForbiddenStorage) GetFile(ctx context.Context, key string) (io.ReadCloser, error) {
	if key == ManifestKey("bucket") {
		return nil, errors.New("prepared backup must not read the previous S3 manifest")
	}

	return s.inMemoryBackupStorage.GetFile(ctx, key)
}

func TestPrepareBackupSkipsPreviousS3ManifestRead(t *testing.T) {
	t.Parallel()
	storage := &manifestReadForbiddenStorage{inMemoryBackupStorage: newInMemoryBackupStorage()}
	store := newBackupTestStore(t)
	manifest, result, err := PrepareBackup(t.Context(), logging.Testing(), store, storage, "bucket", "no-manifest-read", "", nil)
	require.NoError(t, err)
	require.NotNil(t, manifest.Checkpoint)
	require.NotNil(t, result)
}

func TestLegacyManifestWithoutExecutorOrFenceStillDecodes(t *testing.T) {
	t.Parallel()
	manifest, err := DecodeManifest([]byte(`{"checkpoint":{"files":{"000010.sst":{"size":3,"key":"bucket/data/000010.sst.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}}}}`))
	require.NoError(t, err)
	require.NoError(t, ValidateCheckpointOnlyManifest(manifest))
	require.Zero(t, manifest.ExecutorNodeID)
	require.Empty(t, manifest.PublicationFence)
}

// versionedTestStorage models the manifest compare-and-swap while retaining
// the existing in-memory object store's real Get/List/Put behavior.
type versionedTestStorage struct {
	*inMemoryBackupStorage

	mu      sync.Mutex
	version uint64
}

func (s *versionedTestStorage) GetVersionedFile(ctx context.Context, key string) (io.ReadCloser, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	body, err := s.GetFile(ctx, key)
	if err != nil {
		return nil, "", err
	}

	return body, strconv.FormatUint(s.version, 10), nil
}

func (s *versionedTestStorage) PutFileIfVersion(ctx context.Context, key string, data io.Reader, size int64, version string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	current := ""
	if s.version > 0 {
		current = strconv.FormatUint(s.version, 10)
	}
	if current != version {
		return ErrManifestVersionChanged
	}
	if err := s.PutFile(ctx, key, data, size); err != nil {
		return err
	}
	s.version++

	return nil
}

func TestPublishPreparedBackupFencesStaleManifestAndRejectsRegression(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	storage := &versionedTestStorage{inMemoryBackupStorage: newInMemoryBackupStorage()}
	store := newBackupTestStore(t)
	first, _, err := PrepareBackup(ctx, logging.Testing(), store, storage, "bucket", "first", "", nil)
	require.NoError(t, err)
	previous, version, err := ReadManifestVersioned(ctx, storage, ManifestKey("bucket"))
	require.NoError(t, err)
	require.Empty(t, version)
	require.NoError(t, PublishPreparedBackup(ctx, storage, "bucket", previous, version, first, 2))
	published, nextVersion, err := ReadManifestVersioned(ctx, storage, ManifestKey("bucket"))
	require.NoError(t, err)
	require.Equal(t, uint64(2), published.ExecutorNodeID)
	require.NotEmpty(t, nextVersion)

	second, _, err := PrepareBackup(ctx, logging.Testing(), store, storage, "bucket", "second", "", nil)
	require.NoError(t, err)
	require.ErrorIs(t, PublishPreparedBackup(ctx, storage, "bucket", previous, version, second, 3), ErrManifestVersionChanged)
	published.Checkpoint.LastAppliedIndex = second.Checkpoint.LastAppliedIndex + 1
	second.Checkpoint.LastAppliedIndex = 0
	require.ErrorContains(t, PublishPreparedBackup(ctx, storage, "bucket", published, nextVersion, second, 3), "regresses")
	actual, err := ReadManifest(ctx, storage, ManifestKey("bucket"))
	require.NoError(t, err)
	require.Equal(t, uint64(2), actual.ExecutorNodeID)
	// The prepared objects remain, but the current restore point did not move.
	require.NotEmpty(t, actual.Checkpoint.Files)
}

type exactKeyStorage struct {
	*inMemoryBackupStorage

	mu      sync.Mutex
	keys    map[string]bool
	checked []string
}

func (s *exactKeyStorage) ListFiles(context.Context, string) ([]string, error) {
	return nil, errors.New("prepared validation must not list historical objects")
}

func (s *exactKeyStorage) FileExists(_ context.Context, key string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.checked = append(s.checked, key)

	return s.keys[key], nil
}

type blockingExistenceStorage struct {
	*inMemoryBackupStorage

	started chan struct{}
	release chan struct{}
	active  atomic.Int32
	peak    atomic.Int32
}

func (s *blockingExistenceStorage) FileExists(ctx context.Context, _ string) (bool, error) {
	active := s.active.Add(1)
	defer s.active.Add(-1)
	for peak := s.peak.Load(); active > peak && !s.peak.CompareAndSwap(peak, active); peak = s.peak.Load() {
	}
	s.started <- struct{}{}
	select {
	case <-s.release:
		return true, nil
	case <-ctx.Done():
		return false, ctx.Err()
	}
}

func TestValidatePreparedBackupBoundsConcurrentObjectChecks(t *testing.T) {
	t.Parallel()
	const bucketID = "bucket"
	files := make(map[string]CheckpointFile)
	for i := range preparedObjectCheckConcurrency + 1 {
		name := fmt.Sprintf("%06d.sst", i)
		files[name] = CheckpointFile{Size: 1, Key: CheckpointFileKey(bucketID, name, strings.Repeat("a", 64))}
	}
	storage := &blockingExistenceStorage{
		inMemoryBackupStorage: newInMemoryBackupStorage(),
		started:               make(chan struct{}, len(files)),
		release:               make(chan struct{}),
	}
	release := sync.OnceFunc(func() { close(storage.release) })
	t.Cleanup(release)
	done := make(chan error, 1)
	go func() {
		done <- ValidatePreparedBackup(t.Context(), storage, bucketID, nil,
			&Manifest{Checkpoint: &CheckpointManifest{Files: files}}, 2)
	}()
	require.Eventually(t, func() bool { return len(storage.started) >= preparedObjectCheckConcurrency },
		5*time.Second, time.Millisecond)
	require.Equal(t, int32(preparedObjectCheckConcurrency), storage.peak.Load())
	release()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("prepared backup validation did not finish after releasing checks")
	}
	require.Len(t, storage.started, len(files))
	require.Equal(t, int32(preparedObjectCheckConcurrency), storage.peak.Load())
}

func TestValidatePreparedBackupChecksOnlyManifestKeys(t *testing.T) {
	t.Parallel()
	const bucketID = "bucket"
	files := make(map[string]CheckpointFile)
	keys := make(map[string]bool)
	for i := range 3 {
		name := fmt.Sprintf("%06d.sst", i)
		key := CheckpointFileKey(bucketID, name, strings.Repeat(string(rune('a'+i)), 64))
		files[name] = CheckpointFile{Size: 1, Key: key}
		keys[key] = true
	}
	storage := &exactKeyStorage{inMemoryBackupStorage: newInMemoryBackupStorage(), keys: keys}
	manifest := &Manifest{Checkpoint: &CheckpointManifest{Files: files}}
	require.NoError(t, ValidatePreparedBackup(t.Context(), storage, bucketID, nil, manifest, 2))
	require.Len(t, storage.checked, len(files))
	for _, key := range storage.checked {
		require.Contains(t, keys, key)
	}
	delete(storage.keys, files["000001.sst"].Key)
	storage.checked = nil
	require.ErrorContains(t, ValidatePreparedBackup(t.Context(), storage, bucketID, nil, manifest, 2), "is missing")
}
