package backup

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
)

func TestListCheckpointFilesWithInventoryReusesOnlyImmutableSST(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	sst := []byte("immutable-sst")
	manifest := []byte("mutable-manifest")
	require.NoError(t, os.WriteFile(filepath.Join(dir, "000010.sst"), sst, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "MANIFEST-000001"), manifest, 0o600))
	sum := sha256.Sum256(sst)
	old := CheckpointFile{Size: int64(len(sst)), Key: CheckpointFileKey("old-destination", "000010.sst", hex.EncodeToString(sum[:]))}
	known := map[string]CheckpointFile{"000010.sst": old, "MANIFEST-000001": {Size: int64(len(manifest)), Key: old.Key}}
	files, reused, prehashed, err := listCheckpointFilesWithInventory(t.Context(), "new-destination", dir, known, nil)
	require.NoError(t, err)
	require.Empty(t, prehashed)
	require.Equal(t, CheckpointFileKey("new-destination", "000010.sst", hex.EncodeToString(sum[:])), files["000010.sst"].Key)
	require.Contains(t, reused, "000010.sst")
	require.NotContains(t, reused, "MANIFEST-000001")
	manifestSum := sha256.Sum256(manifest)
	require.Equal(t, CheckpointFileKey("new-destination", "MANIFEST-000001", hex.EncodeToString(manifestSum[:])), files["MANIFEST-000001"].Key)
}

func TestMissingCachedSSTObjectIsRehashedBeforeUpload(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	name := "000010.sst"
	require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("new"), 0o600))
	oldSum := sha256.Sum256([]byte("old"))
	files := map[string]CheckpointFile{name: {Size: 3, Key: CheckpointFileKey("bucket", name, hex.EncodeToString(oldSum[:]))}}
	cached := map[string]struct{}{name: {}}
	bytesHashed, err := rehashMissingCachedFiles(t.Context(), "bucket", dir, files, cached, map[string]struct{}{})
	require.NoError(t, err)
	require.Equal(t, int64(3), bytesHashed)
	require.Empty(t, cached)
	newSum := sha256.Sum256([]byte("new"))
	require.Equal(t, CheckpointFileKey("bucket", name, hex.EncodeToString(newSum[:])), files[name].Key)
}

func TestPrehashedNewSSTCanBeUploadedWithoutRehash(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	name := "000012.sst"
	data := []byte("new immutable SST")
	require.NoError(t, os.WriteFile(filepath.Join(dir, name), data, 0o600))
	sum := sha256.Sum256(data)
	hash := hex.EncodeToString(sum[:])
	lookupCalled := false
	files, published, prehashed, err := listCheckpointFilesWithInventory(t.Context(), "bucket", dir, nil, func(candidate string, info os.FileInfo) (string, bool) {
		lookupCalled = true
		require.Equal(t, name, candidate)
		require.Equal(t, int64(len(data)), info.Size())

		return hash, true
	})
	require.NoError(t, err)
	require.True(t, lookupCalled)
	require.Empty(t, published)
	require.Contains(t, prehashed, name)
	require.Equal(t, CheckpointFileKey("bucket", name, hash), files[name].Key)

	// An absent object is expected for a newly created SST. Only a published
	// inventory hit needs the defensive rehash before upload.
	bytesHashed, err := rehashMissingCachedFiles(t.Context(), "bucket", dir, files, published, map[string]struct{}{})
	require.NoError(t, err)
	require.Zero(t, bytesHashed)
	require.Equal(t, CheckpointFileKey("bucket", name, hash), files[name].Key)
}

func TestBackupUsesPrehashAfterFirstRun(t *testing.T) {
	t.Parallel()
	store := newBackupTestStore(t)
	storage := newInMemoryBackupStorage()
	_, err := RunBackup(t.Context(), logging.Testing(), store, storage, "bucket", "initial")
	require.NoError(t, err)

	batch := store.OpenWriteSession()
	require.NoError(t, batch.SetBytes([]byte("after-first-backup"), []byte("new data")))
	require.NoError(t, batch.Commit())
	require.NoError(t, store.Flush())
	liveDir := filepath.Join(store.DataDir(), "live")
	var prehashedName string
	require.Eventually(t, func() bool {
		entries, readErr := os.ReadDir(liveDir)
		if readErr != nil {
			return false
		}
		for _, entry := range entries {
			if !strings.HasSuffix(entry.Name(), ".sst") {
				continue
			}
			info, statErr := os.Stat(filepath.Join(liveDir, entry.Name()))
			if statErr != nil {
				continue
			}
			if _, ok := store.LookupPrehashedSST(entry.Name(), info); ok {
				prehashedName = entry.Name()

				return true
			}
		}

		return false
	}, 5*time.Second, 10*time.Millisecond)

	_, err = RunBackup(t.Context(), logging.Testing(), store, storage, "bucket", "with-prehash")
	require.NoError(t, err)
	manifest, err := ReadManifest(t.Context(), storage, ManifestKey("bucket"))
	require.NoError(t, err)
	file, ok := manifest.Checkpoint.Files[prehashedName]
	require.True(t, ok, "prehashed SST should be present in the next checkpoint")
	reader, err := storage.GetFile(t.Context(), file.Key)
	require.NoError(t, err)
	data, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.NoError(t, reader.Close())
	sum := sha256.Sum256(data)
	require.Equal(t, CheckpointFileKey("bucket", prehashedName, hex.EncodeToString(sum[:])), file.Key)
}

func TestInventoryStopsBetweenSSTsOnCancellation(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	for _, name := range []string{"000001.sst", "000002.sst"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("sst"), 0o600))
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var visited []string
	_, _, _, err := listCheckpointFilesWithInventory(ctx, "bucket", dir, nil, func(name string, _ os.FileInfo) (string, bool) {
		visited = append(visited, name)
		cancel()

		return "", false
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, []string{"000001.sst"}, visited)
}

func listCheckpointFilesWithInventory(ctx context.Context, bucketID, dir string, inventory map[string]CheckpointFile, lookupPrehash func(string, os.FileInfo) (string, bool)) (map[string]CheckpointFile, map[string]struct{}, map[string]struct{}, error) {
	names, err := checkpointNames(ctx, dir, false, 0)
	if err != nil {
		return nil, nil, nil, err
	}
	source := checkpointSource{dir: dir, names: names, inventory: inventory, lookupPrehash: lookupPrehash}
	err = source.hashFiles(ctx, bucketID)

	return source.files, source.cached, source.prehashed, err
}

func TestPairedBackupRequiresReadIndexCheckpoint(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := newBackupTestStore(t)
	storage := newInMemoryBackupStorage()
	_, err := RunBackupWithReadIndex(ctx, logging.Testing(), store, storage, "bucket", "paired", "")
	require.ErrorContains(t, err, "paired backup requires a read index checkpoint")
	_, _, err = PrepareBackupWithReadIndex(ctx, logging.Testing(), store, storage, "bucket", "paired", "", nil, "")
	require.ErrorContains(t, err, "paired backup requires a read index checkpoint")
	_, err = storage.GetFile(ctx, ManifestKey("bucket"))
	require.ErrorIs(t, err, ErrFileNotFound)

	manifest, _, err := PrepareBackup(ctx, logging.Testing(), store, storage, "bucket", "primary", "", nil)
	require.NoError(t, err)
	require.Nil(t, manifest.Checkpoint.ReadIndex)
	require.NoError(t, ValidatePreparedBackup(ctx, storage, "bucket", nil, manifest, 1))
}
