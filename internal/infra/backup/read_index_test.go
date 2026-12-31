package backup

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

func TestReadIndexCheckpointReplacement(t *testing.T) {
	t.Parallel()
	const id = "tenant/finance"
	ctx := t.Context()
	logger := logging.Testing()
	primary := newBackupTestStore(t)
	index, err := readstore.New(t.TempDir(), logger, readstore.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, index.Close()) })

	setTask := func(value string) {
		batch := index.NewBatch()
		require.NoError(t, index.WriteBackfillCursor(batch, []byte("task"), []byte(value)))
		require.NoError(t, batch.Commit())
	}
	snapshot := func() string {
		dir := filepath.Join(t.TempDir(), "seed")
		require.NoError(t, index.CreateCheckpoint(dir))

		return dir
	}

	storage, state := newCrashSafetyStorage(t)
	setTask("full")
	_, err = RunBackupWithReadIndex(ctx, logger, primary, storage, id, "one", snapshot())
	require.NoError(t, err)
	full, err := ReadManifest(ctx, storage, ManifestKey(id))
	require.NoError(t, err)
	require.NotNil(t, full.Checkpoint.ReadIndex)
	require.NotEmpty(t, full.Checkpoint.ReadIndex.Files)
	require.EqualValues(t, ReadIndexVersion, full.Checkpoint.ReadIndex.Version)

	// Add committed history before capturing the replacement checkpoint.
	batch := primary.OpenWriteSession()
	require.NoError(t, batch.SetProto(coldLogKey(1), createLedgerLog(1, "ledger", 1)))
	require.NoError(t, batch.Commit())

	// Fail publication after uploading the replacement files. The previous
	// checkpoint and its read index must still be usable.
	setTask("replacement")
	replacement := snapshot()
	state.putErrKeys = []string{ManifestKey(id)}
	_, err = RunBackupWithReadIndex(ctx, logger, primary, storage, id, "two", replacement)
	require.ErrorContains(t, err, "writing manifest")
	require.NotErrorIs(t, err, ErrReadIndexUnavailable)
	afterFailure, err := ReadManifest(ctx, storage, ManifestKey(id))
	require.NoError(t, err)
	require.Equal(t, full, afterFailure)
	old := t.TempDir()
	root, err := os.OpenRoot(old)
	require.NoError(t, err)
	var verifiedFiles, verifiedBytes atomic.Int64
	require.NoError(t, DownloadReadIndex(ctx, storage, id, afterFailure.Checkpoint, root, DownloadOptions{
		Parallelism: 2, FileVerified: func(size int64) { verifiedBytes.Add(size); verifiedFiles.Add(1) },
	}))
	var total int64
	for _, cf := range full.Checkpoint.ReadIndex.Files {
		total += cf.Size
	}
	require.EqualValues(t, len(full.Checkpoint.ReadIndex.Files), verifiedFiles.Load())
	require.Equal(t, total, verifiedBytes.Load())
	require.NoError(t, root.Close())
	restored, err := readstore.OpenReadOnly(old, logger)
	require.NoError(t, err)
	value, found := restored.ReadBackfillCursor([]byte("task"))
	require.True(t, found)
	require.Equal(t, "full", string(value))
	require.NoError(t, restored.Close())

	// A successful replacement drops all objects referenced only by the old
	// full, retaining even files shared by the primary and read databases.
	state.putErrKeys = nil
	_, err = RunBackupWithReadIndex(ctx, logger, primary, storage, id, "three", replacement)
	require.NoError(t, err)
	current, err := ReadManifest(ctx, storage, ManifestKey(id))
	require.NoError(t, err)
	require.NoError(t, ValidateCheckpointOnlyManifest(current))
	require.EqualValues(t, 1, current.Checkpoint.LastLogSequence)
	restoredPrimary := restoreAuditKeyCheckpoint(t, storage, current)
	rh, err := restoredPrimary.NewDirectReadHandle()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, rh.Close()) })
	log, err := query.ReadLastLog(rh)
	require.NoError(t, err)
	require.EqualValues(t, 1, log.GetSequence())
	wantKeys := checkpointKeySet(current)
	gotKeys, err := storage.ListFiles(ctx, CheckpointPrefix(id))
	require.NoError(t, err)
	require.Len(t, gotKeys, len(wantKeys))
	for _, key := range gotKeys {
		require.Contains(t, wantKeys, key)
	}
	var retired bool
	for _, cf := range full.Checkpoint.ReadIndex.Files {
		if _, live := wantKeys[cf.Key]; !live {
			retired = true
			_, err := storage.GetFile(ctx, cf.Key)
			require.ErrorIs(t, err, ErrFileNotFound)
		}
	}
	require.True(t, retired, "replacement must actually retire an old read checkpoint file")
}

func TestDownloadReadIndexRejectsInvalidInventory(t *testing.T) {
	t.Parallel()
	const id = "one"
	hash := strings.Repeat("a", 64)
	for _, tc := range []struct {
		name, filename, key, want string
	}{
		{"traversal", "../outside", "irrelevant", "invalid read index checkpoint filename"},
		{"absolute", "/outside", "irrelevant", "invalid read index checkpoint filename"},
		{"subdirectory", "index/file", "irrelevant", "invalid read index checkpoint filename"},
		{"ready marker", ".ready", "irrelevant", "invalid read index checkpoint filename"},
		{"other chain", "0001.sst", CheckpointFileKey("two", "0001.sst", hash), "invalid read index object"},
		{"wrong filename", "0001.sst", CheckpointFileKey(id, "0002.sst", hash), "invalid read index object"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root, err := os.OpenRoot(t.TempDir())
			require.NoError(t, err)
			defer func() { require.NoError(t, root.Close()) }()
			cp := &CheckpointManifest{ReadIndex: &ReadIndexManifest{Version: ReadIndexVersion, Files: map[string]CheckpointFile{tc.filename: {Key: tc.key}}}}
			cp.ReadIndex.InventorySHA256 = readIndexBinding(cp.Files, cp.ReadIndex.Files)
			require.ErrorContains(t, DownloadReadIndex(t.Context(), newInMemoryBackupStorage(), id, cp, root, DownloadOptions{Parallelism: 2}), tc.want)
		})
	}
}

func TestDownloadReadIndexRejectsCorruptFilesAndSymlinks(t *testing.T) {
	t.Parallel()
	const name = "000002.log"
	contents := []byte("abcd")
	cf := checkpointFileFor(contents)
	cp := &CheckpointManifest{ReadIndex: &ReadIndexManifest{Version: ReadIndexVersion, Files: map[string]CheckpointFile{name: cf}}}
	cp.ReadIndex.InventorySHA256 = readIndexBinding(cp.Files, cp.ReadIndex.Files)
	for _, tc := range []struct {
		name, data, want string
		symlink          bool
	}{
		{"size", "abc", "size mismatch", false},
		{"digest", "efgh", "sha256 mismatch", false},
		{"symlink", "abcd", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			storage := newInMemoryBackupStorage()
			require.NoError(t, storage.PutFile(ctx, cf.Key, strings.NewReader(tc.data), int64(len(tc.data))))
			dir := t.TempDir()
			outside := filepath.Join(t.TempDir(), "untouched")
			if tc.symlink {
				require.NoError(t, os.WriteFile(outside, []byte("safe"), 0o600))
				require.NoError(t, os.Symlink(outside, filepath.Join(dir, name)))
			}
			root, err := os.OpenRoot(dir)
			require.NoError(t, err)
			defer func() { require.NoError(t, root.Close()) }()
			var verified atomic.Int64
			err = DownloadReadIndex(ctx, storage, "bucket", cp, root, DownloadOptions{Parallelism: 1, FileVerified: func(int64) { verified.Add(1) }})
			require.Zero(t, verified.Load(), "a failed file must not advance job progress")
			if tc.symlink {
				require.ErrorIs(t, err, os.ErrExist)
				data, err := os.ReadFile(outside)
				require.NoError(t, err)
				require.Equal(t, "safe", string(data))
			} else {
				require.ErrorIs(t, err, ErrCheckpointFileCorrupted)
				require.ErrorContains(t, err, tc.want)
			}
		})
	}
}

// Exercise small restore budgets. Each store independently fits the file
// limit, even when both inventories together exceed it.
func TestReadIndexManifestRestoreBudget(t *testing.T) {
	t.Parallel()
	manifest := &Manifest{Checkpoint: &CheckpointManifest{
		Files:     map[string]CheckpointFile{"one": {}},
		ReadIndex: &ReadIndexManifest{Version: ReadIndexVersion, Files: map[string]CheckpointFile{"two": {}}},
	}}
	manifest.Checkpoint.ReadIndex.InventorySHA256 = readIndexBinding(manifest.Checkpoint.Files, manifest.Checkpoint.ReadIndex.Files)
	full, err := marshalManifest(manifest, 1, MaxRestoreManifestBytes)
	require.NoError(t, err)
	_, err = marshalManifest(manifest, 1, len(full))
	require.NoError(t, err)
	manifest.Checkpoint.Timestamp = "2026-12-01T10:00:00Z"
	_, err = marshalManifest(manifest, 1, len(full))
	require.ErrorContains(t, err, "encoded manifest")
	manifest.Checkpoint.Files["three"] = CheckpointFile{}
	_, err = marshalManifest(manifest, 1, MaxRestoreManifestBytes)
	require.ErrorContains(t, err, "2 primary and 1 read index")
	delete(manifest.Checkpoint.Files, "three")
	manifest.Checkpoint.ReadIndex.Files["four"] = CheckpointFile{}
	_, err = marshalManifest(manifest, 1, MaxRestoreManifestBytes)
	require.ErrorContains(t, err, "1 primary and 2 read index")
}

func TestFullRefusesReadIndexAheadOfItsPrimary(t *testing.T) {
	t.Parallel()
	const id = "finance"
	ctx := t.Context()
	primary := newBackupTestStore(t)
	storage, state := newCrashSafetyStorage(t)
	logger := logging.Testing()
	_, err := RunBackup(ctx, logger, primary, storage, id, "legacy")
	require.NoError(t, err)
	published, err := ReadManifest(ctx, storage, ManifestKey(id))
	require.NoError(t, err)
	require.Nil(t, published.Checkpoint.ReadIndex)
	index, err := readstore.New(t.TempDir(), logger, readstore.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, index.Close()) })
	batch := index.NewBatch()
	require.NoError(t, index.WriteProgress(batch, 2))
	require.NoError(t, batch.Commit())
	dir := filepath.Join(t.TempDir(), "seed")
	require.NoError(t, index.CreateCheckpoint(dir))

	state.resetOps()
	_, err = RunBackupWithReadIndex(ctx, logger, primary, storage, id, "ahead", dir)
	require.ErrorContains(t, err, "log cursor 2 exceeds full checkpoint head 0")
	require.ErrorIs(t, err, ErrReadIndexUnavailable)
	require.Empty(t, state.opsCopy(), "invalid pairing must fail before uploading or pruning any objects")
	after, err := ReadManifest(ctx, storage, ManifestKey(id))
	require.NoError(t, err)
	require.Equal(t, published, after)
}

// An older binary can read the primary inventory without understanding a
// newer read index schema.
func TestDecodeManifestIgnoresUnknownReadIndexSchema(t *testing.T) {
	t.Parallel()
	const manifestJSON = `{
 "formatVersion":2,
		"checkpoint": {
			"files": {"CURRENT": {"key": "primary", "size": 1}},
			"readIndex": {"version": 2, "files": [{"chunks": ["a", "b"]}], "layout": "sharded"}
		}
	}`
	manifest, err := DecodeManifest([]byte(manifestJSON))
	require.NoError(t, err)
	require.NoError(t, ValidateCheckpointOnlyManifest(manifest))
	require.Equal(t, CheckpointFile{Key: "primary", Size: 1}, manifest.Checkpoint.Files["CURRENT"])
	require.EqualValues(t, 2, manifest.Checkpoint.ReadIndex.Version)
	require.Nil(t, manifest.Checkpoint.ReadIndex.Files)

	storage := &versionedTestStorage{inMemoryBackupStorage: newInMemoryBackupStorage()}
	manifest.PublicationFence = "retry"
	require.NoError(t, WriteManifestIfVersion(t.Context(), storage, ManifestKey("bucket"), manifest, ""))
	fenced, _, err := ReadManifestVersioned(t.Context(), storage, ManifestKey("bucket"))
	require.NoError(t, err)
	require.Equal(t, "retry", fenced.PublicationFence)
	require.JSONEq(t, `{"version":2,"files":[{"chunks":["a","b"]}],"layout":"sharded"}`, string(fenced.Checkpoint.ReadIndex.unknown))

	var invalid ReadIndexManifest
	require.Error(t, json.Unmarshal([]byte(`{"version":1,"files":["bad"]}`), &invalid), "malformed known schemas must still fail closed")
}

func TestCheckpointNamesRejectsOverBudgetBeforeHashing(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	for _, name := range []string{"MANIFEST-000001", "000002.sst"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), nil, 0o600))
	}
	names, err := checkpointNames(t.Context(), dir, true, 2)
	require.NoError(t, err)
	require.Len(t, names, 2)
	_, err = checkpointNames(t.Context(), dir, true, 1)
	require.ErrorContains(t, err, "exceeds restore limit of 1 files per store")
}

func TestPreparedBackupChecksReadIndexBeforeIntent(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const bucket = "paired"
	storage := &versionedTestStorage{inMemoryBackupStorage: newInMemoryBackupStorage()}
	primary := newBackupTestStore(t)
	index, err := readstore.New(t.TempDir(), logging.Testing(), readstore.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, index.Close()) })
	batch := index.NewBatch()
	require.NoError(t, index.WriteBackfillCursor(batch, []byte("task"), []byte("unique")))
	require.NoError(t, batch.Commit())
	path, release, err := index.CaptureBackupCheckpoint()
	require.NoError(t, err)
	defer release()
	manifest, result, err := PrepareBackupWithReadIndex(ctx, logging.Testing(), primary, storage, bucket, "prepared", "", nil, path)
	require.NoError(t, err)
	cp := manifest.Checkpoint
	require.NotNil(t, cp.ReadIndex)
	require.Equal(t, len(cp.Files)+len(cp.ReadIndex.Files), result.TotalFiles)
	require.Equal(t, len(checkpointKeySet(manifest)), result.FilesUploaded)
	require.NoError(t, ValidatePreparedBackup(ctx, storage, bucket, nil, manifest, 7))
	_, err = storage.GetFile(ctx, ManifestKey(bucket))
	require.ErrorIs(t, err, ErrFileNotFound)

	digest := cp.ReadIndex.InventorySHA256
	cp.ReadIndex.InventorySHA256 = "wrong"
	require.ErrorIs(t, ValidatePreparedBackup(ctx, storage, bucket, nil, manifest, 7), ErrCheckpointFileCorrupted)
	require.ErrorIs(t, WriteManifestIfVersion(ctx, storage, ManifestKey(bucket), manifest, ""), ErrCheckpointFileCorrupted)
	cp.ReadIndex.InventorySHA256 = digest

	for name, file := range cp.ReadIndex.Files {
		if strings.HasSuffix(name, ".sst") && cp.Files[name].Key != file.Key {
			require.NoError(t, storage.DeleteFile(ctx, file.Key))
			err = ValidatePreparedBackup(ctx, storage, bucket, nil, manifest, 7)
			require.ErrorContains(t, err, file.Key)
			require.ErrorContains(t, err, "is missing")

			return
		}
	}
	t.Fatal("expected an SST unique to the read index")
}

func TestDecodeManifestForRestoreExplicitRebuild(t *testing.T) {
	t.Parallel()
	const prefix = `{"formatVersion":2,"checkpoint":{"lastAppliedIndex":123,"files":{"CURRENT":{"key":"primary","size":1}},"readIndex":`
	for _, seed := range []string{`{}`, `null`, `{"version":null}`, `{"version":0}`, `{"version":1,"files":["bad"]}`} {
		data := []byte(prefix + seed + "}}")
		_, err := DecodeManifest(data)
		require.ErrorContains(t, err, "decoding manifest read index")
		m, err := DecodeManifestForRestore(data, true)
		require.NoError(t, err)
		require.NoError(t, ValidateCheckpointOnlyManifest(m))
		require.Nil(t, m.Checkpoint.ReadIndex)
		require.EqualValues(t, 123, m.Checkpoint.LastAppliedIndex)
		require.Equal(t, CheckpointFile{Key: "primary", Size: 1}, m.Checkpoint.Files["CURRENT"])
	}
	for _, data := range []string{
		`{"formatVersion":1,"checkpoint":{}}`,
		`{"formatVersion":2,"checkpoint":{"unknown":true}}`,
		`{"formatVersion":2,"checkpoint":{"files":["bad"]}}`,
		`{"formatVersion":2,"checkpoint":{}}{}`,
	} {
		_, err := DecodeManifestForRestore([]byte(data), true)
		require.Error(t, err)
	}
}

func TestPrepareBackupInvalidIndexInventoryAllowsPrimaryRetry(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	logger := logging.Testing()
	primary := newBackupTestStore(t)
	index, err := readstore.New(t.TempDir(), logger, readstore.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, index.Close()) })
	dir := filepath.Join(t.TempDir(), "index")
	require.NoError(t, index.CreateCheckpoint(dir))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "bad name"), nil, 0o600))
	storage, state := newCrashSafetyStorage(t)
	_, _, err = PrepareBackupWithReadIndex(ctx, logger, primary, storage, "bucket", "job", "", nil, dir)
	require.ErrorContains(t, err, "invalid checkpoint file")
	require.ErrorIs(t, err, ErrReadIndexUnavailable)
	_, exists := primary.TemporaryCheckpointPath("job")
	require.False(t, exists)
	manifest, _, err := PrepareBackup(ctx, logger, primary, storage, "bucket", "job", "", nil)
	require.NoError(t, err)
	require.Nil(t, manifest.Checkpoint.ReadIndex)
	require.NotEmpty(t, manifest.Checkpoint.Files)
	_, err = ReadManifest(ctx, state.inner, ManifestKey("bucket"))
	require.ErrorIs(t, err, ErrFileNotFound)
}

func TestIndexUploadClassifiesOnlyLocalFailures(t *testing.T) {
	t.Parallel()
	storage, state := newCrashSafetyStorage(t)
	dir := t.TempDir()
	upload := func(index bool) error { return uploadFile(t.Context(), storage, dir, "key", "file", index) }
	require.ErrorIs(t, upload(true), ErrReadIndexUnavailable)
	primaryErr := upload(false)
	require.ErrorIs(t, primaryErr, os.ErrNotExist)
	require.NotErrorIs(t, primaryErr, ErrReadIndexUnavailable)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "file"), []byte("data"), 0o600))
	state.putErrKeys = []string{"key"}
	err := upload(true)
	require.ErrorContains(t, err, "injected put failure")
	require.NotErrorIs(t, err, ErrReadIndexUnavailable)
	require.NotErrorIs(t, localCheckpointError(true, context.Canceled), ErrReadIndexUnavailable)
	mixed := withPrimaryCleanup(ErrReadIndexUnavailable, primaryErr)
	require.ErrorIs(t, mixed, primaryErr)
	require.NotErrorIs(t, mixed, ErrReadIndexUnavailable)
}

func TestIndexUploadReadErrorWithStorageFailureIsFatal(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "file")
	require.NoError(t, os.WriteFile(path, []byte("data"), 0o600))
	storage := NewMockStorage(gomock.NewController(t))
	readErr := fmt.Errorf("upload body: %w", &os.PathError{Op: "read", Path: path, Err: os.ErrPermission})
	remoteErr := errors.New("storage failed")
	storage.EXPECT().PutFile(gomock.Any(), "key", gomock.Any(), int64(4)).Return(readErr)
	storage.EXPECT().PutFile(gomock.Any(), "key", gomock.Any(), int64(4)).Return(errors.Join(readErr, remoteErr))
	upload := func() error { return uploadFile(t.Context(), storage, dir, "key", "file", true) }
	require.ErrorIs(t, upload(), ErrReadIndexUnavailable)
	err := upload()
	require.ErrorIs(t, err, remoteErr)
	require.NotErrorIs(t, err, ErrReadIndexUnavailable)
}

func TestPreparedManifestBudget(t *testing.T) {
	t.Parallel()
	cp := &CheckpointManifest{
		Files:     map[string]CheckpointFile{"primary": {}},
		ReadIndex: &ReadIndexManifest{Version: ReadIndexVersion, Files: map[string]CheckpointFile{"index": {Key: strings.Repeat("x", 1024)}}},
	}
	cp.ReadIndex.InventorySHA256 = readIndexBinding(cp.Files, cp.ReadIndex.Files)
	manifest := Manifest{Checkpoint: cp}
	require.NoError(t, checkPreparedManifestBudget(manifest, 1, MaxRestoreManifestBytes))
	require.ErrorContains(t, checkPreparedManifestBudget(manifest, 1, 1024), "encoded manifest")
	cp.ReadIndex = nil
	require.NoError(t, checkPreparedManifestBudget(manifest, 1, 1024))
	require.ErrorContains(t, checkPreparedManifestBudget(manifest, 1, 1), "encoded manifest")
	require.ErrorContains(t, checkPreparedManifestBudget(manifest, 0, 1024), "primary checkpoint exceeds")
}
