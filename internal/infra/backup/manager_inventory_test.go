package backup

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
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
	files, reused, err := listCheckpointFilesWithInventory("new-destination", dir, known)
	require.NoError(t, err)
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
	bytesHashed, err := rehashMissingCachedFiles("bucket", dir, files, cached, map[string]struct{}{})
	require.NoError(t, err)
	require.Equal(t, int64(3), bytesHashed)
	require.Empty(t, cached)
	newSum := sha256.Sum256([]byte("new"))
	require.Equal(t, CheckpointFileKey("bucket", name, hex.EncodeToString(newSum[:])), files[name].Key)
}
