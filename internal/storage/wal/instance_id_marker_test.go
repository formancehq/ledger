package wal

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGenerateInstanceID_Length(t *testing.T) {
	t.Parallel()

	id, err := GenerateInstanceID()
	require.NoError(t, err)
	require.Len(t, id, InstanceIDLen)
}

func TestGenerateInstanceID_Uniqueness(t *testing.T) {
	t.Parallel()

	a, err := GenerateInstanceID()
	require.NoError(t, err)

	b, err := GenerateInstanceID()
	require.NoError(t, err)

	require.NotEqual(t, a, b, "two consecutive GenerateInstanceID calls must not produce the same value")
}

func TestWriteAndReadInstanceID_Roundtrip(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	id, err := GenerateInstanceID()
	require.NoError(t, err)

	require.NoError(t, WriteInstanceID(dir, id))

	got, err := ReadInstanceID(dir)
	require.NoError(t, err)
	require.Equal(t, id, got)
}

func TestReadInstanceID_AbsentReturnsNilNoError(t *testing.T) {
	t.Parallel()

	got, err := ReadInstanceID(t.TempDir())
	require.NoError(t, err)
	require.Nil(t, got, "absent marker must be signalled as (nil, nil) so callers can decide legacy behaviour")
}

func TestReadInstanceID_WrongLengthIsFatal(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, InstanceIDMarkerFile), []byte("too-short"), 0o600))

	_, err := ReadInstanceID(dir)
	require.Error(t, err, "a corrupt marker (wrong length) must surface as an error, never silently truncate")
}

// TestWriteInstanceID_RefusesOverwrite pins the immutability guarantee: once
// a peer has an instance id, it never changes for the lifetime of the WAL.
// Overwriting would defeat the discrimination property EN-1045 relies on.
func TestWriteInstanceID_RefusesOverwrite(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	first, err := GenerateInstanceID()
	require.NoError(t, err)
	require.NoError(t, WriteInstanceID(dir, first))

	second, err := GenerateInstanceID()
	require.NoError(t, err)
	require.Error(t, WriteInstanceID(dir, second), "WriteInstanceID must refuse to overwrite an existing marker")

	got, err := ReadInstanceID(dir)
	require.NoError(t, err)
	require.Equal(t, first, got, "the original marker must survive the failed overwrite")
}

func TestEnsureInstanceID_GeneratesOnFirstCall(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()

	id, err := EnsureInstanceID(dir)
	require.NoError(t, err)
	require.Len(t, id, InstanceIDLen)

	// Second call in the same directory must return the same value.
	again, err := EnsureInstanceID(dir)
	require.NoError(t, err)
	require.Equal(t, id, again, "EnsureInstanceID must be idempotent per WAL directory")
}

func TestEnsureInstanceID_CreatesMissingDirectory(t *testing.T) {
	t.Parallel()

	base := t.TempDir()
	nested := filepath.Join(base, "nested", "wal-dir")

	id, err := EnsureInstanceID(nested)
	require.NoError(t, err)
	require.Len(t, id, InstanceIDLen)

	// Marker exists on disk.
	got, err := ReadInstanceID(nested)
	require.NoError(t, err)
	require.Equal(t, id, got)
}

func TestEnsureInstanceID_RejectsMissingMarkerForExistingWAL(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		create func(t *testing.T, dir string)
	}{
		{
			name: "cluster joined marker",
			create: func(t *testing.T, dir string) {
				t.Helper()
				require.NoError(t, MarkClusterJoined(dir))
			},
		},
		{
			name: "WAL creation marker",
			create: func(t *testing.T, dir string) {
				t.Helper()
				require.NoError(t, os.WriteFile(filepath.Join(dir, walCreationCompletedFile), nil, 0o600))
			},
		},
		{
			name: "etcd WAL directory",
			create: func(t *testing.T, dir string) {
				t.Helper()
				require.NoError(t, os.Mkdir(filepath.Join(dir, etcdWalDir), 0o700))
			},
		},
		{
			name: "snapshot directory",
			create: func(t *testing.T, dir string) {
				t.Helper()
				require.NoError(t, os.Mkdir(filepath.Join(dir, legacySnapshotDir), 0o700))
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			tt.create(t, dir)

			_, err := EnsureInstanceID(dir)
			require.ErrorContains(t, err, "refusing to generate a new identity")

			_, statErr := os.Stat(filepath.Join(dir, InstanceIDMarkerFile))
			require.ErrorIs(t, statErr, os.ErrNotExist, "failure must not leave a replacement identity marker")
		})
	}
}

func TestWriteInstanceID_RejectsWrongLength(t *testing.T) {
	t.Parallel()

	require.Error(t, WriteInstanceID(t.TempDir(), []byte("short")))
	require.Error(t, WriteInstanceID(t.TempDir(), make([]byte, InstanceIDLen+1)))
}

func TestEnsureInstanceIDFailsClosedWhenWALArtifactCannotBeInspected(t *testing.T) {
	t.Parallel()

	for _, artifact := range []string{ClusterJoinedMarkerFile, walCreationCompletedFile, etcdWalDir, legacySnapshotDir} {
		t.Run(artifact, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			// A symlink loop gives a deterministic Stat failure on Linux and
			// macOS, including when tests run with elevated filesystem access.
			artifactPath := filepath.Join(dir, artifact)
			require.NoError(t, os.Symlink(artifact, artifactPath))

			identity, err := EnsureInstanceID(dir)
			require.Nil(t, identity)
			require.ErrorContains(t, err, "checking WAL identity artifact")
			var pathErr *os.PathError
			require.ErrorAs(t, err, &pathErr)
			require.Equal(t, artifactPath, pathErr.Path)
			_, err = os.Stat(filepath.Join(dir, InstanceIDMarkerFile))
			require.ErrorIs(t, err, os.ErrNotExist, "an inspection failure must never rotate consensus identity")
		})
	}
}
