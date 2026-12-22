package restoreseed

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestValidateLocationProtectsReadIndexChild(t *testing.T) {
	t.Parallel()
	data, index := t.TempDir(), t.TempDir()
	target := filepath.Join(index, "readindex")
	require.NoError(t, ValidateLocation(data, index, "", filepath.Join(index, "sibling")))
	for _, protected := range []string{target, filepath.Join(target, "wal"), filepath.Join(index, "READINDEX", "wal")} {
		require.ErrorContains(t, ValidateLocation(data, index, protected), "overlaps storage directory")
	}
	require.ErrorContains(t, ValidateLocation(filepath.Join(target, "data"), index), "overlaps reserved")
	require.NoDirExists(t, target)
}

func TestValidateLocationRejectsReadIndexChildAliases(t *testing.T) {
	t.Parallel()
	data, index, volume := t.TempDir(), t.TempDir(), t.TempDir()
	target := filepath.Join(index, "readindex")
	require.NoError(t, os.Symlink(volume, target))
	require.ErrorContains(t, ValidateLocation(data, index, filepath.Join(volume, "wal")), "overlaps storage directory")
	require.NoError(t, os.Symlink(volume, filepath.Join(data, "live")))
	require.ErrorContains(t, ValidateLocation(data, index), "overlaps reserved live directory")
}
