package diskusage

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCollectBreakdownCountsAllocatedInodesOnce(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "live"), 0o700))
	require.NoError(t, os.MkdirAll(filepath.Join(root, "checkpoints", "1"), 0o700))
	require.NoError(t, os.MkdirAll(filepath.Join(root, "tmp", "backup-1"), 0o700))
	baseline := CollectBreakdown(context.Background(), root, "", 1)
	require.True(t, baseline.Complete, baseline.Errors)
	data := make([]byte, 8192)
	require.NoError(t, os.WriteFile(filepath.Join(root, "live", "000001.sst"), data, 0o600))
	require.NoError(t, os.Link(filepath.Join(root, "live", "000001.sst"), filepath.Join(root, "checkpoints", "1", "000001.sst")))
	require.NoError(t, os.WriteFile(filepath.Join(root, "tmp", "backup-1", "part"), data, 0o600))

	got := CollectBreakdown(context.Background(), root, "", 1)
	require.True(t, got.Complete, got.Errors)
	require.Positive(t, got.ScannedAllocatedBytes)
	require.Equal(t, got.ScannedAllocatedBytes, got.SumCategories())
	require.Equal(t, baseline.CategoryBytes("primaryCheckpoints"), got.CategoryBytes("primaryCheckpoints"))
	require.Positive(t, got.CategoryBytes("primarySst"))
	require.Positive(t, got.CategoryBytes("temporary"))
	require.Equal(t, uint64(1), got.SharedInodes)
}

func TestCollectBreakdownMissingOptionalDirectories(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(root, "query-checkpoints"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(root, "unclassified"), make([]byte, 4096), 0o600))
	got := CollectBreakdown(context.Background(), root, "", 7)
	require.True(t, got.Complete, got.Errors)
	require.Equal(t, uint64(7), got.NodeID)
	require.Zero(t, got.CategoryBytes("primarySst"))
	require.Positive(t, got.CategoryBytes("other"))
	require.Equal(t, got.ScannedAllocatedBytes, got.SumCategories())
}

func TestCollectBreakdownMissingRootIsIncomplete(t *testing.T) {
	t.Parallel()
	got := CollectBreakdown(context.Background(), filepath.Join(t.TempDir(), "missing"), "", 1)
	require.False(t, got.Complete)
	require.NotEmpty(t, got.Errors)
	require.Zero(t, got.ScannedAllocatedBytes)
}

func TestCollectBreakdownClassifiesTransientDirectories(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	for _, dir := range []string{"tmp/follower-sync-1", "tmp/backup-1", "incoming-checkpoint", "restore-staging", "live.staging"} {
		path := filepath.Join(root, dir)
		require.NoError(t, os.MkdirAll(path, 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(path, "part"), make([]byte, 4096), 0o600))
	}
	got := CollectBreakdown(context.Background(), root, "", 1)
	require.True(t, got.Complete, got.Errors)
	require.Positive(t, got.CategoryBytes("temporary"))
	require.Equal(t, got.ScannedAllocatedBytes, got.CategoryBytes("temporary")+got.CategoryBytes("other"))
}

func TestCollectBreakdownReportsExternalReadIndex(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	external := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(root, "read-indexes"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(root, "read-indexes", "stale"), make([]byte, 4096), 0o600))
	got := CollectBreakdown(context.Background(), root, external, 1)
	require.True(t, got.Complete, got.Errors)
	require.True(t, got.ReadIndexOutsideDataDir)
	require.Zero(t, got.CategoryBytes("secondaryReadIndex"))
	require.Positive(t, got.CategoryBytes("other"))
}

func TestCollectBreakdownReportsSymlinkedExternalReadIndex(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	external := t.TempDir()
	link := filepath.Join(root, "read-indexes")
	require.NoError(t, os.Symlink(external, link))
	got := CollectBreakdown(context.Background(), root, link, 1)
	require.True(t, got.Complete, got.Errors)
	require.True(t, got.ReadIndexOutsideDataDir)
	require.Zero(t, got.CategoryBytes("secondaryReadIndex"))
}

func TestCollectBreakdownEntryLimitMarksPartialResult(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	for _, name := range []string{"a", "b", "c"} {
		require.NoError(t, os.WriteFile(filepath.Join(root, name), make([]byte, 4096), 0o600))
	}
	got := collectBreakdown(context.Background(), root, "", 1, 2)
	require.False(t, got.Complete)
	require.Contains(t, strings.Join(got.Errors, " "), "scan exceeded 2 entries")
}

func TestCollectBreakdownLargeSingleDirectoryStopsAtEntryLimit(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	for i := range 300 {
		require.NoError(t, os.WriteFile(filepath.Join(root, fmt.Sprintf("file-%03d", i)), nil, 0o600))
	}
	got := collectBreakdown(context.Background(), root, "", 1, 257)
	require.False(t, got.Complete)
	require.Contains(t, strings.Join(got.Errors, " "), "scan exceeded 257 entries")
	require.Len(t, got.Errors, 1)
}

func TestCollectBreakdownReservesBudgetForOtherComponents(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	for _, dir := range []string{"live", "checkpoints", "query-checkpoints", "tmp"} {
		require.NoError(t, os.Mkdir(filepath.Join(root, dir), 0o700))
	}
	for i := range 40 {
		require.NoError(t, os.WriteFile(filepath.Join(root, "live", fmt.Sprintf("%03d.sst", i)), make([]byte, 4096), 0o600))
	}
	for _, dir := range []string{"checkpoints", "query-checkpoints", "tmp"} {
		require.NoError(t, os.WriteFile(filepath.Join(root, dir, "part"), make([]byte, 4096), 0o600))
	}
	got := collectBreakdown(context.Background(), root, "", 1, 25)
	require.False(t, got.Complete)
	require.Positive(t, got.CategoryBytes("primarySst"))
	require.Positive(t, got.CategoryBytes("primaryCheckpoints"))
	require.Positive(t, got.CategoryBytes("queryCheckpoints"))
	require.Positive(t, got.CategoryBytes("temporary"))
	require.Equal(t, got.ScannedAllocatedBytes, got.SumCategories())
}

func TestCollectBreakdownBoundsMetadataAttemptsAcrossPasses(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(root, "live"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(root, "live", "one.sst"), []byte("data"), 0o600))
	got := collectBreakdown(context.Background(), root, "", 1, 5)
	require.False(t, got.Complete)
	require.Contains(t, strings.Join(got.Errors, " "), "scan exceeded 5 entries")
	require.LessOrEqual(t, len(got.Errors), maxBreakdownErrors+1)
}
