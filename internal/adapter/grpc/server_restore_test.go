package grpc

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/internal/proto/restorepb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestFinalizeRestoreRequiresDownloadedBackup(t *testing.T) {
	t.Parallel()
	server := NewRestoreServiceServer(t.TempDir(), "test-cluster", 1, noopLogger{})
	_, err := server.FinalizeRestore(t.Context(), &restorepb.FinalizeRestoreRequest{})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Contains(t, status.Convert(err).Message(), "no backup downloaded")
}

func TestCloseStagingStorePreservesFinalizationClaim(t *testing.T) {
	t.Parallel()

	server := NewRestoreServiceServer(t.TempDir(), "test-cluster", 1, noopLogger{})
	store, err := dal.OpenDirect(server.stagingDir(), noopLogger{})
	require.NoError(t, err)
	server.stagingStore = store
	server.finalizing = true

	server.closeStagingStore()

	require.Nil(t, server.stagingStore)
	require.True(t, server.finalizing)
}

func TestValidateRestoreUnavailable(t *testing.T) {
	t.Parallel()

	server := NewRestoreServiceServer(t.TempDir(), "target-cluster", 1, noopLogger{})
	err := server.ValidateRestore(&restorepb.ValidateRestoreRequest{}, nil)
	require.Equal(t, codes.Unimplemented, status.Code(err))
}

func TestSafeStagingName_Valid(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		in   string
	}{
		{"plain filename", "000123.sst"},
		{"nested forward-slash path", "subdir/000123.sst"},
		{"deep nesting", "a/b/c/d/file.sst"},
		{"dot-prefixed file", ".hidden"},
		{"double dot in middle (not traversal)", "a..b/c.sst"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got, err := safeStagingName(tc.in)
			require.NoError(t, err)
			require.Equal(t, filepath.FromSlash(tc.in), got)
		})
	}
}

func TestSafeStagingName_Rejected(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name       string
		in         string
		wantSubstr string
	}{
		{"empty", "", "empty filename"},
		{"staging root", ".", "names the staging directory itself"},
		{"single dot-dot", "..", "escapes"},
		{"parent traversal", "../etc/passwd", "escapes"},
		{"deep traversal", "a/../../etc/passwd", "escapes"},
		{"unix absolute path", "/etc/passwd", "absolute path"},
		{"absolute via leading slash + traversal", "/../etc/passwd", "absolute path"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			_, err := safeStagingName(tc.in)
			require.Error(t, err, "expected rejection for %q", tc.in)
			require.Contains(t, err.Error(), tc.wantSubstr,
				"error %q should mention %q", err.Error(), tc.wantSubstr)
		})
	}
}
