package grpc

import (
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
