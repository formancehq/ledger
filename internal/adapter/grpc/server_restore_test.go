package grpc

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/restorepb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestFinalizeRestoreRequiresSuccessfulValidation(t *testing.T) {
	t.Parallel()

	server := NewRestoreServiceServer(t.TempDir(), "test-cluster", 1, noopLogger{})
	store, err := dal.OpenDirect(server.stagingDir(), noopLogger{})
	require.NoError(t, err)
	server.mu.Lock()
	server.stagingStore = store
	server.downloaded = true
	server.mu.Unlock()
	t.Cleanup(server.Shutdown)

	_, err = server.FinalizeRestore(context.Background(), &restorepb.FinalizeRestoreRequest{})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Contains(t, status.Convert(err).Message(), "has not passed validation")
}

func TestValidateRestoreStreamsIncarnationMismatch(t *testing.T) {
	server := NewRestoreServiceServer(t.TempDir(), "target-cluster", 1, noopLogger{})
	store, err := dal.OpenDirect(server.stagingDir(), noopLogger{})
	require.NoError(t, err)
	server.mu.Lock()
	server.stagingStore = store
	server.downloaded = true
	server.mu.Unlock()
	t.Cleanup(server.Shutdown)

	batch := store.OpenWriteSession()
	require.NoError(t, batch.SetProto([]byte{dal.ZoneClusterPersistent, dal.SubGlobPersistedConfig}, &commonpb.PersistedConfig{ClusterId: "source-cluster"}))
	require.NoError(t, batch.SetBytes([]byte{dal.ZoneGlobal, dal.SubGlobAuditKey}, []byte("01234567890123456789012345678901")))
	require.NoError(t, batch.SetProto([]byte{dal.ZoneGlobal, dal.SubGlobClusterPolicy}, &commonpb.ClusterPolicy{
		CapabilityActivations: []*commonpb.CapabilityActivation{{Id: uint32(capabilities.AccountIncarnationWritesV1), Active: true}, {Id: uint32(capabilities.AccountIncarnationHistoryCompleteV1), Active: true}},
	}))
	require.NoError(t, batch.SetBytes([]byte{dal.ZoneGlobal, dal.SubGlobAccountIncarnationMigration}, []byte{1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}))
	_, err = attributes.New().AccountIncarnation.Set(batch, (domain.AccountKey{LedgerName: "ledger", Account: "orphan"}).Bytes(), &commonpb.AccountIncarnation{})
	require.NoError(t, err)
	require.NoError(t, batch.Commit())

	stream := NewMockServerStreamingServer[restorepb.ValidateRestoreEvent](gomock.NewController(t))
	stream.EXPECT().Context().Return(context.Background()).AnyTimes()
	var messages []string
	stream.EXPECT().Send(gomock.Any()).DoAndReturn(func(event *restorepb.ValidateRestoreEvent) error {
		if event.GetError() != nil {
			messages = append(messages, event.GetError().GetMessage())
		}

		return nil
	}).AnyTimes()
	require.NoError(t, server.ValidateRestore(&restorepb.ValidateRestoreRequest{}, stream))
	require.Len(t, messages, 1)
	require.Contains(t, messages[0], "account incarnation projection differs from audited history")
	require.False(t, server.validated)
}

func TestCloseStagingStorePreservesInFlightState(t *testing.T) {
	t.Parallel()

	server := NewRestoreServiceServer(t.TempDir(), "test-cluster", 1, noopLogger{})
	store, err := dal.OpenDirect(server.stagingDir(), noopLogger{})
	require.NoError(t, err)
	server.stagingStore = store
	server.validating = true
	server.validated = true
	server.finalizing = true

	server.closeStagingStore()

	require.True(t, server.validating)
	require.False(t, server.validated)
	require.True(t, server.finalizing)
}

func TestInvalidCallerAttributionPreventsRestoreFinalization(t *testing.T) {
	t.Parallel()

	const clusterID = "source-cluster"
	const auditKey = "01234567890123456789012345678901"
	server := NewRestoreServiceServer(t.TempDir(), "target-cluster", 1, noopLogger{})
	store, err := dal.OpenDirect(server.stagingDir(), noopLogger{})
	require.NoError(t, err)
	server.mu.Lock()
	server.stagingStore = store
	server.downloaded = true
	server.mu.Unlock()
	t.Cleanup(server.Shutdown)

	configBytes, err := proto.Marshal(&commonpb.PersistedConfig{ClusterId: clusterID})
	require.NoError(t, err)
	entry := &auditpb.AuditEntry{
		Sequence:       1,
		Timestamp:      &commonpb.Timestamp{Data: 1},
		ProposalId:     1,
		HashVersion:    uint32(commonpb.HashAlgorithm_HASH_ALGORITHM_BLAKE3),
		CallerSnapshot: &commonpb.CallerSnapshot{},
		Outcome: &auditpb.AuditEntry_Failure{Failure: &auditpb.AuditFailure{

			Details: commonpb.MustFailureDetails("TARGET_REQUIRED", nil),
		}},
	}
	header, err := state.BuildHashedHeaderPayload(entry)
	require.NoError(t, err)
	_, entry.Hash = processing.NewHashGenerator(commonpb.HashAlgorithm_HASH_ALGORITHM_BLAKE3, auditKey).
		Compute(nil, nil, [][]byte{header})

	batch := store.OpenWriteSession()
	require.NoError(t, batch.SetBytes([]byte{dal.ZoneClusterPersistent, dal.SubGlobPersistedConfig}, configBytes))
	require.NoError(t, batch.SetBytes([]byte{dal.ZoneGlobal, dal.SubGlobAuditKey}, []byte(auditKey)))
	require.NoError(t, state.AppendLogs(batch, []*commonpb.Log{{Sequence: 1}}))
	batch.KeyBuilder.PutZonePrefix(dal.ZoneHistory, dal.SubHistoryAudit).PutUint64(entry.GetSequence())
	require.NoError(t, batch.SetProto(batch.KeyBuilder.Consume(), entry))
	require.NoError(t, batch.Commit())

	stream := NewMockServerStreamingServer[restorepb.ValidateRestoreEvent](gomock.NewController(t))
	stream.EXPECT().Context().Return(context.Background()).AnyTimes()
	var validationMessages []string
	stream.EXPECT().Send(gomock.Any()).DoAndReturn(func(event *restorepb.ValidateRestoreEvent) error {
		if event.GetError() != nil {
			validationMessages = append(validationMessages, event.GetError().GetMessage())
		}

		return nil
	}).AnyTimes()
	require.NoError(t, server.ValidateRestore(&restorepb.ValidateRestoreRequest{}, stream))
	require.Contains(t, strings.Join(validationMessages, "\n"), "invalid caller attribution")

	server.mu.Lock()
	validated := server.validated
	server.mu.Unlock()
	require.False(t, validated)
	_, err = server.FinalizeRestore(context.Background(), &restorepb.FinalizeRestoreRequest{})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
}

func TestCanceledValidationPreventsRestoreFinalization(t *testing.T) {
	t.Parallel()

	server := NewRestoreServiceServer(t.TempDir(), "target-cluster", 1, noopLogger{})
	store, err := dal.OpenDirect(server.stagingDir(), noopLogger{})
	require.NoError(t, err)
	server.mu.Lock()
	server.stagingStore = store
	server.downloaded = true
	server.mu.Unlock()
	t.Cleanup(server.Shutdown)

	configBytes, err := proto.Marshal(&commonpb.PersistedConfig{ClusterId: "source-cluster"})
	require.NoError(t, err)
	batch := store.OpenWriteSession()
	require.NoError(t, batch.SetBytes([]byte{dal.ZoneClusterPersistent, dal.SubGlobPersistedConfig}, configBytes))
	require.NoError(t, batch.Commit())

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	stream := NewMockServerStreamingServer[restorepb.ValidateRestoreEvent](gomock.NewController(t))
	stream.EXPECT().Context().Return(ctx).AnyTimes()
	stream.EXPECT().Send(gomock.Any()).Return(nil).AnyTimes()
	require.ErrorIs(t, server.ValidateRestore(&restorepb.ValidateRestoreRequest{}, stream), context.Canceled)

	server.mu.Lock()
	validated := server.validated
	server.mu.Unlock()
	require.False(t, validated)
	_, err = server.FinalizeRestore(context.Background(), &restorepb.FinalizeRestoreRequest{})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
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
