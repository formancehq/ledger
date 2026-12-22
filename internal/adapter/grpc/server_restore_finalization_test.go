package grpc

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"
	ggrpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/formancehq/ledger/v3/internal/domain/crypto/keystore"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/node"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/restorepb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func stagedFinalizationServer(t *testing.T, options ...RestoreServiceOption) *RestoreServiceServerImpl {
	t.Helper()

	server := NewRestoreServiceServer(t.TempDir(), "target-cluster", 1, noopLogger{}, options...)
	store, err := dal.OpenDirect(server.stagingDir(), noopLogger{})
	require.NoError(t, err)
	batch := store.OpenWriteSession()
	require.NoError(t, state.SaveLedger(batch, "restored-ledger", &commonpb.LedgerInfo{Name: "restored-ledger"}))
	require.NoError(t, batch.SetProto([]byte{dal.ZoneClusterPersistent, dal.SubGlobPersistedConfig},
		&commonpb.PersistedConfig{ClusterId: "source-cluster", StorageSchemaVersion: dal.CurrentStorageSchemaVersion}))
	require.NoError(t, batch.Commit())
	server.stagingStore = store
	server.downloaded = true
	t.Cleanup(server.Shutdown)

	return server
}

func requirePublishedRestore(t *testing.T, server *RestoreServiceServerImpl) {
	t.Helper()

	marker, err := node.ReadRestoredMarker(server.dataDir)
	require.NoError(t, err)
	require.NotNil(t, marker)
	require.EqualValues(t, 1, marker.LastAppliedIndex)
	require.EqualValues(t, dal.CurrentStorageSchemaVersion, marker.StorageSchemaVersion)
	found, err := dal.RestoreSeedExists(server.dataDir)
	require.NoError(t, err)
	require.True(t, found, "normal startup must discover the published checkpoint")

	checkpoint := filepath.Join(server.dataDir, "checkpoints", "0")
	store, err := dal.OpenDirect(checkpoint, noopLogger{})
	require.NoError(t, err, "published checkpoint must reopen after the staging handle closes")
	info, err := query.GetLedgerByName(t.Context(), store, "restored-ledger")
	require.NoError(t, err)
	require.Equal(t, "restored-ledger", info.GetName())
	require.NoError(t, store.Close())
}

func restoreClient(t *testing.T, impl *RestoreServiceServerImpl) restorepb.RestoreServiceClient {
	t.Helper()

	listener := bufconn.Listen(1 << 20)
	grpcServer := ggrpc.NewServer()
	RegisterRestoreService(grpcServer, impl)
	go func() { _ = grpcServer.Serve(listener) }()
	t.Cleanup(grpcServer.Stop)

	conn, err := ggrpc.NewClient("passthrough:///restore-finalization",
		ggrpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}),
		ggrpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	return restorepb.NewRestoreServiceClient(conn)
}

func TestFinalizeRestoreWithoutPersistedConfigRejectsBeforePreparation(t *testing.T) {
	t.Parallel()
	server := NewRestoreServiceServer(t.TempDir(), "target-cluster", 1, noopLogger{})
	store, err := dal.OpenDirect(server.stagingDir(), noopLogger{})
	require.NoError(t, err)
	server.stagingStore = store
	server.downloaded = true
	t.Cleanup(server.Shutdown)
	_, err = server.FinalizeRestore(t.Context(), &restorepb.FinalizeRestoreRequest{})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Contains(t, status.Convert(err).Message(), "no persisted config")
	require.NotNil(t, server.stagingStore, "rejection must leave staging available")
	marker, err := node.ReadRestoredMarker(server.dataDir)
	require.NoError(t, err)
	require.Nil(t, marker)
}

func TestFinalizeRestoreRejectsOlderSigningSchemaBeforePreparation(t *testing.T) {
	t.Parallel()
	server := stagedFinalizationServer(t)
	batch := server.stagingStore.OpenWriteSession()
	require.NoError(t, batch.SetProto([]byte{dal.ZoneClusterPersistent, dal.SubGlobPersistedConfig},
		&commonpb.PersistedConfig{ClusterId: "source-cluster", StorageSchemaVersion: 3}))
	require.NoError(t, batch.Commit())

	_, err := server.FinalizeRestore(t.Context(), &restorepb.FinalizeRestoreRequest{})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Contains(t, status.Convert(err).Message(), "storage schema 3 is incompatible")
	require.NotNil(t, server.stagingStore, "rejection must leave staging available")
	persisted, err := query.ReadPersistedConfig(server.stagingStore)
	require.NoError(t, err)
	require.Equal(t, uint32(3), persisted.GetStorageSchemaVersion())
	marker, err := node.ReadRestoredMarker(server.dataDir)
	require.NoError(t, err)
	require.Nil(t, marker)
}

func TestFinalizeRestoreMalformedPersistedConfigReturnsInternal(t *testing.T) {
	t.Parallel()
	server := NewRestoreServiceServer(t.TempDir(), "target-cluster", 1, noopLogger{})
	store, err := dal.OpenDirect(server.stagingDir(), noopLogger{})
	require.NoError(t, err)
	batch := store.OpenWriteSession()
	require.NoError(t, batch.SetBytes([]byte{dal.ZoneClusterPersistent, dal.SubGlobPersistedConfig}, []byte("not protobuf")))
	require.NoError(t, batch.Commit())
	server.stagingStore = store
	server.downloaded = true
	t.Cleanup(server.Shutdown)
	_, err = server.FinalizeRestore(t.Context(), &restorepb.FinalizeRestoreRequest{})
	require.Equal(t, codes.Internal, status.Code(err))
	require.NotNil(t, server.stagingStore)
}

func TestFinalizeRestoreRetryAfterPreparedConfigRemoval(t *testing.T) {
	t.Parallel()
	server := stagedFinalizationServer(t)
	store := server.stagingStore
	batch := store.OpenWriteSession()
	require.NoError(t, batch.SetBytes([]byte{dal.ZoneClusterPersistent, dal.SubGlobLastAppliedIndex}, []byte{1}))
	require.NoError(t, batch.Commit())
	_, err := server.FinalizeRestore(t.Context(), &restorepb.FinalizeRestoreRequest{})
	require.ErrorContains(t, err, "checkpoint applied index")
	require.True(t, server.sourceConfigChecked)
	batch = store.OpenWriteSession()
	require.NoError(t, batch.SetBytes([]byte{dal.ZoneClusterPersistent, dal.SubGlobLastAppliedIndex}, make([]byte, 8)))
	require.NoError(t, batch.Commit())
	// Reproduce the durable state after preparation commits but Flush fails.
	require.NoError(t, attributes.PrepareForBackup(store))
	persisted, err := query.ReadPersistedConfig(store)
	require.NoError(t, err)
	require.Nil(t, persisted)
	_, err = server.FinalizeRestore(t.Context(), &restorepb.FinalizeRestoreRequest{})
	require.NoError(t, err)
	requirePublishedRestore(t, server)
}

func TestFinalizeRestoreWithoutCheckerPublishesCompleteCheckpoint(t *testing.T) {
	t.Parallel()
	server := stagedFinalizationServer(t)
	_, err := server.FinalizeRestore(t.Context(), &restorepb.FinalizeRestoreRequest{})
	require.NoError(t, err)
	requirePublishedRestore(t, server)
}

func TestFinalizeRestoreConcurrentRPCPreservesPublishedCheckpoint(t *testing.T) {
	t.Parallel()

	beforeClose := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	server := stagedFinalizationServer(t, WithFinalizationObserver(func(event FinalizationEvent) {
		if event == FinalizationPrepared {
			close(beforeClose)
			<-release
		}
	}))
	client := restoreClient(t, server)

	firstDone := make(chan error, 1)
	go func() {
		_, err := client.FinalizeRestore(t.Context(), &restorepb.FinalizeRestoreRequest{})
		firstDone <- err
	}()
	<-beforeClose

	_, competitorErr := client.FinalizeRestore(t.Context(), &restorepb.FinalizeRestoreRequest{})
	require.Equal(t, codes.FailedPrecondition, status.Code(competitorErr))
	require.Contains(t, status.Convert(competitorErr).Message(), "already running")
	marker, err := node.ReadRestoredMarker(server.dataDir)
	require.NoError(t, err)
	require.Nil(t, marker)

	releaseOnce.Do(func() { close(release) })
	require.NoError(t, <-firstDone)
	requirePublishedRestore(t, server)
}

func TestFinalizeRestoreCompetingOwnerPreservesPublishedCheckpoint(t *testing.T) {
	t.Parallel()

	beforeClose := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	var entered atomic.Int32
	server := stagedFinalizationServer(t, WithFinalizationObserver(func(event FinalizationEvent) {
		if event == FinalizationPrepared && entered.Add(1) == 1 {
			close(beforeClose)
			<-release
		}
	}))

	firstDone := make(chan error, 1)
	go func() {
		_, err := server.FinalizeRestore(context.Background(), &restorepb.FinalizeRestoreRequest{})
		firstDone <- err
	}()
	<-beforeClose // The first call owns the generation after preparation and metadata reads.

	_, competitorErr := server.FinalizeRestore(context.Background(), &restorepb.FinalizeRestoreRequest{})
	preReleaseEntries := entered.Load()
	markerBeforeRelease, markerErr := node.ReadRestoredMarker(server.dataDir)
	server.mu.Lock()
	retainedStore := server.stagingStore
	server.mu.Unlock()

	releaseOnce.Do(func() { close(release) })
	firstErr := <-firstDone
	// Check the durable result first. Without the ownership guard, the second
	// call succeeds and the delayed first call deletes its checkpoint here.
	requirePublishedRestore(t, server)
	require.Equal(t, codes.FailedPrecondition, status.Code(competitorErr))
	require.Contains(t, status.Convert(competitorErr).Message(), "already running")
	require.EqualValues(t, 1, preReleaseEntries, "the competitor must not prepare or publish")
	require.NoError(t, markerErr)
	require.Nil(t, markerBeforeRelease)
	require.NotNil(t, retainedStore, "the rejected call must not close the owner's handle")
	require.NoError(t, firstErr)
}

func TestRestoreShutdownWaitsForActiveFinalizer(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		beforeClose := make(chan struct{})
		release := make(chan struct{})
		var releaseOnce sync.Once
		defer releaseOnce.Do(func() { close(release) })
		server := stagedFinalizationServer(t, WithFinalizationObserver(func(event FinalizationEvent) {
			if event == FinalizationPrepared {
				close(beforeClose)
				<-release
			}
		}))
		finalizeDone := make(chan error, 1)
		go func() {
			_, err := server.FinalizeRestore(t.Context(), &restorepb.FinalizeRestoreRequest{})
			finalizeDone <- err
		}()
		<-beforeClose

		shutdownDone := make(chan struct{})
		go func() {
			server.Shutdown()
			close(shutdownDone)
		}()
		synctest.Wait() // Let Shutdown reach its WaitGroup join before observing it.
		select {
		case <-shutdownDone:
			t.Fatal("shutdown returned before the active finalizer published")
		default:
		}

		releaseOnce.Do(func() { close(release) })
		require.NoError(t, <-finalizeDone)
		<-shutdownDone
		requirePublishedRestore(t, server)
	})
}

func TestFinalizeRestoreSequentialRetryPreservesPublishedCheckpoint(t *testing.T) {
	t.Parallel()

	server := stagedFinalizationServer(t)
	_, err := server.FinalizeRestore(context.Background(), &restorepb.FinalizeRestoreRequest{})
	require.NoError(t, err)
	requirePublishedRestore(t, server)

	_, err = server.FinalizeRestore(context.Background(), &restorepb.FinalizeRestoreRequest{})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	requirePublishedRestore(t, server)
}

func TestFinalizeRestoreRejectsOverlapBeforePreparation(t *testing.T) {
	t.Parallel()

	claimed := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	server := stagedFinalizationServer(t, WithFinalizationObserver(func(event FinalizationEvent) {
		if event == FinalizationClaimed {
			close(claimed)
			<-release
		}
	}))
	firstDone := make(chan error, 1)
	go func() {
		_, err := server.FinalizeRestore(t.Context(), &restorepb.FinalizeRestoreRequest{})
		firstDone <- err
	}()
	<-claimed

	_, err := server.FinalizeRestore(t.Context(), &restorepb.FinalizeRestoreRequest{})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Contains(t, status.Convert(err).Message(), "already running")
	server.mu.Lock()
	retainedStore := server.stagingStore
	server.mu.Unlock()
	require.NotNil(t, retainedStore)
	releaseOnce.Do(func() { close(release) })
	require.NoError(t, <-firstDone)
	requirePublishedRestore(t, server)
}

func TestFinalizeRestoreMarkerFailureRollsBackCheckpoint(t *testing.T) {
	t.Parallel()

	server := stagedFinalizationServer(t)
	require.NoError(t, os.Mkdir(filepath.Join(server.dataDir, "RESTORED"), 0o755))
	_, err := server.FinalizeRestore(context.Background(), &restorepb.FinalizeRestoreRequest{})
	require.ErrorContains(t, err, "renaming restored marker")
	_, err = os.Stat(filepath.Join(server.dataDir, "checkpoints", "0"))
	require.ErrorIs(t, err, os.ErrNotExist)
	_, err = os.Stat(server.stagingDir())
	require.NoError(t, err, "failed publication retains staging files for diagnosis/re-download")
	server.mu.Lock()
	retainedStore := server.stagingStore
	finalizing := server.finalizing
	server.mu.Unlock()
	require.Nil(t, retainedStore, "the staging handle was closed before publication")
	require.False(t, finalizing)
}

func TestFinalizeRestorePublishesCompleteCheckpoint(t *testing.T) {
	t.Parallel()

	server := NewRestoreServiceServer(t.TempDir(), "target-cluster", 1, noopLogger{})
	t.Cleanup(server.Shutdown)
	source, err := dal.OpenDirect(filepath.Join(t.TempDir(), "source"), noopLogger{})
	require.NoError(t, err)
	writeHistory := func(batch *dal.WriteSession, seq uint64, name string, id uint32) {
		logKey := dal.NewKeyBuilder().PutDefaultBucketZonePrefix(dal.BucketZoneHistory, dal.SubHistoryLog).PutUint64(seq).Build()
		auditKey := dal.NewKeyBuilder().PutDefaultBucketZonePrefix(dal.BucketZoneHistory, dal.SubHistoryAudit).PutUint64(seq).Build()
		require.NoError(t, batch.SetProto(logKey, &commonpb.Log{
			Sequence: seq,
			Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreateLedger{
				CreateLedger: &commonpb.CreatedLedgerLog{Name: name, Id: id},
			}},
		}))
		require.NoError(t, batch.SetProto(auditKey, &auditpb.AuditEntry{
			Sequence: seq,
			Outcome: &auditpb.AuditEntry_Success{Success: &auditpb.AuditSuccess{
				MinLogSequence: seq, MaxLogSequence: seq,
			}},
		}))
	}

	// Capture a complete Pebble checkpoint with both ledger projections.
	batch := source.OpenWriteSession()
	require.NoError(t, state.SaveLedger(batch, "restored-ledger", &commonpb.LedgerInfo{Name: "restored-ledger", Mode: commonpb.LedgerMode_LEDGER_MODE_MIRROR}))
	_, err = attributes.New().Boundary.Set(batch, []byte("restored-ledger"), &raftcmdpb.LedgerBoundaries{LastMirrorV2LogId: 10})
	require.NoError(t, err)
	require.NoError(t, state.SetMirrorSourceHead(batch, "restored-ledger", 10))
	require.NoError(t, state.SaveLedger(batch, "delta-ledger", &commonpb.LedgerInfo{Name: "delta-ledger"}))
	signingMaterial := make([]byte, 32)
	for i := range signingMaterial {
		signingMaterial[i] = 0x5a
	}
	require.NoError(t, state.SaveSigningKey(batch, "strict-restored", keystore.PublicKey{Bytes: signingMaterial}, "root-b"))
	require.NoError(t, batch.SetProto([]byte{dal.ZoneClusterPersistent, dal.SubGlobPersistedConfig},
		&commonpb.PersistedConfig{ClusterId: "source-cluster", StorageSchemaVersion: dal.CurrentStorageSchemaVersion}))
	require.NoError(t, batch.SetProto([]byte{dal.ZoneClusterTransient, dal.SubTransientDrainState}, &raftcmdpb.DrainState{
		Epoch: "source-epoch", Index: 1, Members: []uint64{1, 2, 3}, PriorEpochs: []string{"released-source-epoch"},
	}))
	writeHistory(batch, 1, "restored-ledger", 1)
	writeHistory(batch, 2, "delta-ledger", 2)
	require.NoError(t, batch.Commit())
	checkpointPath, err := source.CreateTemporaryCheckpoint("before-delta")
	require.NoError(t, err)
	require.NoError(t, dal.HardLink(checkpointPath, server.stagingDir()))
	require.NoError(t, source.Close())

	store, err := dal.OpenDirect(server.stagingDir(), noopLogger{})
	require.NoError(t, err)
	server.stagingStore = store
	server.downloaded = true
	_, err = server.FinalizeRestore(t.Context(), &restorepb.FinalizeRestoreRequest{})
	require.NoError(t, err)
	marker, err := node.ReadRestoredMarker(server.dataDir)
	require.NoError(t, err)
	require.NotNil(t, marker)
	checkpoint, err := dal.OpenDirect(filepath.Join(server.dataDir, "checkpoints", "0"), noopLogger{})
	require.NoError(t, err)
	drain, err := query.ReadDrainState(checkpoint)
	require.NoError(t, err)
	require.Nil(t, drain, "the published restore must discard the source cluster's drain state")
	signingHandle, err := checkpoint.NewDirectReadHandle()
	require.NoError(t, err)
	signingKeys, malformed, err := query.ReadSigningKeys(signingHandle)
	require.NoError(t, err)
	require.Empty(t, malformed)
	require.Equal(t, query.SigningKeyEntry{PublicKey: signingMaterial, ParentKeyID: "root-b"}, signingKeys["strict-restored"],
		"FinalizeRestore must preserve the checkpoint's signing authority")
	require.NoError(t, signingHandle.Close())
	for _, name := range []string{"restored-ledger", "delta-ledger"} {
		info, queryErr := query.GetLedgerByName(t.Context(), checkpoint, name)
		require.NoError(t, queryErr)
		require.Equal(t, name, info.GetName())
	}
	// A complete checkpoint still cannot carry a source-head observation into
	// the restored cluster. Promotion waits for a fresh worker observation.
	progress, err := query.ReadMirrorSyncProgress(t.Context(), checkpoint, attributes.New().Boundary, "restored-ledger")
	require.NoError(t, err)
	require.Equal(t, uint64(10), progress.GetCursor())
	require.Zero(t, progress.GetSourceLogCount())
	require.Equal(t, commonpb.MirrorSyncState_MIRROR_SYNC_STATE_SYNCING, progress.GetState())
	for _, seq := range []uint64{1, 2} {
		logKey := dal.NewKeyBuilder().PutDefaultBucketZonePrefix(dal.BucketZoneHistory, dal.SubHistoryLog).PutUint64(seq).Build()
		auditKey := dal.NewKeyBuilder().PutDefaultBucketZonePrefix(dal.BucketZoneHistory, dal.SubHistoryAudit).PutUint64(seq).Build()
		log, readErr := dal.ReadProto[*commonpb.Log](checkpoint, logKey)
		require.NoError(t, readErr)
		require.Equal(t, seq, log.GetSequence())
		audit, readErr := dal.ReadProto[*auditpb.AuditEntry](checkpoint, auditKey)
		require.NoError(t, readErr)
		require.Equal(t, seq, audit.GetSequence())
	}
	require.NoError(t, checkpoint.Close())
	requirePublishedRestore(t, server)
}
