package grpc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/internal/infra/backup"
	"github.com/formancehq/ledger/v3/internal/infra/node"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/restorepb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

type cancellationBlockingReader struct {
	ctx      context.Context
	started  chan struct{}
	canceled chan struct{}
	release  chan struct{}
	closed   chan struct{}
	start    sync.Once
	cancel   sync.Once
	unblock  sync.Once
	close    sync.Once
}

func newCancellationBlockingReader(ctx context.Context) *cancellationBlockingReader {
	return &cancellationBlockingReader{
		ctx:      ctx,
		started:  make(chan struct{}),
		canceled: make(chan struct{}),
		release:  make(chan struct{}),
		closed:   make(chan struct{}),
	}
}

func (r *cancellationBlockingReader) Read(_ []byte) (int, error) {
	r.start.Do(func() { close(r.started) })
	<-r.ctx.Done()
	r.cancel.Do(func() { close(r.canceled) })
	<-r.release

	return 0, r.ctx.Err()
}

func (r *cancellationBlockingReader) Close() error {
	r.close.Do(func() { close(r.closed) })

	return nil
}

func (r *cancellationBlockingReader) allowUnwind() {
	r.unblock.Do(func() { close(r.release) })
}

func startBlockedRestoreDownload(t *testing.T) (*RestoreServiceServerImpl, *downloadJob, *cancellationBlockingReader) {
	t.Helper()

	ctrl := gomock.NewController(t)
	storage := NewMockStorage(ctrl)
	readerReady := make(chan *cancellationBlockingReader, 1)
	storage.EXPECT().
		GetFile(gomock.Any(), gomock.Any()).
		DoAndReturn(func(ctx context.Context, _ string) (io.ReadCloser, error) {
			reader := newCancellationBlockingReader(ctx)
			readerReady <- reader

			return reader, nil
		})

	server := newServerForTest(t, staticFactory(storage))
	_, err := server.StartDownloadBackup(context.Background(), &restorepb.StartDownloadBackupRequest{})
	require.NoError(t, err)

	reader := <-readerReady
	<-reader.started

	server.mu.Lock()
	job := server.job
	server.mu.Unlock()
	require.NotNil(t, job)
	t.Cleanup(func() {
		reader.allowUnwind()
		server.Shutdown()
	})

	return server, job, reader
}

func TestRestoreShutdownCancelsAndJoinsActiveDownload(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server, job, reader := startBlockedRestoreDownload(t)
		server.BeginShutdown()
		<-reader.canceled

		shutdownDone := make(chan struct{})
		go func() {
			server.Shutdown()
			close(shutdownDone)
		}()
		// Wait until shutdown has either joined the blocked job or returned early.
		synctest.Wait()

		select {
		case <-shutdownDone:
			t.Fatal("shutdown returned before the canceled download unwound")
		default:
		}
		select {
		case <-reader.closed:
			t.Fatal("the download resource closed before its owner unwound")
		default:
		}

		_, err := server.StartDownloadBackup(context.Background(), &restorepb.StartDownloadBackupRequest{})
		require.Equal(t, codes.Unavailable, status.Code(err))

		reader.allowUnwind()
		select {
		case <-shutdownDone:
		case <-time.After(10 * time.Second):
			t.Fatal("shutdown did not join the canceled download")
		}

		select {
		case <-reader.closed:
		default:
			t.Fatal("download resource was not closed during unwind")
		}
		select {
		case <-job.done:
		default:
			t.Fatal("shutdown returned before the download job terminated")
		}

		server.mu.Lock()
		state := job.state
		server.mu.Unlock()
		require.Equal(t, restorepb.DownloadState_DOWNLOAD_STATE_CANCELED, state)
	})
}

func TestRestoreDownloadOutlivesInitiatingRPC(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		storage := NewMockStorage(ctrl)
		readerReady := make(chan *cancellationBlockingReader, 1)
		storage.EXPECT().
			GetFile(gomock.Any(), gomock.Any()).
			DoAndReturn(func(ctx context.Context, _ string) (io.ReadCloser, error) {
				reader := newCancellationBlockingReader(ctx)
				readerReady <- reader

				return reader, nil
			})

		server := newServerForTest(t, staticFactory(storage))
		rpcCtx, cancelRPC := context.WithCancel(context.Background())
		started, err := server.StartDownloadBackup(rpcCtx, &restorepb.StartDownloadBackupRequest{})
		require.NoError(t, err)

		reader := <-readerReady
		<-reader.started
		t.Cleanup(func() {
			reader.allowUnwind()
			server.Shutdown()
		})
		cancelRPC()

		// Drain runnable cancellation work before asserting that the job remains live.
		synctest.Wait()
		select {
		case <-reader.canceled:
			t.Fatal("initiating RPC cancellation reached the detached download")
		default:
		}
		downloadStatus, err := server.GetDownloadStatus(context.Background(), &restorepb.GetDownloadStatusRequest{JobId: started.GetJobId()})
		require.NoError(t, err)
		// The job is still waiting for its manifest, before the RUNNING transition.
		require.Equal(t, restorepb.DownloadState_DOWNLOAD_STATE_PENDING, downloadStatus.GetState())

		cancelDone := make(chan error, 1)
		go func() {
			_, err := server.CancelDownload(context.Background(), &restorepb.CancelDownloadRequest{JobId: started.GetJobId()})
			cancelDone <- err
		}()
		<-reader.canceled
		reader.allowUnwind()

		select {
		case err := <-cancelDone:
			require.NoError(t, err)
		case <-time.After(10 * time.Second):
			t.Fatal("explicit cancellation did not join the download")
		}

		server.Shutdown()
	})
}

func TestRestoreShutdownWaitsForAdmittedRequestBeforeClosingStagingStore(t *testing.T) {
	t.Parallel()

	server := NewRestoreServiceServer(t.TempDir(), "test-cluster", 1, noopLogger{})
	store, err := dal.OpenDirect(server.stagingDir(), noopLogger{})
	require.NoError(t, err)

	server.mu.Lock()
	server.stagingStore = store
	server.downloaded = true
	server.mu.Unlock()
	require.NoError(t, server.beginRequest())

	server.BeginShutdown()
	shutdownDone := make(chan struct{})
	go func() {
		server.Shutdown()
		close(shutdownDone)
	}()

	select {
	case <-shutdownDone:
		t.Fatal("shutdown returned while an admitted restore request was active")
	default:
	}

	handle, err := store.NewDirectReadHandle()
	require.NoError(t, err, "staging store must remain valid while the request unwinds")
	require.NoError(t, handle.Close())

	server.endRequest()
	select {
	case <-shutdownDone:
	case <-time.After(10 * time.Second):
		t.Fatal("shutdown did not finish after the request drained")
	}

	server.mu.Lock()
	retained := server.stagingStore
	server.mu.Unlock()
	require.Nil(t, retained)

	_, err = store.NewDirectReadHandle()
	require.Error(t, err, "shutdown must close the retained staging store")

	// Repeated shutdown is a no-op: it must not double-close or panic.
	server.BeginShutdown()
	server.Shutdown()
}

func TestRestoreShutdownWithoutActiveWorkClosesStagingStore(t *testing.T) {
	t.Parallel()

	server := NewRestoreServiceServer(t.TempDir(), "test-cluster", 1, noopLogger{})
	store, err := dal.OpenDirect(server.stagingDir(), noopLogger{})
	require.NoError(t, err)

	server.mu.Lock()
	server.stagingStore = store
	server.downloaded = true
	server.mu.Unlock()

	server.Shutdown()

	server.mu.Lock()
	retained := server.stagingStore
	server.mu.Unlock()
	require.Nil(t, retained)

	_, err = store.NewDirectReadHandle()
	require.Error(t, err)
}

func TestRestoreDownloadRemainsAsynchronousAndSucceeds(t *testing.T) {
	t.Parallel()

	manifest, objects := restoreCheckpointFixture(t)
	manifestData, err := json.Marshal(manifest)
	require.NoError(t, err)

	ctrl := gomock.NewController(t)
	storage := NewMockStorage(ctrl)
	manifestRequested := make(chan context.Context, 1)
	releaseManifest := make(chan struct{})
	var requested sync.Once

	// Match the manifest object by its exact key, derived from the same helper
	// production uses, so a future layout change cannot silently stop matching
	// and strand the barrier below.
	manifestKey := backup.ManifestKey(testRestoreClusterID)

	storage.EXPECT().
		GetFile(gomock.Any(), gomock.Any()).
		AnyTimes().
		DoAndReturn(func(ctx context.Context, key string) (io.ReadCloser, error) {
			if key == manifestKey {
				requested.Do(func() {
					manifestRequested <- ctx
				})

				// Also release on cancellation. If the test fails before
				// closing releaseManifest, a worker parked here would never
				// close job.done, and Shutdown waits on that unbounded in
				// t.Cleanup — turning a clean failure into a hung package.
				select {
				case <-releaseManifest:
				case <-ctx.Done():
					return nil, ctx.Err()
				}

				return io.NopCloser(bytes.NewReader(manifestData)), nil
			}

			data, ok := objects[key]
			if !ok {
				return nil, fmt.Errorf("unexpected storage key %q", key)
			}

			return io.NopCloser(bytes.NewReader(data)), nil
		})

	server := newServerForTest(t, staticFactory(storage))
	t.Cleanup(server.Shutdown)
	started, err := server.StartDownloadBackup(context.Background(), &restorepb.StartDownloadBackupRequest{})
	require.NoError(t, err)
	require.NotEmpty(t, started.GetJobId())

	var downloadCtx context.Context
	select {
	case downloadCtx = <-manifestRequested:
	case <-time.After(10 * time.Second):
		t.Fatalf("worker never requested the manifest at %q", manifestKey)
	}

	server.mu.Lock()
	job := server.job
	server.mu.Unlock()
	select {
	case <-job.done:
		t.Fatal("StartDownloadBackup did not leave the transfer asynchronous")
	default:
	}

	close(releaseManifest)
	select {
	case <-job.done:
	case <-time.After(10 * time.Second):
		t.Fatal("successful download did not terminate")
	}
	require.ErrorIs(t, downloadCtx.Err(), context.Canceled, "a completed job must release its lifetime child context")

	server.mu.Lock()
	state := job.state
	store := server.stagingStore
	downloaded := server.downloaded
	server.mu.Unlock()
	require.Equal(t, restorepb.DownloadState_DOWNLOAD_STATE_SUCCEEDED, state)
	require.True(t, downloaded)
	require.NotNil(t, store)

	handle, err := store.NewDirectReadHandle()
	require.NoError(t, err)
	require.NoError(t, handle.Close())

	server.Shutdown()
	_, err = store.NewDirectReadHandle()
	require.Error(t, err)
}

func TestRestoreFailedDownloadReleasesContext(t *testing.T) {
	t.Parallel()

	storage := NewMockStorage(gomock.NewController(t))
	contextReady := make(chan context.Context, 1)
	storage.EXPECT().GetFile(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ string) (io.ReadCloser, error) {
		contextReady <- ctx

		return nil, errors.New("manifest request failed")
	})
	server := newServerForTest(t, staticFactory(storage))
	t.Cleanup(server.Shutdown)
	_, err := server.StartDownloadBackup(context.Background(), &restorepb.StartDownloadBackupRequest{})
	require.NoError(t, err)

	server.mu.Lock()
	job := server.job
	server.mu.Unlock()
	select {
	case <-job.done:
	case <-time.After(10 * time.Second):
		t.Fatal("failed download did not terminate")
	}
	require.Equal(t, restorepb.DownloadState_DOWNLOAD_STATE_FAILED, job.state)
	downloadCtx := <-contextReady
	require.ErrorIs(t, downloadCtx.Err(), context.Canceled, "a failed job must release its lifetime child context")
}

func TestCancelDownloadAndShutdownCanCompete(t *testing.T) {
	t.Parallel()

	server, job, reader := startBlockedRestoreDownload(t)
	cancelDone := make(chan error, 1)
	go func() {
		_, err := server.CancelDownload(context.Background(), &restorepb.CancelDownloadRequest{JobId: job.id})
		cancelDone <- err
	}()
	<-reader.canceled

	server.BeginShutdown()
	shutdownDone := make(chan struct{})
	go func() {
		server.Shutdown()
		close(shutdownDone)
	}()

	select {
	case err := <-cancelDone:
		require.NoError(t, err)
		t.Fatal("CancelDownload returned before the job unwound")
	default:
	}
	select {
	case <-shutdownDone:
		t.Fatal("shutdown returned before competing cancellation unwound")
	default:
	}

	reader.allowUnwind()
	select {
	case err := <-cancelDone:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("CancelDownload did not return")
	}
	select {
	case <-shutdownDone:
	case <-time.After(10 * time.Second):
		t.Fatal("shutdown did not return")
	}

	server.BeginShutdown()
	server.Shutdown()
}

func TestRestoreRestartAllowsNewDownloadAfterInterruptedValidation(t *testing.T) {
	t.Parallel()
	manifest, objects := restoreCheckpointFixture(t)
	manifestData, err := json.Marshal(manifest)
	require.NoError(t, err)
	manifestKey := backup.ManifestKey(testRestoreClusterID)
	storage := NewMockStorage(gomock.NewController(t))
	storage.EXPECT().GetFile(gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
		func(_ context.Context, key string) (io.ReadCloser, error) {
			if key == manifestKey {
				return io.NopCloser(bytes.NewReader(manifestData)), nil
			}
			data, ok := objects[key]
			if !ok {
				return nil, fmt.Errorf("unexpected storage key %q", key)
			}

			return io.NopCloser(bytes.NewReader(data)), nil
		})
	dataDir := t.TempDir()
	newServer := func() *RestoreServiceServerImpl {
		server := NewRestoreServiceServer(dataDir, testRestoreClusterID, 1, noopLogger{})
		server.storageFactory = staticFactory(storage)
		t.Cleanup(server.Shutdown)

		return server
	}
	download := func(server *RestoreServiceServerImpl) {
		started, err := server.StartDownloadBackup(t.Context(), &restorepb.StartDownloadBackupRequest{})
		require.NoError(t, err)
		require.NotEmpty(t, started.GetJobId())
		server.mu.Lock()
		job := server.job
		server.mu.Unlock()
		select {
		case <-job.done:
		case <-time.After(10 * time.Second):
			t.Fatal("download did not finish")
		}
		server.mu.Lock()
		state := job.state
		server.mu.Unlock()
		require.Equal(t, restorepb.DownloadState_DOWNLOAD_STATE_SUCCEEDED, state)
	}
	first := newServer()
	download(first)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	stream := NewMockServerStreamingServer[restorepb.ValidateRestoreEvent](gomock.NewController(t))
	stream.EXPECT().Context().Return(ctx).AnyTimes()
	stream.EXPECT().Send(gomock.Any()).Return(nil).AnyTimes()
	require.ErrorIs(t, first.ValidateRestore(&restorepb.ValidateRestoreRequest{}, stream), context.Canceled)
	_, err = first.FinalizeRestore(t.Context(), &restorepb.FinalizeRestoreRequest{})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	_, err = first.StartDownloadBackup(t.Context(), &restorepb.StartDownloadBackupRequest{})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	first.Shutdown()
	second := newServer()
	download(second)
	_, err = second.FinalizeRestore(t.Context(), &restorepb.FinalizeRestoreRequest{})
	require.NoError(t, err)
	marker, err := node.ReadRestoredMarker(dataDir)
	require.NoError(t, err)
	require.NotNil(t, marker)
}

func restoreCheckpointFixture(t *testing.T) (*backup.Manifest, map[string][]byte) {
	t.Helper()

	sourceDir := filepath.Join(t.TempDir(), "source")
	store, err := dal.OpenDirect(sourceDir, noopLogger{})
	require.NoError(t, err)
	batch := store.OpenWriteSession()
	require.NoError(t, batch.SetProto([]byte{dal.ZoneClusterPersistent, dal.SubGlobPersistedConfig},
		&commonpb.PersistedConfig{ClusterId: "source-cluster"}))
	require.NoError(t, batch.Commit())
	require.NoError(t, store.Close())

	root, err := os.OpenRoot(sourceDir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, root.Close()) })

	files := map[string]backup.CheckpointFile{}
	objects := map[string][]byte{}
	err = filepath.WalkDir(sourceDir, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if !entry.Type().IsRegular() {
			return nil
		}

		rel, relErr := filepath.Rel(sourceDir, path)
		if relErr != nil {
			return relErr
		}
		name := filepath.ToSlash(rel)
		data, readErr := root.ReadFile(rel)
		if readErr != nil {
			return readErr
		}
		sum := sha256.Sum256(data)
		key := backup.CheckpointFileKey("fixture", name, hex.EncodeToString(sum[:]))

		files[name] = backup.CheckpointFile{Size: int64(len(data)), Key: key}
		objects[key] = data

		return nil
	})
	require.NoError(t, err)
	require.NotEmpty(t, files)

	return &backup.Manifest{Checkpoint: &backup.CheckpointManifest{Files: files}}, objects
}

// TestRestoreDownloadRejectsCorruptedCheckpointObject pins that a checkpoint
// object whose bytes no longer hash to the sha256 embedded in its
// content-addressed key fails the download job, names the file, and leaves no
// staging store behind. The corrupted object keeps its original size, so only
// the checksum can catch it.
func TestRestoreDownloadRejectsCorruptedCheckpointObject(t *testing.T) {
	t.Parallel()

	manifest, objects := restoreCheckpointFixture(t)
	manifestData, err := json.Marshal(manifest)
	require.NoError(t, err)

	names := make([]string, 0, len(manifest.Checkpoint.Files))
	for name, cf := range manifest.Checkpoint.Files {
		if cf.Size > 0 {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	require.NotEmpty(t, names)

	corrupted := names[0]
	key := manifest.Checkpoint.Files[corrupted].Key
	tampered := bytes.Clone(objects[key])
	for i := range tampered {
		tampered[i] ^= 0xff
	}
	objects[key] = tampered

	manifestKey := backup.ManifestKey(testRestoreClusterID)
	storage := NewMockStorage(gomock.NewController(t))
	storage.EXPECT().
		GetFile(gomock.Any(), gomock.Any()).
		AnyTimes().
		DoAndReturn(func(_ context.Context, key string) (io.ReadCloser, error) {
			if key == manifestKey {
				return io.NopCloser(bytes.NewReader(manifestData)), nil
			}

			data, ok := objects[key]
			if !ok {
				return nil, fmt.Errorf("unexpected storage key %q", key)
			}

			return io.NopCloser(bytes.NewReader(data)), nil
		})

	server := newServerForTest(t, staticFactory(storage))
	t.Cleanup(server.Shutdown)
	started, err := server.StartDownloadBackup(context.Background(), &restorepb.StartDownloadBackupRequest{})
	require.NoError(t, err)

	server.mu.Lock()
	job := server.job
	server.mu.Unlock()
	select {
	case <-job.done:
	case <-time.After(10 * time.Second):
		t.Fatal("download did not terminate")
	}

	resp, err := server.GetDownloadStatus(context.Background(), &restorepb.GetDownloadStatusRequest{JobId: started.GetJobId()})
	require.NoError(t, err)
	require.Equal(t, restorepb.DownloadState_DOWNLOAD_STATE_FAILED, resp.GetState())
	require.Contains(t, resp.GetErrorMessage(), corrupted)
	require.True(t, strings.Contains(resp.GetErrorMessage(), "sha256 mismatch"), resp.GetErrorMessage())

	server.mu.Lock()
	downloaded := server.downloaded
	store := server.stagingStore
	server.mu.Unlock()
	require.False(t, downloaded)
	require.Nil(t, store)

	_, statErr := os.Stat(server.stagingDir())
	require.ErrorIs(t, statErr, os.ErrNotExist, "a failed download must wipe the staging directory")
}
