package grpc

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/internal/application/restoreseed"
	"github.com/formancehq/ledger/v3/internal/infra/backup"
	"github.com/formancehq/ledger/v3/internal/proto/restorepb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// storageFactory builds the backup.Storage used by a download job. It is a
// field on the server so unit tests can substitute an in-memory fake without
// touching live S3.
type storageFactory func(req *restorepb.StartDownloadBackupRequest) (backup.Storage, error)

// defaultStorageFactory builds the production storage backend selected by the
// request's storage provider oneof (s3 or azure).
func defaultStorageFactory(req *restorepb.StartDownloadBackupRequest) (backup.Storage, error) {
	cfg, err := storageConfigFromProto(req.GetStorage())
	if err != nil {
		return nil, err
	}

	return backup.NewStorage(cfg)
}

// downloadJob tracks the lifecycle of a single async download started by
// StartDownloadBackup. Counters are atomic so worker goroutines can update
// them without contending with status pollers; the remaining fields are
// guarded by the parent server's mu.
type downloadJob struct {
	beforeSync func(*os.File)
	id         string
	cancel     context.CancelFunc
	done       chan struct{} // closed when the job goroutine returns

	filesDownloaded atomic.Uint64
	bytesDownloaded atomic.Uint64
	totalFiles      atomic.Uint64
	totalBytes      atomic.Uint64
	currentFile     atomic.Pointer[string]
	// Staged by the worker, published under the server lock by finishJob.
	readIndexGeneration string

	// Fields below are protected by RestoreServiceServerImpl.mu.
	state      restorepb.DownloadState
	errMessage string
	startedAt  int64 // Unix seconds
	finishedAt int64 // 0 while RUNNING / PENDING
}

// errCanceled is the sentinel the job goroutine uses to distinguish a
// user-initiated cancel from an unexpected error returned by errgroup.
var errCanceled = errors.New("download canceled")

// StartDownloadBackup kicks off an asynchronous download from the configured
// backup backend and returns immediately with the job ID. The actual transfer
// happens on a goroutine detached from the calling RPC context so it survives
// any ingress / load balancer timeout. See issue #349.
func (s *RestoreServiceServerImpl) StartDownloadBackup(_ context.Context, req *restorepb.StartDownloadBackupRequest) (*restorepb.StartDownloadBackupResponse, error) {
	if err := s.beginRequest(); err != nil {
		return nil, err
	}
	defer s.endRequest()

	s.mu.Lock()
	// beginRequest may have admitted this RPC immediately before shutdown set
	// stopping. Recheck at the job-registration boundary so no job can be
	// created after BeginShutdown observes the service.
	if s.stopping {
		s.mu.Unlock()

		return nil, status.Error(codes.Unavailable, "restore service is shutting down")
	}

	if s.downloaded {
		s.mu.Unlock()

		return nil, status.Error(codes.FailedPrecondition, "backup already downloaded; finalize or restart to download again")
	}

	if s.downloading {
		s.mu.Unlock()

		return nil, status.Error(codes.FailedPrecondition, "another download is already in progress")
	}

	// The job is detached from the initiating RPC but remains a child of the
	// restore-mode application's lifetime.
	jobCtx, cancel := context.WithCancel(s.lifetimeCtx)

	job := &downloadJob{
		id:        uuid.NewString(),
		cancel:    cancel,
		done:      make(chan struct{}),
		state:     restorepb.DownloadState_DOWNLOAD_STATE_PENDING,
		startedAt: time.Now().Unix(),
	}

	s.downloading = true
	s.job = job
	s.mu.Unlock()

	factory := s.storageFactory
	if factory == nil {
		factory = defaultStorageFactory
	}

	go s.runDownloadJob(jobCtx, job, req, factory)

	return &restorepb.StartDownloadBackupResponse{JobId: job.id}, nil
}

// GetDownloadStatus reports the current state of the job created by
// StartDownloadBackup. Once the job reaches a terminal state (SUCCEEDED,
// FAILED, CANCELED) the response stays stable.
func (s *RestoreServiceServerImpl) GetDownloadStatus(_ context.Context, req *restorepb.GetDownloadStatusRequest) (*restorepb.GetDownloadStatusResponse, error) {
	if err := s.beginRequest(); err != nil {
		return nil, err
	}
	defer s.endRequest()

	s.mu.Lock()
	defer s.mu.Unlock()

	job := s.job
	if job == nil || job.id != req.GetJobId() {
		return nil, status.Error(codes.NotFound, "unknown job id")
	}

	var currentFile string
	if p := job.currentFile.Load(); p != nil {
		currentFile = *p
	}

	return &restorepb.GetDownloadStatusResponse{
		State:           job.state,
		FilesDownloaded: job.filesDownloaded.Load(),
		TotalFiles:      job.totalFiles.Load(),
		BytesDownloaded: job.bytesDownloaded.Load(),
		TotalBytes:      job.totalBytes.Load(),
		CurrentFile:     currentFile,
		ErrorMessage:    job.errMessage,
		StartedAtUnix:   uint64(max(job.startedAt, 0)),  // #nosec G115 -- max bounds the Unix timestamp below by zero.
		FinishedAtUnix:  uint64(max(job.finishedAt, 0)), // #nosec G115 -- max bounds the Unix timestamp below by zero.
	}, nil
}

// CancelDownload aborts a running download. Idempotent: calling it on a
// finished or already-cancelled job is a no-op. After a cancel, the staging
// directory is wiped so the operator can immediately retry without having to
// restart the server.
func (s *RestoreServiceServerImpl) CancelDownload(_ context.Context, req *restorepb.CancelDownloadRequest) (*restorepb.CancelDownloadResponse, error) {
	if err := s.beginRequest(); err != nil {
		return nil, err
	}
	defer s.endRequest()

	s.mu.Lock()

	job := s.job
	if job == nil || job.id != req.GetJobId() {
		s.mu.Unlock()

		return nil, status.Error(codes.NotFound, "unknown job id")
	}

	switch job.state {
	case restorepb.DownloadState_DOWNLOAD_STATE_SUCCEEDED,
		restorepb.DownloadState_DOWNLOAD_STATE_FAILED,
		restorepb.DownloadState_DOWNLOAD_STATE_CANCELED:
		s.mu.Unlock()

		return &restorepb.CancelDownloadResponse{}, nil
	}

	job.cancel()
	s.mu.Unlock()

	// Wait briefly for the goroutine to drain so callers see a CANCELED status
	// on their next poll. We cap the wait so a stuck storage client does not block
	// the RPC indefinitely; in that case the client will observe CANCELED on a
	// later poll instead.
	select {
	case <-job.done:
	case <-time.After(5 * time.Second):
	}

	return &restorepb.CancelDownloadResponse{}, nil
}

// runDownloadJob executes the long-running download phase. It owns the job's
// lifecycle from PENDING → RUNNING → {SUCCEEDED, FAILED, CANCELED} and the
// staging directory's contents.
func (s *RestoreServiceServerImpl) runDownloadJob(
	ctx context.Context,
	job *downloadJob,
	req *restorepb.StartDownloadBackupRequest,
	factory storageFactory,
) {
	defer close(job.done)
	// Release this child from the service lifetime context on every terminal
	// path, including success and failure without an explicit cancellation.
	defer job.cancel()

	storage, manifest, err := s.prepareDownload(ctx, req, factory)
	if err != nil {
		s.finishJob(ctx, job, err, nil)

		return
	}

	stagingStore, err := s.executeDownload(ctx, job, storage, manifest, cmp.Or(req.GetBucketId(), s.clusterID))
	s.finishJob(ctx, job, err, stagingStore)
}

// prepareDownload performs all blocking I/O that must succeed before workers
// start: build the storage client, fetch the manifest, validate it, and
// recreate the staging directory. Returns the storage and the parsed manifest;
// checkpoint files are downloaded by their content-addressed keys recorded in
// the manifest, so no prefix needs to be threaded through.
func (s *RestoreServiceServerImpl) prepareDownload(
	ctx context.Context,
	req *restorepb.StartDownloadBackupRequest,
	factory storageFactory,
) (backup.Storage, *backup.Manifest, error) {
	storage, err := factory(req)
	if err != nil {
		return nil, nil, fmt.Errorf("creating backup storage: %w", err)
	}

	bucketID := req.GetBucketId()
	if bucketID == "" {
		bucketID = s.clusterID
	}

	manifestKey := backup.ManifestKey(bucketID)

	manifestReader, err := storage.GetFile(ctx, manifestKey)
	if err != nil {
		return nil, nil, fmt.Errorf("reading backup manifest: %w", err)
	}

	manifestData, err := io.ReadAll(io.LimitReader(manifestReader, maxRestoreManifestBytes+1))
	_ = manifestReader.Close()

	if err != nil {
		return nil, nil, fmt.Errorf("reading manifest data: %w", err)
	}

	if int64(len(manifestData)) > maxRestoreManifestBytes {
		return nil, nil, status.Errorf(codes.FailedPrecondition,
			"backup manifest exceeds %d bytes; refusing to read", maxRestoreManifestBytes)
	}

	manifestPtr, err := backup.DecodeManifestForRestore(manifestData, req.GetRebuildReadIndex())
	if err != nil {
		return nil, nil, status.Errorf(codes.FailedPrecondition, "parsing manifest: %v", err)
	}

	manifest := *manifestPtr
	if err := backup.ValidateCheckpointOnlyManifest(&manifest); err != nil {
		return nil, nil, status.Error(codes.FailedPrecondition, err.Error())
	}

	if len(manifest.Checkpoint.Files) > maxRestoreManifestFiles {
		return nil, nil, status.Errorf(codes.FailedPrecondition,
			"backup manifest declares %d files (max %d); refusing to download",
			len(manifest.Checkpoint.Files), maxRestoreManifestFiles)
	}

	if seed := manifest.Checkpoint.ReadIndex; seed != nil && seed.Version == backup.ReadIndexVersion && len(seed.Files) > maxRestoreManifestFiles {
		return nil, nil, status.Errorf(codes.FailedPrecondition, "backup manifest declares %d read-index files (max %d); refusing to download", len(seed.Files), maxRestoreManifestFiles)
	}
	stagingDir := s.stagingDir()

	if err := os.RemoveAll(stagingDir); err != nil {
		return nil, nil, fmt.Errorf("cleaning staging directory: %w", err)
	}

	if err := os.MkdirAll(stagingDir, 0o750); err != nil {
		return nil, nil, fmt.Errorf("creating staging directory: %w", err)
	}

	return storage, &manifest, nil
}

// executeDownload transitions the job to RUNNING, downloads every checkpoint
// file in parallel, opens the primary, and stages its optional read index.
// The returned store is non-nil only on success.
func (s *RestoreServiceServerImpl) executeDownload(
	ctx context.Context,
	job *downloadJob,
	storage backup.Storage,
	manifest *backup.Manifest,
	bucketID string,
) (*dal.Store, error) {
	stagingDir := s.stagingDir()

	checkpoint := manifest.Checkpoint
	job.totalFiles.Store(uint64(len(checkpoint.Files)))

	var totalBytes uint64
	for _, cf := range checkpoint.Files {
		if cf.Size > 0 {
			totalBytes += uint64(cf.Size)
		}
	}

	seed := checkpoint.ReadIndex
	hasSupportedSeed := seed != nil && seed.Version == backup.ReadIndexVersion
	if hasSupportedSeed {
		job.totalFiles.Add(uint64(len(seed.Files)))
		for _, cf := range seed.Files {
			if cf.Size > 0 {
				totalBytes += uint64(cf.Size)
			}
		}
	}
	job.totalBytes.Store(totalBytes)

	s.mu.Lock()
	job.state = restorepb.DownloadState_DOWNLOAD_STATE_RUNNING
	s.mu.Unlock()

	if err := s.downloadCheckpointFiles(ctx, job, storage, manifest, stagingDir); err != nil {
		return nil, err
	}

	stagingStore, err := dal.OpenDirect(stagingDir, s.logger)
	if err != nil {
		return nil, fmt.Errorf("opening staging store: %w", err)
	}

	options := job.downloadOptions(s.parallelism, "read index/")
	job.readIndexGeneration, err = restoreseed.Stage(ctx, s.dataDir, bucketID, storage, checkpoint, stagingStore, options, s.logger)
	if err != nil {
		return nil, errors.Join(err, stagingStore.Close())
	}

	return stagingStore, nil
}

func (job *downloadJob) recordDownloadedFile(size int64) {
	job.filesDownloaded.Add(1)
	job.bytesDownloaded.Add(uint64(size)) // #nosec G115 -- CopyVerified reports a nonnegative byte count on success.
}

func (job *downloadJob) downloadOptions(parallelism int, prefix string) backup.DownloadOptions {
	return backup.DownloadOptions{
		Parallelism:  parallelism,
		BeforeSync:   job.beforeSync,
		FileStarted:  func(name string) { current := prefix + name; job.currentFile.Store(&current) },
		FileVerified: job.recordDownloadedFile,
	}
}

func (s *RestoreServiceServerImpl) downloadCheckpointFiles(
	ctx context.Context,
	job *downloadJob,
	storage backup.Storage,
	manifest *backup.Manifest,
	stagingDir string,
) (retErr error) {
	root, err := os.OpenRoot(stagingDir)
	if err != nil {
		return fmt.Errorf("opening staging directory: %w", err)
	}
	defer func() { retErr = errors.Join(retErr, root.Close()) }()

	err = backup.DownloadCheckpointFiles(ctx, storage, manifest.Checkpoint.Files, root, job.downloadOptions(s.parallelism, ""))
	switch {
	case errors.Is(err, backup.ErrInvalidStagingName):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, context.Canceled):
		return errCanceled
	default:
		return err
	}
}

// finishJob applies the terminal state under the lock. On success the staging
// store is published; on failure or cancel the staging directory is wiped so
// a retry starts from a clean slate. downloading is reset either way; downloaded
// is set only on success.
func (s *RestoreServiceServerImpl) finishJob(ctx context.Context, job *downloadJob, runErr error, stagingStore *dal.Store) {
	finished := time.Now().Unix()

	// Serialize terminal success with cancellation and shutdown. An accepted
	// cancellation must win even if the final file just finished writing.
	s.mu.Lock()
	if runErr == nil {
		runErr = ctx.Err()
		if runErr == nil && s.stopping {
			runErr = errCanceled
		}
	}
	if runErr == nil {
		job.state = restorepb.DownloadState_DOWNLOAD_STATE_SUCCEEDED
		job.finishedAt = finished
		s.stagingStore = stagingStore
		s.readIndexGeneration = job.readIndexGeneration
		s.downloading = false
		s.downloaded = true
		s.finalizing = false
		s.mu.Unlock()

		s.logger.WithFields(map[string]any{
			"filesDownloaded": job.filesDownloaded.Load(),
			"totalBytes":      job.bytesDownloaded.Load(),
		}).Infof("Backup downloaded successfully")

		return
	}
	s.mu.Unlock()
	switch {
	case errors.Is(runErr, errCanceled) || errors.Is(runErr, context.Canceled):
		if stagingStore != nil {
			_ = stagingStore.Close()
		}

		if err := errors.Join(os.RemoveAll(s.stagingDir()), restoreseed.Discard(s.dataDir)); err != nil {
			s.logger.WithFields(map[string]any{"error": err}).Errorf("Failed to clean staging directory after cancel")
		}

		s.mu.Lock()
		job.state = restorepb.DownloadState_DOWNLOAD_STATE_CANCELED
		job.finishedAt = finished
		s.downloading = false
		s.mu.Unlock()

		s.logger.Infof("Backup download canceled")

	default:
		if stagingStore != nil {
			_ = stagingStore.Close()
		}

		if err := errors.Join(os.RemoveAll(s.stagingDir()), restoreseed.Discard(s.dataDir)); err != nil {
			s.logger.WithFields(map[string]any{"error": err}).Errorf("Failed to clean staging directory after failure")
		}

		s.mu.Lock()
		job.state = restorepb.DownloadState_DOWNLOAD_STATE_FAILED
		job.errMessage = runErr.Error()
		job.finishedAt = finished
		s.downloading = false
		s.mu.Unlock()

		s.logger.WithFields(map[string]any{"error": runErr}).Errorf("Backup download failed")
	}
}
