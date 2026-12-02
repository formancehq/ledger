package grpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"

	ggrpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/application/check"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/node"
	"github.com/formancehq/ledger/v3/internal/proto/restorepb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

const (
	restoreStagingDir = "restore-staging"

	// defaultDownloadParallelism is the fallback when no --restore-download-parallelism
	// flag is provided. 16 saturates typical S3 throughput without flooding the
	// node's file descriptor budget or Pebble's open-files limit.
	defaultDownloadParallelism = 16

	// minDownloadParallelism / maxDownloadParallelism clamp the configured value
	// so a misconfigured operator cannot disable parallelism entirely or open
	// hundreds of concurrent S3 connections.
	minDownloadParallelism = 1
	maxDownloadParallelism = 64

	// maxRestoreManifestBytes caps how much of the manifest we read from
	// S3 into memory. A real Pebble backup manifest is JSON describing
	// one entry per file; even a 1 TB / 16 k SST backup is well under
	// a megabyte of JSON. 32 MiB keeps a huge margin without risking
	// OOM on a malicious or runaway upload.
	maxRestoreManifestBytes = 32 * 1024 * 1024

	// maxRestoreManifestFiles caps the number of file entries inside the
	// manifest. 100 k is generous (a 6 TB backup at 64 MiB/SST is ~100 k
	// files); larger uploads should be flagged at backup-time, not blindly
	// trusted in restore mode.
	maxRestoreManifestFiles = 100_000
)

// safeStagingName normalizes a manifest filename for use with the staging
// root. The os.Root operations enforce containment when files are created.
func safeStagingName(filename string) (string, error) {
	if filename == "" {
		return "", errors.New("manifest entry has empty filename")
	}

	osName := filepath.FromSlash(filename)

	if filepath.IsAbs(osName) {
		return "", fmt.Errorf("manifest entry %q is an absolute path", filename)
	}

	if !filepath.IsLocal(osName) {
		return "", fmt.Errorf("manifest entry %q escapes the staging directory", filename)
	}

	name := filepath.Clean(osName)
	if name == "." {
		return "", fmt.Errorf("manifest entry %q names the staging directory itself", filename)
	}

	return name, nil
}

// clampParallelism returns a download parallelism value within [min, max],
// substituting the default when v == 0.
func clampParallelism(v int) int {
	if v == 0 {
		v = defaultDownloadParallelism
	}

	if v < minDownloadParallelism {
		return minDownloadParallelism
	}

	if v > maxDownloadParallelism {
		return maxDownloadParallelism
	}

	return v
}

// RestoreServiceServerImpl implements the RestoreService gRPC server.
//
// The download phase is decoupled from the calling RPC context: StartDownloadBackup
// kicks off a background job and returns immediately, GetDownloadStatus exposes
// the running state, and CancelDownload aborts it. This avoids ingress / load
// balancer timeouts on multi-hour transfers (issue #349).
type RestoreServiceServerImpl struct {
	restorepb.UnimplementedRestoreServiceServer

	mu             sync.Mutex
	activeRequests sync.WaitGroup
	dataDir        string
	clusterID      string
	parallelism    int // effective per-job worker count, already clamped
	logger         logging.Logger
	lifetimeCtx    context.Context
	lifetimeCancel context.CancelFunc
	stopping       bool
	downloading    bool
	downloaded     bool
	validating     bool
	validated      bool
	// validationAttempted belongs to the current downloaded staging generation.
	// Once the operator requests Checker, only a successful run permits finalize.
	validationAttempted bool
	// sourceConfigChecked remains true for this staging handle after the first
	// finalize attempt. Preparation may commit its deletion before Flush fails.
	sourceConfigChecked bool
	// finalizing claims the staged generation before preparation and remains set
	// until publication and cleanup return. It is protected by mu.
	finalizing           bool
	finalizationObserver FinalizationObserver

	// job holds the single active download (if any). Only one job runs at a
	// time because the staging directory is a singleton. Successive Start
	// calls reject while a job is RUNNING and after a SUCCEEDED job — the
	// caller must Finalize or restart the server.
	//
	// A terminal job (SUCCEEDED / FAILED / CANCELED) stays in this field so
	// the client can still poll its final state via GetDownloadStatus.
	job *downloadJob

	// stagingStore is the read-write Pebble handle on the staging directory,
	// opened by the download job once the data is in place and the export
	// segments have been applied, and kept alive for the rest of the restore
	// lifecycle. ValidateRestore, PreviewRestore, and FinalizeRestore all
	// reuse it instead of re-opening the staging Pebble in the same process
	// — Pebble v2 forbids that (vfs/file_lock_unix.go: "lock held by current
	// process"), and even if it did not, repeatedly warming up the table
	// metadata for thousands of SSTs on a 1+ TB staging directory would be
	// gratuitously slow.
	stagingStore *dal.Store

	// storageFactory builds the backup.Storage used by a download job.
	// Production code leaves this nil (defaults to S3); tests inject a fake
	// to avoid touching live infrastructure.
	storageFactory storageFactory
}

// FinalizationEvent identifies a point in the finalization lifecycle.
type FinalizationEvent uint8

const (
	FinalizationClaimed FinalizationEvent = iota
	FinalizationPrepared
)

// FinalizationObserver receives lifecycle events synchronously. The default
// observer does nothing; tests can use one to coordinate concurrent requests.
type FinalizationObserver func(FinalizationEvent)

// RestoreServiceOption configures a restore service at construction.
type RestoreServiceOption func(*RestoreServiceServerImpl)

// WithFinalizationObserver sets the observer for finalization lifecycle events.
func WithFinalizationObserver(observer FinalizationObserver) RestoreServiceOption {
	return func(server *RestoreServiceServerImpl) {
		if observer != nil {
			server.finalizationObserver = observer
		}
	}
}

// NewRestoreServiceServer creates a new RestoreServiceServerImpl. parallelism
// caps concurrent S3 file downloads during the async download phase; 0 falls
// back to the default and out-of-range values are clamped to [1, 64].
func NewRestoreServiceServer(dataDir, clusterID string, parallelism int, logger logging.Logger, options ...RestoreServiceOption) *RestoreServiceServerImpl {
	lifetimeCtx, lifetimeCancel := context.WithCancel(context.Background())

	server := &RestoreServiceServerImpl{
		dataDir:              dataDir,
		clusterID:            clusterID,
		parallelism:          clampParallelism(parallelism),
		logger:               logger,
		lifetimeCtx:          lifetimeCtx,
		lifetimeCancel:       lifetimeCancel,
		finalizationObserver: func(FinalizationEvent) {},
	}
	for _, option := range options {
		option(server)
	}

	return server
}

// beginRequest admits a restore RPC while the service is running. The
// stopping check and WaitGroup registration share s.mu with BeginShutdown, so
// shutdown cannot observe zero requests and then race with a late Add.
func (s *RestoreServiceServerImpl) beginRequest() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.stopping {
		return status.Error(codes.Unavailable, "restore service is shutting down")
	}

	s.activeRequests.Add(1)

	return nil
}

func (s *RestoreServiceServerImpl) endRequest() {
	s.activeRequests.Done()
}

// BeginShutdown closes restore admission and cancels the application-owned
// context used by asynchronous downloads. It is idempotent and deliberately
// does not wait: restore mode calls it before stopping gRPC, then calls
// Shutdown after gRPC has stopped accepting requests.
func (s *RestoreServiceServerImpl) BeginShutdown() {
	s.mu.Lock()
	if s.stopping {
		s.mu.Unlock()

		return
	}

	s.stopping = true
	cancel := s.lifetimeCancel
	s.mu.Unlock()

	cancel()
}

// Shutdown joins every request admitted before BeginShutdown and the one
// asynchronous download job, then closes the retained staging store. Waiting
// happens without s.mu because job completion takes that mutex in finishJob.
//
// The join has no internal deadline: returning while a
// storage client is still unwinding would let later teardown outlive and race
// the application's restore resources. The production service runner calls
// Fx Stop with a context without a deadline. Shutdown also waits for synchronous
// storage-client initialization and filesystem cleanup to return. A caller that
// supplies its own Fx Stop deadline can return before teardown finishes.
func (s *RestoreServiceServerImpl) Shutdown() {
	s.BeginShutdown()
	s.activeRequests.Wait()

	s.mu.Lock()
	job := s.job
	s.mu.Unlock()

	if job != nil {
		<-job.done
	}

	s.mu.Lock()
	s.closeStagingStore()
	s.mu.Unlock()
}

func (s *RestoreServiceServerImpl) stagingDir() string {
	return filepath.Join(s.dataDir, restoreStagingDir)
}

// closeStagingStore closes the held staging handle, if any, and nils it out.
// Safe to call multiple times. Caller must hold s.mu.
func (s *RestoreServiceServerImpl) closeStagingStore() {
	if s.stagingStore == nil {
		return
	}

	if err := s.stagingStore.Close(); err != nil {
		s.logger.WithFields(map[string]any{"error": err}).Errorf("Failed to close staging store")
	}

	s.stagingStore = nil
	s.validated = false
}

// ValidateRestore runs integrity checks on the staged backup data.
func (s *RestoreServiceServerImpl) ValidateRestore(_ *restorepb.ValidateRestoreRequest, stream ggrpc.ServerStreamingServer[restorepb.ValidateRestoreEvent]) error {
	if err := s.beginRequest(); err != nil {
		return err
	}
	defer s.endRequest()

	s.mu.Lock()
	downloaded := s.downloaded
	store := s.stagingStore
	if downloaded && store != nil {
		if s.finalizing {
			s.mu.Unlock()

			return status.Error(codes.FailedPrecondition, "restore finalization is already running")
		}
		if s.validating {
			s.mu.Unlock()

			return status.Error(codes.FailedPrecondition, "restore validation is already running")
		}
		s.validating = true
		s.validationAttempted = true
		s.validated = false
	}
	s.mu.Unlock()

	if !downloaded || store == nil {
		return status.Error(codes.FailedPrecondition, "no backup downloaded; download a backup first")
	}

	validationPassed := false
	defer func() {
		s.mu.Lock()
		if s.stagingStore == store && s.downloaded {
			s.validated = validationPassed
		}
		s.validating = false
		s.mu.Unlock()
	}()

	// A complete staged checkpoint includes its source persisted config; the
	// checker independently reads the audit key from the staged store. The
	// destination may have a different operational cluster ID.
	persisted, err := query.ReadPersistedConfig(store)
	if err != nil {
		return internalGRPCError(stream.Context(), s.logger, fmt.Errorf("reading staged backup config: %w", err))
	}

	if persisted == nil {
		return status.Error(codes.FailedPrecondition, "staged backup has no persisted config; cannot validate audit chain")
	}

	attrs := attributes.New()
	// No cold reader on this path: it validates a staged backup store, so the
	// idempotency pass verifies against the full audit history.
	checker := check.NewChecker(store, attrs, s.logger)

	validationErrors := 0
	var sendErr error
	checkErr := checker.Check(stream.Context(), func(event *servicepb.CheckStoreEvent) {
		var restoreEvent restorepb.ValidateRestoreEvent

		switch t := event.GetType().(type) {
		case *servicepb.CheckStoreEvent_Progress:
			restoreEvent.Type = &restorepb.ValidateRestoreEvent_Progress{
				Progress: &restorepb.ValidateRestoreProgress{
					LogsChecked: t.Progress.GetLogsChecked(),
					TotalLogs:   t.Progress.GetTotalLogs(),
				},
			}
		case *servicepb.CheckStoreEvent_Error:
			validationErrors++
			restoreEvent.Type = &restorepb.ValidateRestoreEvent_Error{
				Error: &restorepb.ValidateRestoreError{
					Message: t.Error.GetMessage(),
				},
			}
		}

		if err := stream.Send(&restoreEvent); err != nil && sendErr == nil {
			sendErr = err
			s.logger.WithFields(map[string]any{"error": err}).Errorf("Failed to send validate event")
		}
	})
	if checkErr != nil {
		return checkErr
	}
	if sendErr != nil {
		return sendErr
	}
	if err := stream.Context().Err(); err != nil {
		return err
	}

	validationPassed = validationErrors == 0

	return nil
}

// PreviewRestore returns a summary of the staged backup data.
func (s *RestoreServiceServerImpl) PreviewRestore(ctx context.Context, _ *restorepb.PreviewRestoreRequest) (*restorepb.PreviewRestoreResponse, error) {
	if err := s.beginRequest(); err != nil {
		return nil, err
	}
	defer s.endRequest()

	s.mu.Lock()
	downloaded := s.downloaded
	store := s.stagingStore
	s.mu.Unlock()

	if !downloaded || store == nil {
		return nil, status.Error(codes.FailedPrecondition, "no backup downloaded; download a backup first")
	}
	lastAppliedIndex, err := query.ReadLastAppliedIndex(store)
	if err != nil {
		return nil, fmt.Errorf("getting last applied index: %w", err)
	}

	lastAppliedTimestamp, err := query.ReadLastAppliedTimestamp(store)
	if err != nil {
		return nil, fmt.Errorf("getting last applied timestamp: %w", err)
	}

	readHandle, handleErr := store.NewDirectReadHandle()
	if handleErr != nil {
		return nil, fmt.Errorf("creating read handle: %w", handleErr)
	}
	defer func() { _ = readHandle.Close() }()

	lastSequence, err := query.ReadLastSequence(readHandle)
	if err != nil {
		return nil, fmt.Errorf("getting last sequence: %w", err)
	}

	cursor, err := query.ReadLedgers(ctx, readHandle)
	if err != nil {
		return nil, fmt.Errorf("listing ledgers: %w", err)
	}

	defer func() { _ = cursor.Close() }()

	var ledgerNames []string

	for {
		ledger, err := cursor.Next()
		if errors.Is(err, io.EOF) {
			break
		}

		if err != nil {
			return nil, fmt.Errorf("iterating ledgers: %w", err)
		}

		ledgerNames = append(ledgerNames, ledger.GetName())
	}

	ledgerCount := len(ledgerNames)
	if uint64(ledgerCount) > math.MaxUint32 {
		return nil, status.Error(codes.ResourceExhausted, "ledger count exceeds restore preview capacity")
	}

	return &restorepb.PreviewRestoreResponse{
		LastAppliedIndex:     lastAppliedIndex,
		LastAppliedTimestamp: lastAppliedTimestamp,
		LastSequence:         lastSequence,
		LedgerCount:          uint32(ledgerCount), // #nosec G115 -- Count is nonnegative and bounded above.
		LedgerNames:          ledgerNames,
	}, nil
}

// FinalizeRestore prepares the staged backup (Global-zone resets) and commits it as the live data.
// Checker is optional unless validation was requested for this staging generation.
func (s *RestoreServiceServerImpl) FinalizeRestore(ctx context.Context, _ *restorepb.FinalizeRestoreRequest) (*restorepb.FinalizeRestoreResponse, error) {
	if err := s.beginRequest(); err != nil {
		return nil, err
	}
	defer s.endRequest()

	s.mu.Lock()
	downloaded := s.downloaded
	store := s.stagingStore
	validating := s.validating
	validated := s.validated
	validationAttempted := s.validationAttempted
	sourceConfigChecked := s.sourceConfigChecked
	if !downloaded || store == nil {
		s.mu.Unlock()

		return nil, status.Error(codes.FailedPrecondition, "no backup downloaded; download a backup first")
	}
	if validating {
		s.mu.Unlock()

		return nil, status.Error(codes.FailedPrecondition, "restore validation is still running")
	}
	if validationAttempted && !validated {
		s.mu.Unlock()

		return nil, status.Error(codes.FailedPrecondition, "requested restore validation has not passed")
	}
	if s.finalizing {
		s.mu.Unlock()

		return nil, status.Error(codes.FailedPrecondition, "restore finalization is already running")
	}
	s.finalizing = true
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.finalizing = false
		s.mu.Unlock()
	}()

	stagingDir := s.stagingDir()
	s.finalizationObserver(FinalizationClaimed)

	// A fresh checkpoint must carry its source config. Preparation deletes it
	// before flushing, so a failed flush must not make an in-process retry look
	// like an invalid initial download. Only this finalizer can mutate staging.
	if !sourceConfigChecked {
		persisted, err := query.ReadPersistedConfig(store)
		if err != nil {
			return nil, internalGRPCError(ctx, s.logger, fmt.Errorf("reading staged backup config: %w", err))
		}
		if persisted == nil {
			return nil, status.Error(codes.FailedPrecondition, "staged backup has no persisted config")
		}
		s.mu.Lock()
		s.sourceConfigChecked = true
		s.mu.Unlock()
	}

	// Prepare Global-zone keys (applied index pinned to the restore-genesis
	// index, cluster-local state reset) so the staged backup is restartable
	// on a fresh cluster.
	s.logger.Infof("Preparing backup for restore compatibility")

	if err := attributes.PrepareForBackup(store); err != nil {
		return nil, fmt.Errorf("preparing backup attributes: %w", err)
	}

	// Read metadata after backup preparation. We can do this directly on the same RW
	// handle — query.ReadLast* only need a PebbleGetter, which *dal.Store
	// satisfies in both RW and RO modes.
	lastAppliedIndex, err := query.ReadLastAppliedIndex(store)
	if err != nil {
		return nil, fmt.Errorf("getting last applied index: %w", err)
	}

	lastAppliedTimestamp, err := query.ReadLastAppliedTimestamp(store)
	if err != nil {
		return nil, fmt.Errorf("getting last applied timestamp: %w", err)
	}

	s.finalizationObserver(FinalizationPrepared)

	// Close the staging Pebble before the filesystem move. The hard-link
	// below would otherwise race with open FDs (SSTs, LOCK file) held by the
	// running DB. After Close, the staging dir is just a tree of files we
	// own.
	s.mu.Lock()
	s.closeStagingStore()
	s.mu.Unlock()

	// Move staging to checkpoint 0
	checkpointsDir := filepath.Join(s.dataDir, "checkpoints")
	if err := os.MkdirAll(checkpointsDir, 0o750); err != nil {
		return nil, fmt.Errorf("creating checkpoints directory: %w", err)
	}

	checkpointPath := filepath.Join(checkpointsDir, "0")
	if err := os.RemoveAll(checkpointPath); err != nil {
		return nil, fmt.Errorf("removing existing checkpoint 0: %w", err)
	}

	if err := dal.HardLink(stagingDir, checkpointPath); err != nil {
		return nil, fmt.Errorf("hard linking staging to checkpoint: %w", err)
	}

	// The marker is the restore's commit point, so it goes in only after the
	// checkpoint is in place: bootstrap plants the raft genesis snapshot at
	// the marker's boundary, which only describes THIS checkpoint's store.
	if err := node.WriteRestoredMarker(s.dataDir, node.RestoredMarker{
		LastAppliedIndex:     lastAppliedIndex,
		LastAppliedTimestamp: lastAppliedTimestamp,
	}); err != nil {
		// Roll the placement back: a checkpoint without its marker is a
		// half-state the freshness guards would refuse to retry against
		// (and the staging handle is already closed, so an in-process
		// retry cannot re-finalize either). Undone, a restore-mode
		// restart can run the download + finalize again.
		if rmErr := os.RemoveAll(checkpointPath); rmErr != nil {
			s.logger.WithFields(map[string]any{"error": rmErr}).
				Errorf("Failed to remove checkpoint after marker write failure; delete %s manually before retrying", checkpointPath)
		}

		return nil, err
	}

	// Remove staging directory
	if err := os.RemoveAll(stagingDir); err != nil {
		s.logger.WithFields(map[string]any{"error": err}).Errorf("Failed to remove staging directory")
	}

	s.logger.WithFields(map[string]any{
		"lastAppliedIndex":     lastAppliedIndex,
		"lastAppliedTimestamp": lastAppliedTimestamp,
	}).Infof("Restore finalized successfully. Restart the server without --restore to use restored data.")

	return &restorepb.FinalizeRestoreResponse{
		Message: fmt.Sprintf("Restore finalized (index=%d). Restart the server without --restore to use restored data.", lastAppliedIndex),
	}, nil
}

// RegisterRestoreService registers the RestoreService on a gRPC service registrar.
func RegisterRestoreService(registrar ggrpc.ServiceRegistrar, impl restorepb.RestoreServiceServer) {
	restorepb.RegisterRestoreServiceServer(registrar, impl)
}
