package backup

import (
	"bytes"
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	backupinfra "github.com/formancehq/ledger/v3/internal/infra/backup"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

type remoteStorage struct {
	mu       sync.Mutex
	objects  map[string][]byte
	versions map[string]int
}

func newRemoteStorage() *remoteStorage {
	return &remoteStorage{objects: map[string][]byte{}, versions: map[string]int{}}
}

func (s *remoteStorage) PutFile(_ context.Context, key string, data io.Reader, _ int64) error {
	body, err := io.ReadAll(data)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.objects[key] = body
	s.versions[key]++

	return nil
}
func (s *remoteStorage) GetFile(_ context.Context, key string) (io.ReadCloser, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	body, ok := s.objects[key]
	if !ok {
		return nil, backupinfra.ErrFileNotFound
	}

	return io.NopCloser(bytes.NewReader(body)), nil
}
func (s *remoteStorage) GetVersionedFile(ctx context.Context, key string) (io.ReadCloser, string, error) {
	reader, err := s.GetFile(ctx, key)
	if err != nil {
		return nil, "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	return reader, string(rune('A' + s.versions[key])), nil
}
func (s *remoteStorage) PutFileIfVersion(ctx context.Context, key string, data io.Reader, size int64, version string) error {
	s.mu.Lock()
	current := s.versions[key]
	s.mu.Unlock()
	if (version == "" && current != 0) || (version != "" && version != string(rune('A'+current))) {
		return backupinfra.ErrManifestVersionChanged
	}

	return s.PutFile(ctx, key, data, size)
}
func (s *remoteStorage) DeleteFile(_ context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.objects, key)

	return nil
}
func (s *remoteStorage) ListFiles(_ context.Context, prefix string) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var keys []string
	for key := range s.objects {
		if len(key) >= len(prefix) && key[:len(prefix)] == prefix {
			keys = append(keys, key)
		}
	}

	return keys, nil
}

type delayedPreparedRead struct {
	*remoteStorage

	delay     time.Duration
	onRead    func()
	readCount int
}

func (s *delayedPreparedRead) GetFile(ctx context.Context, key string) (io.ReadCloser, error) {
	if strings.Contains(key, "/remote-jobs/manifest-") {
		s.readCount++
		select {
		case <-time.After(s.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		s.onRead()
	}

	return s.remoteStorage.GetFile(ctx, key)
}

type flakyCoordinatorReads struct {
	*remoteStorage

	resultFailures     int
	resultBodyFailures int
	heartbeatFailures  int
	resultReads        int
	heartbeatReads     int
	reportAfterBeat    *remoteResult
}

func (s *flakyCoordinatorReads) GetFile(ctx context.Context, key string) (io.ReadCloser, error) {
	if strings.HasSuffix(key, ".result.json") {
		s.resultReads++
		if s.resultReads <= s.resultFailures {
			return nil, errors.New("temporary result GET failure")
		}
		if s.resultReads <= s.resultFailures+s.resultBodyFailures {
			return io.NopCloser(io.MultiReader(strings.NewReader("{"), failedResultBody{})), nil
		}
	}

	return s.remoteStorage.GetFile(ctx, key)
}

type failedResultBody struct{}

func (failedResultBody) Read([]byte) (int, error) {
	return 0, errors.New("temporary result body failure")
}

type flakyPreparedReads struct {
	*remoteStorage

	failGet bool
	reads   int
}

func (s *flakyPreparedReads) GetFile(ctx context.Context, key string) (io.ReadCloser, error) {
	if strings.Contains(key, "/remote-jobs/manifest-") {
		s.reads++
		if s.reads == 1 {
			if s.failGet {
				return nil, errors.New("temporary prepared manifest GET failure")
			}

			return io.NopCloser(io.MultiReader(strings.NewReader("{"), failedResultBody{})), nil
		}
	}

	return s.remoteStorage.GetFile(ctx, key)
}

func TestCoordinatorRetriesPreparedManifestAfterLeaseTakeover(t *testing.T) {
	t.Parallel()
	for _, failGet := range []bool{true, false} {
		t.Run(map[bool]string{true: "get", false: "body"}[failGet], func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				token := ExecutorLease{JobID: 42, StartIndex: 7, ExecutorNode: 2}
				storage := &flakyPreparedReads{remoteStorage: newRemoteStorage(), failGet: failGet}
				report := remoteResult{Token: token, Manifest: &backupinfra.Manifest{Checkpoint: &backupinfra.CheckpointManifest{Files: map[string]backupinfra.CheckpointFile{"CURRENT": {Size: 1, Key: "bucket-test/data/CURRENT.hash"}}}}}
				require.NoError(t, writeRemoteResult(t.Context(), storage.remoteStorage, "bucket-test", report))
				ref, err := readRemoteResultReference(t.Context(), storage.remoteStorage, "bucket-test", token)
				require.NoError(t, err)
				require.NoError(t, retryRemoteManifest(t.Context(), storage, "bucket-test", ref))
				require.NotNil(t, ref.Manifest)
				require.Equal(t, 2, storage.reads)
			})
		})
	}
}

func (s *flakyCoordinatorReads) GetVersionedFile(ctx context.Context, key string) (io.ReadCloser, string, error) {
	if strings.HasSuffix(key, ".heartbeat") {
		s.heartbeatReads++
		if s.heartbeatReads <= s.heartbeatFailures {
			return nil, "", errors.New("temporary heartbeat GET failure")
		}
		if s.reportAfterBeat != nil {
			if err := writeRemoteResult(ctx, s.remoteStorage, "bucket-test", *s.reportAfterBeat); err != nil {
				return nil, "", err
			}
			s.reportAfterBeat = nil
		}
	}

	return s.remoteStorage.GetVersionedFile(ctx, key)
}

func TestCoordinatorRetriesTransientRemoteReads(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"result", "result-body", "heartbeat"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				token := ExecutorLease{JobID: 42, StartIndex: 7, ExecutorNode: 2}
				report := remoteResult{Token: token, Result: &backupinfra.Result{LastAppliedIndex: 7}}
				storage := &flakyCoordinatorReads{remoteStorage: newRemoteStorage()}
				if kind == "result" || kind == "result-body" {
					if kind == "result" {
						storage.resultFailures = 1
					} else {
						storage.resultBodyFailures = 1
					}
					require.NoError(t, writeRemoteResult(t.Context(), storage.remoteStorage, "bucket-test", report))
				} else {
					storage.heartbeatFailures = 1
					storage.reportAfterBeat = &report
					require.NoError(t, writeHeartbeat(t.Context(), storage.remoteStorage, "bucket-test", token, 1))
				}
				registry := NewExecutorRegistry()
				require.True(t, registry.tryRegister(token.JobID))
				require.True(t, registry.PromoteRemote(token, remoteLeaseTimeout))
				o := NewOrchestrator(nil, nil, nil, logging.Testing(), 1, registry, nil, nil)
				got, err := o.awaitRemote(t.Context(), storage, "bucket-test", token)
				require.NoError(t, err)
				require.Equal(t, report.Result.LastAppliedIndex, got.Result.LastAppliedIndex)
				if kind == "result" || kind == "result-body" {
					require.Equal(t, 2, storage.resultReads)
				} else {
					require.Equal(t, 2, storage.heartbeatReads)
				}
			})
		})
	}
}

func TestCoordinatorRejectsMalformedWrongGenerationAndInvalidReferenceResults(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"malformed", "wrong-generation", "invalid-reference"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			token := ExecutorLease{JobID: 42, StartIndex: 7, ExecutorNode: 2}
			storage := newRemoteStorage()
			switch kind {
			case "malformed":
				require.NoError(t, storage.PutFile(t.Context(), remoteObjectKey("bucket-test", token, "result.json"), bytes.NewReader([]byte("{")), 1))
			case "invalid-reference":
				require.NoError(t, writeRemoteResult(t.Context(), storage, "bucket-test", remoteResult{Token: token, ManifestKey: "wrong-key", ManifestSHA256: bytes.Repeat([]byte{1}, 32), ManifestSize: 10}))
			default:
				require.NoError(t, writeRemoteResult(t.Context(), storage, "bucket-test", remoteResult{Token: ExecutorLease{JobID: 43, StartIndex: 7, ExecutorNode: 2}}))
				wrongKey := remoteObjectKey("bucket-test", ExecutorLease{JobID: 43, StartIndex: 7, ExecutorNode: 2}, "result.json")
				reader, err := storage.GetFile(t.Context(), wrongKey)
				require.NoError(t, err)
				body, err := io.ReadAll(reader)
				require.NoError(t, err)
				require.NoError(t, reader.Close())
				require.NoError(t, storage.PutFile(t.Context(), remoteObjectKey("bucket-test", token, "result.json"), bytes.NewReader(body), int64(len(body))))
			}
			registry := NewExecutorRegistry()
			require.True(t, registry.tryRegister(token.JobID))
			require.True(t, registry.PromoteRemote(token, remoteLeaseTimeout))
			o := NewOrchestrator(nil, nil, nil, logging.Testing(), 1, registry, nil, nil)
			_, err := o.awaitRemote(t.Context(), storage, "bucket-test", token)
			require.ErrorIs(t, err, errInvalidRemoteResult)
		})
	}
}

func TestCoordinatorTransientReadsStopAtLeaseExpiry(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		token := ExecutorLease{JobID: 42, StartIndex: 7, ExecutorNode: 2}
		storage := &flakyCoordinatorReads{remoteStorage: newRemoteStorage(), resultFailures: 1000, heartbeatFailures: 1000}
		registry := NewExecutorRegistry()
		require.True(t, registry.tryRegister(token.JobID))
		require.True(t, registry.PromoteRemote(token, remoteLeaseTimeout))
		o := NewOrchestrator(nil, nil, nil, logging.Testing(), 1, registry, nil, nil)
		start := time.Now()
		_, err := o.awaitRemote(t.Context(), storage, "bucket-test", token)
		require.ErrorContains(t, err, "heartbeat timed out after storage read failure")
		require.GreaterOrEqual(t, time.Since(start), remoteLeaseTimeout)
		require.LessOrEqual(t, storage.resultReads, 1+int(remoteLeaseTimeout/remotePollInterval))
	})
}

type remoteJobState struct {
	mu  sync.Mutex
	job *raftcmdpb.BackupJob
}

type blockedAppliedWaiter struct {
	entered chan uint64
	release chan struct{}
}

func (w *blockedAppliedWaiter) WaitForApplied(ctx context.Context, index uint64) error {
	w.entered <- index
	select {
	case <-w.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestRemoteWorkerWaitsForDurableStart(t *testing.T) {
	t.Parallel()
	dst := testDestination()
	storage := newRemoteStorage()
	token := ExecutorLease{JobID: 42, StartIndex: 7, ExecutorNode: 2}
	waiter := &blockedAppliedWaiter{entered: make(chan uint64, 1), release: make(chan struct{})}
	worker := NewWorker(nil, nil, waiter, newTempStore(t), newTempReadIndex(t), logging.Testing(), 2)
	job := &raftcmdpb.BackupJob{JobId: token.JobID, Destination: dst, RemoteExecution: true}
	done := make(chan struct{})
	go func() {
		defer close(done)
		worker.executeWithStorage(t.Context(), job, token, storage)
	}()
	require.Equal(t, token.StartIndex, <-waiter.entered)
	_, err := storage.GetFile(t.Context(), remoteObjectKey(dst.GetBucketId(), token, "heartbeat"))
	require.ErrorIs(t, err, backupinfra.ErrFileNotFound, "readiness must not renew the remote lease")
	result, err := readRemoteResult(t.Context(), storage, dst.GetBucketId(), token)
	require.NoError(t, err)
	require.Nil(t, result, "checkpoint must not start while Start is uncommitted")
	close(waiter.release)
	<-done
	result, err = readRemoteResult(t.Context(), storage, dst.GetBucketId(), token)
	require.NoError(t, err)
	require.NotNil(t, result)
	require.Empty(t, result.Error)
	require.NotNil(t, result.Manifest)
	require.NotNil(t, result.Manifest.Checkpoint.ReadIndex)
	require.NotEmpty(t, result.Manifest.Checkpoint.ReadIndex.Files)
}

func TestRemoteWorkerPreparesPrimaryOnlyWhenReadProjectionFails(t *testing.T) {
	t.Parallel()
	dst := testDestination()
	storage := newRemoteStorage()
	token := ExecutorLease{JobID: 42, StartIndex: 7, ExecutorNode: 2}
	waiter := &blockedAppliedWaiter{entered: make(chan uint64, 1), release: make(chan struct{})}
	close(waiter.release)
	rs := newTempReadIndex(t)
	rs.SetReadProjectionFailed()
	worker := NewWorker(nil, nil, waiter, newTempStore(t), rs, logging.Testing(), 2)
	job := &raftcmdpb.BackupJob{JobId: token.JobID, Destination: dst, RemoteExecution: true}
	worker.executeWithStorage(t.Context(), job, token, storage)

	report, err := readRemoteResult(t.Context(), storage, dst.GetBucketId(), token)
	require.NoError(t, err)
	require.NotNil(t, report)
	require.Empty(t, report.Error)
	require.NotEmpty(t, report.ManifestKey)
	require.NotNil(t, report.Result)
	require.NotNil(t, report.Manifest)
	require.NotNil(t, report.Manifest.Checkpoint)
	require.NotEmpty(t, report.Manifest.Checkpoint.Files)
	require.Nil(t, report.Manifest.Checkpoint.ReadIndex)
}

func TestFollowerOnlyStartsExplicitRemoteJob(t *testing.T) {
	t.Parallel()
	job := &raftcmdpb.BackupJob{JobId: 42, Destination: testDestination(), ExecutorNodeId: 2, StartedAtAppliedIndex: 7}
	require.False(t, assignedRemoteJob(job, 2), "a former leader must not restart its local job as a follower")
	job.RemoteExecution = true
	require.True(t, assignedRemoteJob(job, 2), "a follower can start from Raft without an assignment object")
	require.False(t, assignedRemoteJob(job, 3), "only the named executor may start")
	job.Destination = &raftcmdpb.BackupDestination{BucketId: "bucket-test", Target: &raftcmdpb.BackupDestination_Azure{
		Azure: &raftcmdpb.AzureBackupTarget{AccountName: "account", Container: "container"},
	}}
	require.True(t, assignedRemoteJob(job, 2), "ambient Azure credentials must not prevent follower execution")
}

func TestRetryStorageForJobAfterTransientInitializationFailure(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		want := newRemoteStorage()
		attempts := 0
		storage, err := retryStorageForJob(context.Background(), &raftcmdpb.BackupJob{}, func(*raftcmdpb.BackupJob) (backupinfra.Storage, error) {
			attempts++
			if attempts == 1 {
				return nil, errors.New("temporary credential lookup failure")
			}

			return want, nil
		})
		require.NoError(t, err)
		require.Same(t, want, storage)
		require.Equal(t, 2, attempts)
	})
}

func TestRetryStorageForJobStopsAfterBoundOrCancellation(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		attempts := 0
		failure := errors.New("invalid provider configuration")
		_, err := retryStorageForJob(context.Background(), &raftcmdpb.BackupJob{}, func(*raftcmdpb.BackupJob) (backupinfra.Storage, error) {
			attempts++

			return nil, failure
		})
		require.ErrorIs(t, err, failure)
		require.Equal(t, remoteStorageInitAttempts, attempts)

		ctx, cancel := context.WithCancel(context.Background())
		attempts = 0
		_, err = retryStorageForJob(ctx, &raftcmdpb.BackupJob{}, func(*raftcmdpb.BackupJob) (backupinfra.Storage, error) {
			attempts++
			cancel()

			return nil, failure
		})
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, 1, attempts)
	})
}

func TestRemoteWorkerReadinessTimeoutReportsFailureWithoutHeartbeat(t *testing.T) {
	t.Parallel()
	dst := testDestination()
	storage := newRemoteStorage()
	token := ExecutorLease{JobID: 43, StartIndex: 8, ExecutorNode: 2}
	waiter := &blockedAppliedWaiter{entered: make(chan uint64, 1), release: make(chan struct{})}
	worker := NewWorker(nil, nil, waiter, newTempStore(t), newTempReadIndex(t), logging.Testing(), 2)
	worker.readinessTimeout = 20 * time.Millisecond
	job := &raftcmdpb.BackupJob{JobId: token.JobID, Destination: dst, RemoteExecution: true}
	done := make(chan struct{})
	go func() {
		defer close(done)
		worker.executeWithStorage(t.Context(), job, token, storage)
	}()
	require.Equal(t, token.StartIndex, <-waiter.entered)
	<-done
	result, err := readRemoteResult(t.Context(), storage, dst.GetBucketId(), token)
	require.NoError(t, err)
	require.NotNil(t, result)
	require.Contains(t, result.Error, "waiting for durable backup Start: context deadline exceeded")
	_, err = storage.GetFile(t.Context(), remoteObjectKey(dst.GetBucketId(), token, "heartbeat"))
	require.ErrorIs(t, err, backupinfra.ErrFileNotFound)
}

func (s *remoteJobState) ActiveByDestination(*raftcmdpb.BackupDestination) *raftcmdpb.BackupJob {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.job == nil {
		return nil
	}

	return s.job.CloneVT()
}
func (s *remoteJobState) ForEachActive(fn func(*raftcmdpb.BackupJob)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.job != nil {
		fn(s.job)
	}
}
func (s *remoteJobState) StatusByStartIndex(startIndex uint64) *raftcmdpb.BackupJob {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.job == nil || s.job.GetStartedAtAppliedIndex() != startIndex {
		return nil
	}

	return s.job.CloneVT()
}
func (*remoteJobState) PublishedByDestination(*raftcmdpb.BackupDestination) *raftcmdpb.BackupPublishedCheckpoint {
	return nil
}

type remoteProposer struct {
	state            *remoteJobState
	storage          *remoteStorage
	bucketID         string
	manifest         *backupinfra.Manifest
	result           *backupinfra.Result
	orders           []*raftcmdpb.BackupOrder
	requirements     [][]uint32
	remoteError      string
	storeIncarnation string
	onStart          func(*raftcmdpb.BackupOrderStart)
}

func (p *remoteProposer) Propose(ctx context.Context, cmd *raftcmdpb.Proposal) error {
	order := extractBackupOrder(cmd)
	p.orders = append(p.orders, order)
	p.requirements = append(p.requirements, slices.Clone(cmd.GetRequiredCapabilities()))
	if start := order.GetStart(); start != nil {
		p.state.mu.Lock()
		p.state.job = &raftcmdpb.BackupJob{JobId: start.GetJobId(), Destination: start.GetDestination(), ExecutorNodeId: start.GetExecutorNodeId(), RemoteExecution: start.GetRemoteExecution(), StartedAtAppliedIndex: 7}
		p.state.mu.Unlock()
		token := ExecutorLease{JobID: start.GetJobId(), StartIndex: 7, ExecutorNode: start.GetExecutorNodeId()}
		if start.GetExecutorNodeId() != 1 {
			if p.onStart != nil {
				p.onStart(start)

				return nil
			}

			return writeRemoteResult(ctx, p.storage, p.bucketID, remoteResult{Token: token, Manifest: p.manifest, Result: p.result, Error: p.remoteError, StoreIncarnation: p.storeIncarnation})
		}

		return nil
	}
	if order.GetComplete() != nil || order.GetFail() != nil {
		p.state.mu.Lock()
		p.state.job = nil
		p.state.mu.Unlock()
	}

	return nil
}

func TestRemoteFailureRecordsFailureWithoutRetry(t *testing.T) {
	t.Parallel()
	dst := testDestination()
	storage := newRemoteStorage()
	previous := &backupinfra.Manifest{ExecutorNodeID: 2}
	require.NoError(t, backupinfra.WriteManifest(context.Background(), storage, backupinfra.ManifestKey(dst.GetBucketId()), previous))
	state := &remoteJobState{}
	proposer := &remoteProposer{state: state, storage: storage, bucketID: dst.GetBucketId(), remoteError: "executor failed"}
	o := NewOrchestrator(proposer, newTempStore(t), newTempReadIndex(t), logging.Testing(), 1, NewExecutorRegistry(), state, func() []uint64 { return []uint64{1, 2} }, testCredentialCipher(t))
	o.OnLeadershipChange(true)
	credentials := &raftcmdpb.BackupCredentials{Provider: &raftcmdpb.BackupCredentials_S3{S3: &raftcmdpb.S3BackupCredentials{AccessKeyId: "key", SecretAccessKey: "secret"}}}
	result, err := o.RunBackup(context.Background(), dst, storage, credentials)
	require.ErrorContains(t, err, "executor failed")
	require.Nil(t, result)
	require.Len(t, proposer.orders, 2)
	require.Equal(t, uint64(2), proposer.orders[0].GetStart().GetExecutorNodeId())
	require.Empty(t, proposer.requirements[0])
	opened, err := o.credentialCipher.open(proposer.orders[0].GetStart().GetJobId(), proposer.orders[0].GetStart().GetCredentials())
	require.NoError(t, err)
	require.Equal(t, "key", opened.GetS3().GetAccessKeyId())
	require.NotNil(t, proposer.orders[1].GetFail())
	require.Contains(t, proposer.orders[1].GetFail().GetMessage(), "executor failed")
	manifest, err := backupinfra.ReadManifest(context.Background(), storage, backupinfra.ManifestKey(dst.GetBucketId()))
	require.NoError(t, err)
	require.Equal(t, uint64(2), manifest.ExecutorNodeID)
}

func TestStartFullSurvivesCallerCancellationUntilLeadershipLoss(t *testing.T) {
	t.Parallel()
	dst := testDestination()
	storage := newRemoteStorage()
	previous := &backupinfra.Manifest{ExecutorNodeID: 2}
	require.NoError(t, backupinfra.WriteManifest(t.Context(), storage, backupinfra.ManifestKey(dst.GetBucketId()), previous))
	state := &remoteJobState{}
	proposer := &remoteProposer{state: state, storage: storage, bucketID: dst.GetBucketId(), onStart: func(*raftcmdpb.BackupOrderStart) {}}
	registry := NewExecutorRegistry()
	o := NewOrchestrator(proposer, newTempStore(t), newTempReadIndex(t), logging.Testing(), 1, registry, state, func() []uint64 { return []uint64{1, 2} })
	o.OnLeadershipChange(true)
	t.Cleanup(func() { o.OnLeadershipChange(false) })
	ctx, cancel := context.WithCancel(t.Context())
	job, err := o.StartBackup(ctx, dst, storage, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(7), job.GetStartedAtAppliedIndex())
	cancel()
	require.Eventually(t, func() bool { return registry.IsAliveJob(job) }, time.Second, time.Millisecond,
		"cancelling the initiating RPC must leave the committed backup running")
	o.OnLeadershipChange(false)
	require.Eventually(t, func() bool { return !registry.IsAliveJob(job) }, time.Second, time.Millisecond,
		"leadership loss must cancel the detached backup")
}

func TestStartFullContinuesWhenCallerDisconnectsDuringStart(t *testing.T) {
	t.Parallel()
	dst := testDestination()
	storage := newRemoteStorage()
	require.NoError(t, backupinfra.WriteManifest(t.Context(), storage, backupinfra.ManifestKey(dst.GetBucketId()), &backupinfra.Manifest{ExecutorNodeID: 2}))
	state := &remoteJobState{}
	ctx, cancel := context.WithCancel(t.Context())
	proposer := &remoteProposer{state: state, storage: storage, bucketID: dst.GetBucketId(), onStart: func(*raftcmdpb.BackupOrderStart) { cancel() }}
	registry := NewExecutorRegistry()
	o := NewOrchestrator(proposer, newTempStore(t), newTempReadIndex(t), logging.Testing(), 1, registry, state, func() []uint64 { return []uint64{1, 2} })
	o.OnLeadershipChange(true)
	t.Cleanup(func() { o.OnLeadershipChange(false) })
	_, _ = o.StartBackup(ctx, dst, storage, nil) // The response can race with the caller's cancellation.
	job := state.ActiveByDestination(dst)
	require.NotNil(t, job, "Start must commit even when the caller disconnects during proposal")
	require.Eventually(t, func() bool { return registry.IsAliveJob(job) }, time.Second, time.Millisecond)
	o.OnLeadershipChange(false)
	require.Eventually(t, func() bool { return !registry.IsAliveJob(job) }, time.Second, time.Millisecond)
}

func TestRemoteBackupWithoutCredentialKeyFailsBeforeRaft(t *testing.T) {
	t.Parallel()
	proposer := &remoteProposer{}
	o := NewOrchestrator(proposer, nil, nil, logging.Testing(), 1, NewExecutorRegistry(), nil, nil)
	o.OnLeadershipChange(true)
	credentials := &raftcmdpb.BackupCredentials{Provider: &raftcmdpb.BackupCredentials_S3{S3: &raftcmdpb.S3BackupCredentials{AccessKeyId: "canary", SecretAccessKey: "secret"}}}
	_, err := o.runBackupOnce(t.Context(), testDestination(), nil, nil, nil, "", 2, credentials)
	require.ErrorContains(t, err, "--backup-credentials-key")
	require.Empty(t, proposer.orders, "plaintext credentials must never reach Raft")
}

func TestRemovedBackupExecutorSelectsLeader(t *testing.T) {
	t.Parallel()
	dst := testDestination()
	storage := newRemoteStorage()
	require.NoError(t, backupinfra.WriteManifest(t.Context(), storage, backupinfra.ManifestKey(dst.GetBucketId()), &backupinfra.Manifest{ExecutorNodeID: 2}))
	state := &remoteJobState{}
	proposer := &remoteProposer{state: state, storage: storage, bucketID: dst.GetBucketId(), remoteError: "removed executor must not start"}
	o := NewOrchestrator(proposer, newTempStore(t), newTempReadIndex(t), logging.Testing(), 1, NewExecutorRegistry(), state, func() []uint64 { return []uint64{1} })
	o.OnLeadershipChange(true)
	result, err := o.RunBackup(t.Context(), dst, storage, nil)
	require.NoError(t, err)
	require.NotNil(t, result)
	require.NotEmpty(t, proposer.orders)
	require.Equal(t, uint64(1), proposer.orders[0].GetStart().GetExecutorNodeId())
	manifest, err := backupinfra.ReadManifest(t.Context(), storage, backupinfra.ManifestKey(dst.GetBucketId()))
	require.NoError(t, err)
	require.Equal(t, uint64(1), manifest.ExecutorNodeID)
	require.NotNil(t, manifest.Checkpoint.ReadIndex)
	require.NotEmpty(t, manifest.Checkpoint.ReadIndex.Files)
}

func TestStalledRemoteStartRecordsFailureWithoutClientDeadline(t *testing.T) {
	t.Parallel()
	dst := testDestination()
	storage := newRemoteStorage()
	require.NoError(t, backupinfra.WriteManifest(t.Context(), storage, backupinfra.ManifestKey(dst.GetBucketId()), &backupinfra.Manifest{ExecutorNodeID: 2}))
	waiter := &blockedAppliedWaiter{entered: make(chan uint64, 1), release: make(chan struct{})}
	worker := NewWorker(nil, nil, waiter, newTempStore(t), newTempReadIndex(t), logging.Testing(), 2)
	worker.readinessTimeout = 20 * time.Millisecond
	workerDone := make(chan struct{})
	state := &remoteJobState{}
	proposer := &remoteProposer{state: state, storage: storage, bucketID: dst.GetBucketId()}
	proposer.onStart = func(start *raftcmdpb.BackupOrderStart) {
		token := ExecutorLease{JobID: start.GetJobId(), StartIndex: 7, ExecutorNode: 2}
		job := &raftcmdpb.BackupJob{JobId: token.JobID, Destination: dst, RemoteExecution: true}
		go func() {
			defer close(workerDone)
			worker.executeWithStorage(t.Context(), job, token, storage)
		}()
	}
	o := NewOrchestrator(proposer, newTempStore(t), newTempReadIndex(t), logging.Testing(), 1, NewExecutorRegistry(), state, nil)
	o.OnLeadershipChange(true)
	result, err := o.RunBackup(t.Context(), dst, storage, nil)
	require.Error(t, err)
	require.Nil(t, result)
	<-workerDone
	require.Len(t, proposer.orders, 2)
	require.Equal(t, uint64(2), proposer.orders[0].GetStart().GetExecutorNodeId())
	require.NotNil(t, proposer.orders[1].GetFail())
}

func TestRemoteBackupPublishesAfterFollowerResult(t *testing.T) {
	t.Parallel()
	dst := testDestination()
	storage := newRemoteStorage()
	hash := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	key := backupinfra.CheckpointFileKey(dst.GetBucketId(), "000010.sst", hash)
	require.NoError(t, storage.PutFile(context.Background(), key, bytes.NewReader(nil), 0))
	manifest := &backupinfra.Manifest{Checkpoint: &backupinfra.CheckpointManifest{LastAppliedIndex: 7, Files: map[string]backupinfra.CheckpointFile{"000010.sst": {Key: key, Size: 0}}}}
	result := &backupinfra.Result{LastAppliedIndex: 7, TotalFiles: 1}
	state := &remoteJobState{}
	proposer := &remoteProposer{state: state, storage: storage, bucketID: dst.GetBucketId(), manifest: manifest, result: result, storeIncarnation: "incarnation"}
	o := NewOrchestrator(proposer, nil, nil, logging.Testing(), 1, NewExecutorRegistry(), state, nil, testCredentialCipher(t))
	o.OnLeadershipChange(true)
	credentials := &raftcmdpb.BackupCredentials{Provider: &raftcmdpb.BackupCredentials_S3{S3: &raftcmdpb.S3BackupCredentials{AccessKeyId: "key", SecretAccessKey: "secret"}}}
	got, err := o.runBackupOnce(context.Background(), dst, storage, storage, &backupinfra.Manifest{}, "", 2, credentials)
	require.NoError(t, err)
	require.Equal(t, result, got)
	require.Len(t, proposer.orders, 3)
	require.Equal(t, uint64(2), proposer.orders[0].GetStart().GetExecutorNodeId())
	require.True(t, proposer.orders[0].GetStart().GetRemoteExecution())
	require.Empty(t, proposer.requirements[0])
	opened, err := o.credentialCipher.open(proposer.orders[0].GetStart().GetJobId(), proposer.orders[0].GetStart().GetCredentials())
	require.NoError(t, err)
	require.Equal(t, "key", opened.GetS3().GetAccessKeyId())
	require.Equal(t, "secret", opened.GetS3().GetSecretAccessKey())
	require.NotNil(t, proposer.orders[1].GetPublishIntent())
	require.NotNil(t, proposer.orders[2].GetComplete())
	token := ExecutorLease{JobID: proposer.orders[0].GetStart().GetJobId(), StartIndex: 7, ExecutorNode: 2}
	_, err = storage.GetFile(context.Background(), remoteObjectKey(dst.GetBucketId(), token, "assignment"))
	require.ErrorIs(t, err, backupinfra.ErrFileNotFound)
	published, err := backupinfra.ReadManifest(context.Background(), storage, backupinfra.ManifestKey(dst.GetBucketId()))
	require.NoError(t, err)
	require.Equal(t, uint64(2), published.ExecutorNodeID)
	keys, err := storage.ListFiles(context.Background(), dst.GetBucketId()+"/")
	require.NoError(t, err)
	require.True(t, slices.Contains(keys, key), "publishing must not prune checkpoint objects")
}

func TestCoordinatorOwnsLeaseDuringSlowPreparedManifestRead(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		dst := testDestination()
		base := newRemoteStorage()
		hash := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
		key := backupinfra.CheckpointFileKey(dst.GetBucketId(), "000010.sst", hash)
		require.NoError(t, base.PutFile(t.Context(), key, bytes.NewReader(nil), 0))
		manifest := &backupinfra.Manifest{Checkpoint: &backupinfra.CheckpointManifest{LastAppliedIndex: 7, Files: map[string]backupinfra.CheckpointFile{"000010.sst": {Key: key, Size: 0}}}}
		result := &backupinfra.Result{LastAppliedIndex: 7, TotalFiles: 1}
		state := &remoteJobState{}
		registry := NewExecutorRegistry()
		storage := &delayedPreparedRead{remoteStorage: base, delay: remoteLeaseTimeout + time.Second}
		storage.onRead = func() {
			job := state.ActiveByDestination(dst)
			require.NotNil(t, job)
			require.True(t, registry.IsAliveJob(job), "coordinator must own the job after the follower lease expires")
		}
		proposer := &remoteProposer{state: state, storage: base, bucketID: dst.GetBucketId(), manifest: manifest, result: result, storeIncarnation: "incarnation"}
		o := NewOrchestrator(proposer, nil, nil, logging.Testing(), 1, registry, state, nil)
		o.OnLeadershipChange(true)
		got, err := o.runBackupOnce(t.Context(), dst, storage, storage, &backupinfra.Manifest{}, "", 2, nil)
		require.NoError(t, err)
		require.Equal(t, result, got)
		require.Equal(t, 1, storage.readCount)
		require.Len(t, proposer.orders, 3)
		require.NotNil(t, proposer.orders[1].GetPublishIntent())
		require.NotNil(t, proposer.orders[2].GetComplete())
	})
}

func TestCoordinatorPublishesAfterTransientPreparedManifestRead(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		dst := testDestination()
		base := newRemoteStorage()
		hash := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
		key := backupinfra.CheckpointFileKey(dst.GetBucketId(), "000010.sst", hash)
		require.NoError(t, base.PutFile(t.Context(), key, bytes.NewReader(nil), 0))
		manifest := &backupinfra.Manifest{Checkpoint: &backupinfra.CheckpointManifest{LastAppliedIndex: 7, Files: map[string]backupinfra.CheckpointFile{"000010.sst": {Key: key, Size: 0}}}}
		result := &backupinfra.Result{LastAppliedIndex: 7, TotalFiles: 1}
		state := &remoteJobState{}
		registry := NewExecutorRegistry()
		storage := &flakyPreparedReads{remoteStorage: base, failGet: true}
		proposer := &remoteProposer{state: state, storage: base, bucketID: dst.GetBucketId(), manifest: manifest, result: result, storeIncarnation: "incarnation"}
		o := NewOrchestrator(proposer, nil, nil, logging.Testing(), 1, registry, state, nil)
		o.OnLeadershipChange(true)
		got, err := o.runBackupOnce(t.Context(), dst, storage, storage, &backupinfra.Manifest{}, "", 2, nil)
		require.NoError(t, err)
		require.Equal(t, result, got)
		require.Equal(t, 2, storage.reads, "the coordinator retries the failed prepared-manifest GET after lease takeover")
		require.Len(t, proposer.orders, 3)
		require.NotNil(t, proposer.orders[1].GetPublishIntent())
		require.NotNil(t, proposer.orders[2].GetComplete())
		published, err := backupinfra.ReadManifest(t.Context(), base, backupinfra.ManifestKey(dst.GetBucketId()))
		require.NoError(t, err)
		require.Equal(t, result.LastAppliedIndex, published.Checkpoint.LastAppliedIndex)
	})
}

func TestAzureRemoteStartCarriesTypedCredentials(t *testing.T) {
	t.Parallel()
	dst := &raftcmdpb.BackupDestination{BucketId: "bucket-test", Target: &raftcmdpb.BackupDestination_Azure{
		Azure: &raftcmdpb.AzureBackupTarget{AccountName: "account", Container: "container"},
	}}
	storage := newRemoteStorage()
	require.NoError(t, backupinfra.WriteManifest(t.Context(), storage, backupinfra.ManifestKey(dst.GetBucketId()), &backupinfra.Manifest{ExecutorNodeID: 2}))
	hash := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	key := backupinfra.CheckpointFileKey(dst.GetBucketId(), "000010.sst", hash)
	require.NoError(t, storage.PutFile(t.Context(), key, bytes.NewReader(nil), 0))
	manifest := &backupinfra.Manifest{Checkpoint: &backupinfra.CheckpointManifest{LastAppliedIndex: 7,
		Files: map[string]backupinfra.CheckpointFile{"000010.sst": {Key: key, Size: 0}}}}
	state := &remoteJobState{}
	proposer := &remoteProposer{state: state, storage: storage, bucketID: dst.GetBucketId(), manifest: manifest,
		result: &backupinfra.Result{LastAppliedIndex: 7, TotalFiles: 1}, storeIncarnation: "incarnation"}
	o := NewOrchestrator(proposer, nil, nil, logging.Testing(), 1, NewExecutorRegistry(), state, nil, testCredentialCipher(t))
	o.OnLeadershipChange(true)
	credentials := &raftcmdpb.BackupCredentials{Provider: &raftcmdpb.BackupCredentials_Azure{
		Azure: &raftcmdpb.AzureBackupCredentials{AccountKey: "azure-key"},
	}}
	_, err := o.RunBackup(t.Context(), dst, storage, credentials)
	require.NoError(t, err)
	opened, err := o.credentialCipher.open(proposer.orders[0].GetStart().GetJobId(), proposer.orders[0].GetStart().GetCredentials())
	require.NoError(t, err)
	require.Equal(t, "azure-key", opened.GetAzure().GetAccountKey())
	require.Empty(t, proposer.requirements[0])
}

func TestRemoteBackupRejectsCheckpointBeforeStart(t *testing.T) {
	t.Parallel()
	dst := testDestination()
	storage := newRemoteStorage()
	state := &remoteJobState{}
	proposer := &remoteProposer{
		state: state, storage: storage, bucketID: dst.GetBucketId(),
		manifest: &backupinfra.Manifest{Checkpoint: &backupinfra.CheckpointManifest{LastAppliedIndex: 6}},
		result:   &backupinfra.Result{LastAppliedIndex: 6},
	}
	o := NewOrchestrator(proposer, nil, nil, logging.Testing(), 1, NewExecutorRegistry(), state, nil)
	o.OnLeadershipChange(true)
	_, err := o.runBackupOnce(t.Context(), dst, storage, storage, &backupinfra.Manifest{}, "", 2, nil)
	require.ErrorContains(t, err, "does not cover durable Start index 7")
	require.Len(t, proposer.orders, 2)
	require.NotNil(t, proposer.orders[1].GetFail())
	_, err = backupinfra.ReadManifest(t.Context(), storage, backupinfra.ManifestKey(dst.GetBucketId()))
	require.ErrorIs(t, err, backupinfra.ErrFileNotFound)
}
