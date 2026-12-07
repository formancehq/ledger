package backup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	backupinfra "github.com/formancehq/ledger/v3/internal/infra/backup"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func publicationTestJob(t *testing.T, expectedVersion string) (*raftcmdpb.BackupJob, *backupinfra.Manifest) {
	t.Helper()
	hash := sha256.Sum256([]byte("sst"))
	manifest := &backupinfra.Manifest{ExecutorNodeID: 7, Checkpoint: &backupinfra.CheckpointManifest{LastAppliedIndex: 100, LastLogSequence: 20, LastAuditSequence: 19, Files: map[string]backupinfra.CheckpointFile{"000010.sst": {Size: 3, Key: backupinfra.CheckpointFileKey("bucket", "000010.sst", hex.EncodeToString(hash[:]))}}}}
	data, err := json.Marshal(manifest)
	require.NoError(t, err)

	return &raftcmdpb.BackupJob{JobId: 42, Kind: raftcmdpb.BackupKind_BACKUP_KIND_FULL, Destination: &raftcmdpb.BackupDestination{BucketId: "bucket", Target: &raftcmdpb.BackupDestination_S3{S3: &raftcmdpb.S3BackupTarget{Bucket: "test"}}}, StartedAtAppliedIndex: 10, PublicationIntent: &raftcmdpb.BackupPublicationIntent{JobId: 42, ManifestJson: data, ExpectedManifestVersion: expectedVersion, FilesUploaded: 2}}, manifest
}

type checkpointGetStorage struct {
	*remoteStorage

	checkpointGets int
}

func (s *checkpointGetStorage) GetFile(ctx context.Context, key string) (io.ReadCloser, error) {
	if strings.HasPrefix(key, backupinfra.CheckpointPrefix("bucket")) {
		s.checkpointGets++
	}

	return s.remoteStorage.GetFile(ctx, key)
}

func TestPublicationRecoveryCompletesManifestAlreadyPublished(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	storage := newRemoteStorage()
	job, prepared := publicationTestJob(t, "")
	require.NoError(t, backupinfra.WriteManifest(ctx, storage, backupinfra.ManifestKey("bucket"), prepared))
	ctrl := gomock.NewController(t)
	proposer := NewMockProposer(ctrl)
	proposer.EXPECT().Propose(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, p *raftcmdpb.Proposal) error {
		complete := p.GetBatch().GetTechnicalUpdates()[0].GetBackupOrder().GetComplete()
		require.NotNil(t, complete)
		require.Equal(t, uint64(42), complete.GetJobId())
		require.Equal(t, uint64(100), complete.GetLastAppliedIndex())
		require.Equal(t, "B", complete.GetManifestVersion())

		return nil
	})
	c := NewCleanup(nil, proposer, nil, nil, logging.Testing())
	require.NoError(t, c.reconcilePublicationWithStorage(ctx, job, storage))
}

func TestPublishWithIntentCommitsBeforeManifestSwap(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	storage := &checkpointGetStorage{remoteStorage: newRemoteStorage()}
	job, prepared := publicationTestJob(t, "")
	for _, file := range prepared.Checkpoint.Files {
		require.NoError(t, storage.PutFile(ctx, file.Key, bytes.NewReader([]byte("sst")), 3))
	}
	ctrl := gomock.NewController(t)
	proposer := NewMockProposer(ctrl)
	proposer.EXPECT().Propose(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, p *raftcmdpb.Proposal) error {
		intent := p.GetBatch().GetTechnicalUpdates()[0].GetBackupOrder().GetPublishIntent()
		require.NotNil(t, intent)
		require.Equal(t, uint64(42), intent.GetJobId())
		require.Empty(t, intent.GetManifestJson())
		require.Len(t, intent.GetPreparedManifestSha256(), sha256.Size)
		require.Less(t, p.SizeVT(), 64<<20)
		preparedBytes, err := readPreparedManifest(ctx, storage, "bucket", intent.GetPreparedManifestKey(), intent.GetPreparedManifestSha256(), intent.GetPreparedManifestSize())
		require.NoError(t, err)
		require.Contains(t, string(preparedBytes), "000010.sst")
		_, _, err = backupinfra.ReadManifestVersioned(ctx, storage, backupinfra.ManifestKey("bucket"))
		require.NoError(t, err)
		reader, err := storage.GetFile(ctx, backupinfra.ManifestKey("bucket"))
		require.ErrorIs(t, err, backupinfra.ErrFileNotFound, "manifest must not exist before Raft intent")
		if reader != nil {
			_ = reader.Close()
		}

		return nil
	})
	o := NewOrchestrator(proposer, nil, logging.Testing(), 1, NewExecutorRegistry(), nil, nil)
	report := &remoteResult{Manifest: prepared, Result: &backupinfra.Result{FilesUploaded: 1}, StoreIncarnation: "node-7-store"}
	version, pending, err := o.publishWithIntent(ctx, storage, job.GetDestination(), &backupinfra.Manifest{}, "", 42, 7, report)
	require.NoError(t, err)
	require.True(t, pending)
	require.Equal(t, "B", version)
	published, _, err := backupinfra.ReadManifestVersioned(ctx, storage, backupinfra.ManifestKey("bucket"))
	require.NoError(t, err)
	require.Equal(t, uint64(7), published.ExecutorNodeID)
	require.Equal(t, len(prepared.Checkpoint.Files), storage.checkpointGets, "each object must be checked once before the Raft intent")
}

func TestLargePreparedManifestStaysOutsideRaftAndResult(t *testing.T) {
	storage := newRemoteStorage()
	job, manifest := publicationTestJob(t, "")
	manifest.Checkpoint.Timestamp = strings.Repeat("x", 65<<20)
	for _, file := range manifest.Checkpoint.Files {
		require.NoError(t, storage.PutFile(t.Context(), file.Key, bytes.NewReader([]byte("sst")), 3))
	}
	token := ExecutorLease{JobID: 42, StartIndex: 10, ExecutorNode: 7}
	require.NoError(t, writeRemoteResult(t.Context(), storage, "bucket", remoteResult{Token: token, Manifest: manifest, Result: &backupinfra.Result{FilesUploaded: 1}, StoreIncarnation: "node-7-store"}))
	reader, err := storage.GetFile(t.Context(), remoteObjectKey("bucket", token, "result.json"))
	require.NoError(t, err)
	resultBytes, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.NoError(t, reader.Close())
	require.Less(t, len(resultBytes), 64<<20)
	require.NotContains(t, string(resultBytes), `"manifest":`)
	report, err := readRemoteResult(t.Context(), storage, "bucket", token)
	require.NoError(t, err)
	require.Equal(t, manifest.Checkpoint.Timestamp, report.Manifest.Checkpoint.Timestamp)
	proposer := NewMockProposer(gomock.NewController(t))
	proposer.EXPECT().Propose(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, p *raftcmdpb.Proposal) error {
		intent := p.GetBatch().GetTechnicalUpdates()[0].GetBackupOrder().GetPublishIntent()
		require.NotNil(t, intent)
		require.Less(t, p.SizeVT(), 64<<20)
		require.Empty(t, intent.GetManifestJson())

		return nil
	})
	o := NewOrchestrator(proposer, nil, logging.Testing(), 1, NewExecutorRegistry(), nil, nil)
	_, _, err = o.publishWithIntent(t.Context(), storage, job.GetDestination(), &backupinfra.Manifest{}, "", 42, 7, report)
	require.NoError(t, err)
}

func TestPublicationRecoveryRejectsCorruptPreparedManifest(t *testing.T) {
	t.Parallel()
	storage := newRemoteStorage()
	job, manifest := publicationTestJob(t, "")
	data := job.GetPublicationIntent().GetManifestJson()
	key, digest, size, err := storePreparedManifest(t.Context(), storage, "bucket", data)
	require.NoError(t, err)
	job.PublicationIntent.ManifestJson = nil
	job.PublicationIntent.PreparedManifestKey = key
	job.PublicationIntent.PreparedManifestSha256 = digest
	job.PublicationIntent.PreparedManifestSize = size
	require.NoError(t, backupinfra.WriteManifest(t.Context(), storage, backupinfra.ManifestKey("bucket"), manifest))
	corrupt := bytes.Repeat([]byte("x"), len(data))
	require.NoError(t, storage.PutFile(t.Context(), key, bytes.NewReader(corrupt), int64(len(corrupt))))
	proposer := NewMockProposer(gomock.NewController(t))
	require.ErrorContains(t, NewCleanup(nil, proposer, nil, nil, logging.Testing()).reconcilePublicationWithStorage(t.Context(), job, storage), "SHA-256 mismatch")
}

func TestPublicationRecoveryCompletesReferencedManifest(t *testing.T) {
	t.Parallel()
	storage := newRemoteStorage()
	job, manifest := publicationTestJob(t, "")
	key, digest, size, err := storePreparedManifest(t.Context(), storage, "bucket", job.GetPublicationIntent().GetManifestJson())
	require.NoError(t, err)
	job.PublicationIntent.ManifestJson = nil
	job.PublicationIntent.PreparedManifestKey = key
	job.PublicationIntent.PreparedManifestSha256 = digest
	job.PublicationIntent.PreparedManifestSize = size
	require.NoError(t, backupinfra.WriteManifest(t.Context(), storage, backupinfra.ManifestKey("bucket"), manifest))
	proposer := NewMockProposer(gomock.NewController(t))
	proposer.EXPECT().Propose(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, p *raftcmdpb.Proposal) error {
		require.NotNil(t, p.GetBatch().GetTechnicalUpdates()[0].GetBackupOrder().GetComplete())

		return nil
	})
	require.NoError(t, NewCleanup(nil, proposer, nil, nil, logging.Testing()).reconcilePublicationWithStorage(t.Context(), job, storage))
}

func TestPublicationRecoveryFencesDelayedPreviousLeader(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	storage := newRemoteStorage()
	old := &backupinfra.Manifest{ExecutorNodeID: 3, Checkpoint: &backupinfra.CheckpointManifest{Files: map[string]backupinfra.CheckpointFile{"000009.sst": {Size: 2, Key: "bucket/data/000009.sst.hash"}}}}
	require.NoError(t, backupinfra.WriteManifest(ctx, storage, backupinfra.ManifestKey("bucket"), old))
	job, _ := publicationTestJob(t, "B")
	ctrl := gomock.NewController(t)
	proposer := NewMockProposer(ctrl)
	proposer.EXPECT().Propose(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, p *raftcmdpb.Proposal) error {
		fail := p.GetBatch().GetTechnicalUpdates()[0].GetBackupOrder().GetFail()
		require.NotNil(t, fail)
		require.Equal(t, "C", fail.GetFencedManifestVersion())
		require.Empty(t, fail.GetFencedManifestJson(), "the Raft order must stay bounded regardless of manifest size")

		return nil
	})
	c := NewCleanup(nil, proposer, nil, nil, logging.Testing())
	require.NoError(t, c.reconcilePublicationWithStorage(ctx, job, storage))
	fenced, version, err := backupinfra.ReadManifestVersioned(ctx, storage, backupinfra.ManifestKey("bucket"))
	require.NoError(t, err)
	require.Equal(t, "C", version)
	require.NotEmpty(t, fenced.PublicationFence)
	require.Equal(t, old.Checkpoint.Files, fenced.Checkpoint.Files)
	err = backupinfra.WriteManifestIfVersion(ctx, storage, backupinfra.ManifestKey("bucket"), &backupinfra.Manifest{}, "B")
	require.ErrorIs(t, err, backupinfra.ErrManifestVersionChanged, "delayed prior leader must be fenced")
}

func TestPublicationRecoveryFencedFailStaysBelowRaftFrame(t *testing.T) {
	storage := newRemoteStorage()
	old := &backupinfra.Manifest{Checkpoint: &backupinfra.CheckpointManifest{Timestamp: strings.Repeat("x", 65<<20)}}
	require.NoError(t, backupinfra.WriteManifest(t.Context(), storage, backupinfra.ManifestKey("bucket"), old))
	job, _ := publicationTestJob(t, "B")
	proposer := NewMockProposer(gomock.NewController(t))
	proposer.EXPECT().Propose(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, p *raftcmdpb.Proposal) error {
		require.NotNil(t, p.GetBatch().GetTechnicalUpdates()[0].GetBackupOrder().GetFail())
		require.Less(t, p.SizeVT(), 64<<20, "fenced failure must fit the peer frame despite a large previous manifest")

		return nil
	})
	require.NoError(t, NewCleanup(nil, proposer, nil, nil, logging.Testing()).reconcilePublicationWithStorage(t.Context(), job, storage))
}

func TestPublicationRecoveryFencesMissingFirstManifest(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	storage := newRemoteStorage()
	job, prepared := publicationTestJob(t, "")
	ctrl := gomock.NewController(t)
	proposer := NewMockProposer(ctrl)
	proposer.EXPECT().Propose(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, p *raftcmdpb.Proposal) error {
		require.NotNil(t, p.GetBatch().GetTechnicalUpdates()[0].GetBackupOrder().GetFail())

		return nil
	})
	c := NewCleanup(nil, proposer, nil, nil, logging.Testing())
	require.NoError(t, c.reconcilePublicationWithStorage(ctx, job, storage))
	fence, version, err := backupinfra.ReadManifestVersioned(ctx, storage, backupinfra.ManifestKey("bucket"))
	require.NoError(t, err)
	require.NotEmpty(t, version)
	require.Error(t, backupinfra.ValidateCheckpointOnlyManifest(fence), "a fence on a new chain is not a restore point")
	for _, file := range prepared.Checkpoint.Files {
		require.NoError(t, storage.PutFile(ctx, file.Key, bytes.NewReader([]byte("sst")), 3))
	}
	require.NoError(t, backupinfra.PublishPreparedBackup(ctx, storage, "bucket", fence, version, prepared, 7))
}
