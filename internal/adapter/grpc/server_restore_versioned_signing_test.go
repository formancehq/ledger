package grpc

import (
	"bytes"
	"context"
	"io"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/application/check"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/crypto/keystore"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/backup"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/commands"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/restorepb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/proto/signaturepb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

type versionedSigningBackupStorage struct {
	mu    sync.Mutex
	files map[string][]byte
}

func (s *versionedSigningBackupStorage) PutFile(_ context.Context, key string, data io.Reader, _ int64) error {
	body, err := io.ReadAll(data)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.files[key] = body

	return nil
}

func (s *versionedSigningBackupStorage) GetFile(_ context.Context, key string) (io.ReadCloser, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	body, ok := s.files[key]
	if !ok {
		return nil, backup.ErrFileNotFound
	}

	return io.NopCloser(bytes.NewReader(body)), nil
}

func (s *versionedSigningBackupStorage) DeleteFile(_ context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.files, key)

	return nil
}

func (s *versionedSigningBackupStorage) ListFiles(_ context.Context, prefix string) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	keys := make([]string, 0)
	for key := range s.files {
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}

	return keys, nil
}

func TestRestoreService_VersionedSigningKeySecondCheckpointParity(t *testing.T) {
	t.Parallel()
	const auditKey = "0123456789abcdef0123456789abcdef"
	const bucketID = "versioned-signing-key"
	ctx := t.Context()
	source, err := dal.OpenDirect(filepath.Join(t.TempDir(), "source"), noopLogger{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, source.Close()) })
	config, err := proto.Marshal(&commonpb.PersistedConfig{ClusterId: "source-cluster", StorageSchemaVersion: dal.CurrentStorageSchemaVersion})
	require.NoError(t, err)
	seed := source.OpenWriteSession()
	require.NoError(t, seed.SetBytes(dal.DefaultBucketKey(dal.BucketZoneSettings, dal.SubBucketAuditKey), []byte(auditKey)))
	require.NoError(t, seed.SetBytes([]byte{dal.ZoneClusterPersistent, dal.SubGlobPersistedConfig}, config))
	require.NoError(t, seed.Commit())
	machine := strictSigningRestoreMachine(t, source, auditKey)
	machine.State.UpdateClusterPolicy(&commonpb.ClusterPolicy{
		Revision: 1, QueryCheckpointLimit: 10,
		MetadataMaxEntriesPerEntity: domain.DefaultMetadataMaxEntriesPerEntity,
		MetadataMaxKeyBytes:         domain.DefaultMetadataMaxKeyBytes,
		MetadataMaxValueBytes:       domain.DefaultMetadataMaxValueBytes,
		MetadataMaxEntityBytes:      domain.DefaultMetadataMaxEntityBytes,
		MetadataMaxCommandBytes:     domain.DefaultMetadataMaxCommandBytes,
	})
	register := func(id, parent string, material []byte, algorithm signaturepb.Algorithm) *raftcmdpb.Order {
		return &raftcmdpb.Order{Type: &raftcmdpb.Order_SystemScoped{SystemScoped: &raftcmdpb.SystemScopedOrder{
			Payload: &raftcmdpb.SystemScopedOrder_RegisterSigningKey{RegisterSigningKey: &raftcmdpb.RegisterSigningKeyOrder{
				KeyId: id, ParentKeyId: parent, PublicKey: material, Algorithm: algorithm,
			}},
		}}}
	}
	revoke := func(id string) *raftcmdpb.Order {
		return &raftcmdpb.Order{Type: &raftcmdpb.Order_SystemScoped{SystemScoped: &raftcmdpb.SystemScopedOrder{
			Payload: &raftcmdpb.SystemScopedOrder_RevokeSigningKey{RevokeSigningKey: &raftcmdpb.RevokeSigningKeyOrder{KeyId: id}},
		}}}
	}
	apply := func(index uint64, orders ...*raftcmdpb.Order) {
		t.Helper()
		proposal := &raftcmdpb.Proposal{Id: index, Payload: &raftcmdpb.Proposal_Batch{Batch: &raftcmdpb.ExecutionBatch{Orders: orders}}, Date: &commonpb.Timestamp{Data: 1700000000 + index},
			ExecutionPlan: &raftcmdpb.ExecutionPlan{}, CallerSnapshot: commands.SystemCallerSnapshot(commands.ComponentClusterConfig)}
		data, marshalErr := proto.Marshal(proposal)
		require.NoError(t, marshalErr)
		result, applyErr := machine.ApplyEntries(ctx, source, &raftpb.Entry{
			Index: new(index), Term: proto.Uint64(1), Type: new(raftpb.EntryNormal), Data: data,
		})
		require.NoError(t, applyErr)
		require.Len(t, result.Results, 1)
		require.NoError(t, result.Results[0].Error)
	}
	storage := &versionedSigningBackupStorage{files: make(map[string][]byte)}
	rootKey := bytes.Repeat([]byte{0x11}, 32)
	firstKey := bytes.Repeat([]byte{0xa5}, 2048)
	replacementKey := bytes.Repeat([]byte{0x5a}, 2048)
	apply(1, register("root", "", rootKey, signaturepb.Algorithm_ALGORITHM_ED25519))
	apply(2, register("future", "root", firstKey, signaturepb.Algorithm(1)))
	first, err := backup.RunBackup(ctx, logging.Testing(), source, storage, bucketID, "first")
	require.NoError(t, err)
	apply(3, revoke("future"), register("future", "root", replacementKey, signaturepb.Algorithm(1)))
	second, err := backup.RunBackup(ctx, logging.Testing(), source, storage, bucketID, "second")
	require.NoError(t, err)
	require.Greater(t, second.LastLogSequence, first.LastLogSequence)

	server := NewRestoreServiceServer(t.TempDir(), "target-cluster", 1, noopLogger{})
	server.storageFactory = staticFactory(storage)
	t.Cleanup(server.Shutdown)
	client := restoreClient(t, server)
	started, err := client.StartDownloadBackup(ctx, &restorepb.StartDownloadBackupRequest{BucketId: bucketID})
	require.NoError(t, err)
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		status, statusErr := client.GetDownloadStatus(ctx, &restorepb.GetDownloadStatusRequest{JobId: started.GetJobId()})
		if !assert.NoError(collect, statusErr) {
			return
		}
		assert.NotEqual(collect, restorepb.DownloadState_DOWNLOAD_STATE_FAILED, status.GetState(), status.GetErrorMessage())
		assert.Equal(collect, restorepb.DownloadState_DOWNLOAD_STATE_SUCCEEDED, status.GetState())
	}, 10*time.Second, 10*time.Millisecond)
	_, err = client.FinalizeRestore(ctx, &restorepb.FinalizeRestoreRequest{})
	require.NoError(t, err)
	restored, err := dal.OpenDirect(filepath.Join(server.dataDir, "checkpoints", "0"), noopLogger{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, restored.Close()) })
	read := func(store *dal.Store) map[string]query.SigningKeyEntry {
		t.Helper()
		handle, readErr := store.NewDirectReadHandle()
		require.NoError(t, readErr)
		defer func() { require.NoError(t, handle.Close()) }()
		keys, malformed, readErr := query.ReadSigningKeys(handle)
		require.NoError(t, readErr)
		require.Empty(t, malformed)

		return keys
	}
	require.Equal(t, read(source), read(restored))
	require.Equal(t, query.SigningKeyEntry{Algorithm: signaturepb.Algorithm(1), PublicKey: replacementKey, ParentKeyID: "root"}, read(restored)["future"])
	recovered, recoveredKeys := strictSigningRestoreMachineWithKeys(t, restored, "")
	require.NoError(t, state.NewRecovery(recovered, restored).RecoverState())
	key, ok := recoveredKeys.GetKey("future")
	require.True(t, ok)
	require.Equal(t, keystore.PublicKey{Algorithm: signaturepb.Algorithm(1), Bytes: replacementKey}, key)
	require.Equal(t, []string{"future"}, recoveredKeys.GetChildren("root"))
	var findings []*servicepb.CheckStoreError
	checker := check.NewChecker(restored, attributes.New(), logging.Testing())
	require.NoError(t, checker.Check(ctx, func(event *servicepb.CheckStoreEvent) {
		if e, ok := event.GetType().(*servicepb.CheckStoreEvent_Error); ok {
			findings = append(findings, e.Error)
		}
	}))
	require.Empty(t, findings)
}
