package backup

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func testCredentialCipher(t *testing.T) *CredentialCipher {
	t.Helper()
	c, err := NewCredentialCipher(strings.Repeat("a", 64))
	require.NoError(t, err)

	return c
}

func TestCredentialCipherSealsRaftPayload(t *testing.T) {
	t.Parallel()
	c := testCredentialCipher(t)
	plain := &raftcmdpb.BackupCredentials{Provider: &raftcmdpb.BackupCredentials_S3{S3: &raftcmdpb.S3BackupCredentials{
		AccessKeyId: "canary-access-key", SecretAccessKey: "canary-secret-key",
	}}}
	first, err := c.seal(42, plain)
	require.NoError(t, err)
	second, err := c.seal(42, plain)
	require.NoError(t, err)
	require.NotEqual(t, first.GetSealed(), second.GetSealed(), "each job envelope needs a fresh nonce")
	start := &raftcmdpb.BackupOrderStart{JobId: 42, Credentials: first}
	wire, err := start.MarshalVT()
	require.NoError(t, err)
	require.NotContains(t, string(wire), "canary-access-key")
	require.NotContains(t, string(wire), "canary-secret-key")
	job, _, err := state.NewBackupJobsState().Start(nil, 100, raftcmdpb.BackupKind_BACKUP_KIND_FULL, &raftcmdpb.BackupOrderStart{
		JobId: 42, Credentials: first, Destination: &raftcmdpb.BackupDestination{BucketId: "canary-destination", Target: &raftcmdpb.BackupDestination_S3{S3: &raftcmdpb.S3BackupTarget{Bucket: "canary-bucket"}}},
	})
	require.NoError(t, err)
	jobBytes, err := job.MarshalVT()
	require.NoError(t, err)
	require.NotContains(t, string(jobBytes), "canary-secret-key", "checkpointed active job must not contain plaintext")
	decoded, err := c.open(42, first)
	require.NoError(t, err)
	require.Equal(t, plain, decoded)
	_, err = c.open(43, first)
	require.ErrorContains(t, err, "wrong key or corrupted")
	wrong, err := NewCredentialCipher(strings.Repeat("b", 64))
	require.NoError(t, err)
	_, err = wrong.open(42, first)
	require.ErrorContains(t, err, "wrong key or corrupted")
	corrupt := first.CloneVT()
	corrupt.GetSealed()[len(corrupt.GetSealed())-1] ^= 1
	_, err = c.open(42, corrupt)
	require.Error(t, err)
	require.False(t, bytes.Contains(first.GetSealed(), []byte("canary-secret-key")))
}

func TestCredentialCipherRejectsMissingOrInvalidKey(t *testing.T) {
	t.Parallel()
	_, err := NewCredentialCipher("short")
	require.ErrorContains(t, err, "64 hexadecimal")
	var missing *CredentialCipher
	_, err = missing.seal(42, &raftcmdpb.BackupCredentials{Provider: &raftcmdpb.BackupCredentials_S3{S3: &raftcmdpb.S3BackupCredentials{}}})
	require.ErrorContains(t, err, "--backup-credentials-key")
	plain := &raftcmdpb.BackupCredentials{Provider: &raftcmdpb.BackupCredentials_S3{S3: &raftcmdpb.S3BackupCredentials{AccessKeyId: "old-key"}}}
	_, err = testCredentialCipher(t).open(42, plain)
	require.ErrorContains(t, err, "not sealed")
}

func TestSealedBackupCredentialsAbsentFromCheckpointFiles(t *testing.T) {
	t.Parallel()
	store := newTempStore(t)
	c := testCredentialCipher(t)
	plain := &raftcmdpb.BackupCredentials{Provider: &raftcmdpb.BackupCredentials_Azure{Azure: &raftcmdpb.AzureBackupCredentials{AccountKey: "checkpoint-credential-canary"}}}
	sealed, err := c.seal(42, plain)
	require.NoError(t, err)
	start := &raftcmdpb.BackupOrderStart{JobId: 42, Credentials: sealed, Destination: &raftcmdpb.BackupDestination{
		BucketId: "canary", Target: &raftcmdpb.BackupDestination_Azure{Azure: &raftcmdpb.AzureBackupTarget{AccountName: "account", Container: "container"}},
	}}
	batch := store.OpenWriteSession()
	_, _, err = state.NewBackupJobsState().Start(batch, 100, raftcmdpb.BackupKind_BACKUP_KIND_FULL, start)
	require.NoError(t, err)
	require.NoError(t, batch.Commit())
	path, err := store.CreateTemporaryCheckpoint("sealed-credentials")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.RemoveTemporaryCheckpoint("sealed-credentials")) })
	root, err := os.OpenRoot(path)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, root.Close()) })
	var files int
	require.NoError(t, filepath.WalkDir(path, func(name string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(path, name)
		if err != nil {
			return err
		}
		body, err := root.ReadFile(rel)
		if err != nil {
			return err
		}
		files++
		require.NotContains(t, string(body), "checkpoint-credential-canary", "raw checkpoint file %s leaked the provider key", name)

		return nil
	}))
	require.Positive(t, files, "checkpoint must contain files that would be uploaded")
}
