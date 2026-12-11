package backup

import (
	"context"
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/pkg/actions"
)

// A second checkpoint must preserve a drained account, metadata and history.
func TestBackup_DrainedAccountSecondCheckpointParity(t *testing.T) {
	t.Parallel()
	const ledger, account, bucket = "account-restore", "clearing:1", "account-restore-bucket"
	ctx := context.Background()
	storage := newInMemoryBackupStorage()
	sourceStore := newBackupTestStore(t)
	seedBackupTestAuditKey(t, sourceStore)
	source := newScriptedNode(t, sourceStore)
	source.applyClusterPolicy(&commonpb.ClusterPolicy{
		Revision: 1, QueryCheckpointLimit: 10,
		MetadataMaxEntriesPerEntity: domain.DefaultMetadataMaxEntriesPerEntity,
		MetadataMaxKeyBytes:         domain.DefaultMetadataMaxKeyBytes,
		MetadataMaxValueBytes:       domain.DefaultMetadataMaxValueBytes,
		MetadataMaxEntityBytes:      domain.DefaultMetadataMaxEntityBytes,
		MetadataMaxCommandBytes:     domain.DefaultMetadataMaxCommandBytes,
	})
	source.apply(actions.CreateLedgerAction(ledger, nil))
	source.apply(actions.CreateTransactionAction(ledger, []*commonpb.Posting{actions.NewPosting("world", account, big.NewInt(100), "USD")}, nil, nil))
	source.apply(actions.SaveAccountMetadataAction(ledger, account, map[string]string{"owner": "before"}))
	key := domain.AccountKey{LedgerName: ledger, Account: account}
	first, err := attributes.New().AccountIncarnation.Get(sourceStore, key.Bytes())
	require.NoError(t, err)
	require.NotNil(t, first)
	require.NoError(t, sourceStore.Flush())
	_, err = RunBackup(ctx, logging.Testing(), sourceStore, storage, bucket, "first")
	require.NoError(t, err)

	source.apply(actions.CreateTransactionAction(ledger, []*commonpb.Posting{actions.NewPosting(account, "world", big.NewInt(100), "USD")}, nil, nil))
	attrs := attributes.New()
	volumeKey := domain.NewVolumeKey(ledger, account, "USD", "")
	metadataKey := domain.MetadataKey{AccountKey: key, Key: "owner"}
	volume, err := attrs.Volume.Get(sourceStore, volumeKey.Bytes())
	require.NoError(t, err)
	require.NotNil(t, volume)
	require.Equal(t, "100", volume.GetInput().ToBigInt().String())
	require.Equal(t, "100", volume.GetOutput().ToBigInt().String())
	metadata, err := attrs.Metadata.Get(sourceStore, metadataKey.Bytes())
	require.NoError(t, err)
	require.NotNil(t, metadata)
	require.Equal(t, "before", metadata.GetStringValue())
	incarnation, err := attrs.AccountIncarnation.Get(sourceStore, key.Bytes())
	require.NoError(t, err)
	require.NotNil(t, incarnation)
	require.Equal(t, first.GetInsertedAt(), incarnation.GetInsertedAt())
	expectedDates := incarnation.CloneVT()
	auditKeyCheckerClean(t, sourceStore)
	require.NoError(t, sourceStore.Flush())
	second, err := RunBackup(ctx, logging.Testing(), sourceStore, storage, bucket, "second")
	require.NoError(t, err)
	require.Positive(t, second.LastLogSequence)
	manifest, err := ReadManifest(ctx, storage, ManifestKey(bucket))
	require.NoError(t, err)
	require.NotNil(t, manifest.Checkpoint)
	restored := restoreAuditKeyCheckpoint(t, storage, manifest)
	auditKeyCheckerClean(t, restored)
	volume, err = attrs.Volume.Get(restored, volumeKey.Bytes())
	require.NoError(t, err)
	require.NotNil(t, volume)
	require.Equal(t, "100", volume.GetInput().ToBigInt().String())
	require.Equal(t, "100", volume.GetOutput().ToBigInt().String())
	metadata, err = attrs.Metadata.Get(restored, metadataKey.Bytes())
	require.NoError(t, err)
	require.NotNil(t, metadata)
	require.Equal(t, "before", metadata.GetStringValue())
	incarnation, err = attrs.AccountIncarnation.Get(restored, key.Bytes())
	require.NoError(t, err)
	require.NotNil(t, incarnation)
	require.Equal(t, expectedDates.GetInsertedAt(), incarnation.GetInsertedAt())
	require.Equal(t, expectedDates.GetUpdatedAt(), incarnation.GetUpdatedAt())
	require.Equal(t, expectedDates.GetFirstUsage(), incarnation.GetFirstUsage())
	for _, id := range []uint64{1, 2} {
		tx, err := attrs.Transaction.Get(restored, (domain.TransactionKey{LedgerName: ledger, ID: id}).Bytes())
		require.NoError(t, err)
		require.NotNil(t, tx, "draining an account must retain historical transaction %d", id)
	}

	require.NoError(t, attributes.PrepareForBackup(restored))
	newScriptedNode(t, restored).apply(actions.CreateTransactionAction(ledger, []*commonpb.Posting{actions.NewPosting("world", account, big.NewInt(25), "USD")}, nil, nil))
	reborn, err := attrs.AccountIncarnation.Get(restored, key.Bytes())
	require.NoError(t, err)
	require.NotNil(t, reborn)
	require.Equal(t, first.GetInsertedAt(), reborn.GetInsertedAt())
	auditKeyCheckerClean(t, restored)
}
