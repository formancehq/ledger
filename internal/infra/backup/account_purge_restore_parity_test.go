package backup

import (
	"context"
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/application/check"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/pkg/actions"
)

// The second checkpoint must carry a nonempty purge delta. Historical
// transactions survive, while a later write starts a new account lifetime.
func TestBackup_AccountPurgeSecondCheckpointParity(t *testing.T) {
	t.Parallel()
	const ledger, account, bucket = "purge-restore", "clearing:1", "purge-restore-bucket"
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
	source.apply(actions.CreateLedgerAction(ledger, nil), actions.AddEphemeralAccountTypeAction(ledger, "clearing", "clearing:{id}"))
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
	require.Nil(t, volume)
	metadata, err := attrs.Metadata.Get(sourceStore, metadataKey.Bytes())
	require.NoError(t, err)
	require.Nil(t, metadata)
	incarnation, err := attrs.AccountIncarnation.Get(sourceStore, key.Bytes())
	require.NoError(t, err)
	require.Nil(t, incarnation)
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
	require.Nil(t, volume)
	metadata, err = attrs.Metadata.Get(restored, metadataKey.Bytes())
	require.NoError(t, err)
	require.Nil(t, metadata)
	incarnation, err = attrs.AccountIncarnation.Get(restored, key.Bytes())
	require.NoError(t, err)
	require.Nil(t, incarnation)
	for _, id := range []uint64{1, 2} {
		tx, err := attrs.Transaction.Get(restored, (domain.TransactionKey{LedgerName: ledger, ID: id}).Bytes())
		require.NoError(t, err)
		require.NotNil(t, tx, "purging current account state must retain historical transaction %d", id)
	}

	require.NoError(t, attributes.PrepareForBackup(restored))
	newScriptedNode(t, restored).apply(actions.CreateTransactionAction(ledger, []*commonpb.Posting{actions.NewPosting("world", account, big.NewInt(25), "USD")}, nil, nil))
	reborn, err := attrs.AccountIncarnation.Get(restored, key.Bytes())
	require.NoError(t, err)
	require.NotNil(t, reborn)
	require.Greater(t, reborn.GetBirthSequence(), first.GetBirthSequence())
	auditKeyCheckerClean(t, restored)
	configBatch := restored.OpenWriteSession()
	require.NoError(t, configBatch.SetProto([]byte{dal.ZoneClusterPersistent, dal.SubGlobPersistedConfig}, &commonpb.PersistedConfig{StorageSchemaVersion: dal.CurrentStorageSchemaVersion}))
	require.NoError(t, configBatch.Commit())
	auditKeyCheckerClean(t, restored)

	// The signal is an execution annotation, so mutation must be caught by an
	// independent projection check even though the audit hash remains valid.
	handle, err := restored.NewReadHandle()
	require.NoError(t, err)
	last, err := query.ReadLastSequence(handle)
	require.NoError(t, err)
	log, err := query.ReadLogBySequence(ctx, handle, last)
	require.NoError(t, err)
	require.NoError(t, handle.Close())
	log.GetPayload().GetApply().GetLog().PurgedAccounts = []string{account}
	batch := restored.OpenWriteSession()
	require.NoError(t, batch.SetProto(coldLogKey(last), log))
	require.NoError(t, batch.Commit())
	var findings []*servicepb.CheckStoreError
	require.NoError(t, check.NewChecker(restored, attributes.New(), logging.Testing()).Check(ctx, func(event *servicepb.CheckStoreEvent) {
		if finding := event.GetError(); finding != nil {
			findings = append(findings, finding)
		}
	}))
	require.NotEmpty(t, findings)
	require.Equal(t, servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_ACCOUNT_INCARNATION_MISMATCH, findings[len(findings)-1].GetErrorType())
}

// A chart change alone leaves old state untouched, while a later drain uses
// the new EPHEMERAL chart. The second checkpoint must preserve that purge.
func TestBackup_WriteTimeAccountConversionSecondCheckpointParity(t *testing.T) {
	t.Parallel()
	const ledger, account, bucket = "normal-restore", "clearing:old", "normal-restore-bucket"
	ctx := t.Context()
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
	move := func(source, destination string) *servicepb.Request {
		return actions.CreateTransactionAction(ledger, []*commonpb.Posting{actions.NewPosting(source, destination, big.NewInt(5), "USD")}, nil, nil)
	}
	source.apply(move("world", account))
	// NORMAL retains this zero-balance cell; terminal closure must preserve
	// its range-purge usage annotation in the second checkpoint's log.
	for _, endpoints := range [][2]string{{"world", account}, {account, "world"}} {
		source.apply(actions.CreateTransactionAction(ledger, []*commonpb.Posting{
			actions.NewPosting(endpoints[0], endpoints[1], big.NewInt(2), "EUR"),
		}, nil, nil))
	}
	source.apply(actions.SaveAccountMetadataAction(ledger, account, map[string]string{"owner": "before"}))
	attrs := attributes.New()
	key := domain.AccountKey{LedgerName: ledger, Account: account}
	before, err := attrs.AccountIncarnation.Get(sourceStore, key.Bytes())
	require.NoError(t, err)
	require.NotNil(t, before)
	require.NoError(t, sourceStore.Flush())
	_, err = RunBackup(ctx, logging.Testing(), sourceStore, storage, bucket, "first")
	require.NoError(t, err)
	source.apply(actions.AddEphemeralAccountTypeAction(ledger, "clearing", "clearing:{id}"))
	unchanged, err := attrs.AccountIncarnation.Get(sourceStore, key.Bytes())
	require.NoError(t, err)
	require.Equal(t, before, unchanged)
	source.apply(move(account, "world"))
	handle, err := sourceStore.NewReadHandle()
	require.NoError(t, err)
	closingSequence, err := query.ReadLastSequence(handle)
	require.NoError(t, err)
	require.NoError(t, handle.Close())
	require.NoError(t, sourceStore.Flush())
	_, err = RunBackup(ctx, logging.Testing(), sourceStore, storage, bucket, "second")
	require.NoError(t, err)
	manifest, err := ReadManifest(ctx, storage, ManifestKey(bucket))
	require.NoError(t, err)
	restored := restoreAuditKeyCheckpoint(t, storage, manifest)
	auditKeyCheckerClean(t, restored)
	verifyClosed := func(store *dal.Store) {
		t.Helper()
		row, err := attrs.AccountIncarnation.Get(store, key.Bytes())
		require.NoError(t, err)
		require.Nil(t, row)
		volume, err := attrs.Volume.Get(store, domain.NewVolumeKey(ledger, account, "USD", "").Bytes())
		require.NoError(t, err)
		require.Nil(t, volume)
		metadata, err := attrs.Metadata.Get(store, (domain.MetadataKey{AccountKey: key, Key: "owner"}).Bytes())
		require.NoError(t, err)
		require.Nil(t, metadata)
	}
	verifyClosed(sourceStore)
	verifyClosed(restored)
	for _, store := range []*dal.Store{sourceStore, restored} {
		closing, err := query.ReadLogBySequence(ctx, store, closingSequence)
		require.NoError(t, err)
		require.Equal(t, []string{account}, closing.GetPayload().GetApply().GetLog().GetPurgedAccounts())
		residual, err := attrs.Volume.Get(store, domain.NewVolumeKey(ledger, account, "EUR", "").Bytes())
		require.NoError(t, err)
		require.Nil(t, residual)
	}
	for _, id := range []uint64{1, 2, 3, 4} {
		tx, err := attrs.Transaction.Get(restored, (domain.TransactionKey{LedgerName: ledger, ID: id}).Bytes())
		require.NoError(t, err)
		require.NotNil(t, tx)
	}
	require.NoError(t, attributes.PrepareForBackup(restored))
	destination := newScriptedNode(t, restored)
	destination.apply(move("world", account))
	reborn, err := attrs.AccountIncarnation.Get(restored, key.Bytes())
	require.NoError(t, err)
	require.NotNil(t, reborn)
	require.Greater(t, reborn.GetBirthSequence(), before.GetBirthSequence())
	require.Equal(t, commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL, reborn.GetPersistence())
	destination.apply(move(account, "world"))
	verifyClosed(restored)
	auditKeyCheckerClean(t, restored)
}

func TestBackup_RecreatedAccountSecondCheckpointParity(t *testing.T) {
	t.Parallel()
	const ledger, account, bucket = "recreate-restore", "clearing:one", "recreate-restore-bucket"
	ctx := t.Context()
	storage := newInMemoryBackupStorage()
	sourceStore := newBackupTestStore(t)
	seedBackupTestAuditKey(t, sourceStore)
	source := newScriptedNode(t, sourceStore)
	source.applyClusterPolicy(&commonpb.ClusterPolicy{Revision: 1, QueryCheckpointLimit: 10,
		MetadataMaxEntriesPerEntity: domain.DefaultMetadataMaxEntriesPerEntity, MetadataMaxKeyBytes: domain.DefaultMetadataMaxKeyBytes,
		MetadataMaxValueBytes: domain.DefaultMetadataMaxValueBytes, MetadataMaxEntityBytes: domain.DefaultMetadataMaxEntityBytes, MetadataMaxCommandBytes: domain.DefaultMetadataMaxCommandBytes})
	move := func(from, to string) *servicepb.Request {
		return actions.CreateTransactionAction(ledger, []*commonpb.Posting{actions.NewPosting(from, to, big.NewInt(5), "USD")}, nil, nil)
	}
	source.apply(actions.CreateLedgerAction(ledger, nil), actions.AddEphemeralAccountTypeAction(ledger, "clearing", "clearing:{id}"))
	source.apply(move("world", account), actions.SaveAccountMetadataAction(ledger, account, map[string]string{"old": "discard"}))
	attrs := attributes.New()
	key := domain.AccountKey{LedgerName: ledger, Account: account}
	prior, err := attrs.AccountIncarnation.Get(sourceStore, key.Bytes())
	require.NoError(t, err)
	require.NoError(t, sourceStore.Flush())
	_, err = RunBackup(ctx, logging.Testing(), sourceStore, storage, bucket, "first")
	require.NoError(t, err)
	// The final flush must delete the old lifetime before writing this new one.
	source.apply(move(account, "world"), move("world", account), actions.SaveAccountMetadataAction(ledger, account, map[string]string{"new": "retain"}))
	expected, err := attrs.AccountIncarnation.Get(sourceStore, key.Bytes())
	require.NoError(t, err)
	require.Greater(t, expected.GetBirthSequence(), prior.GetBirthSequence())
	require.NoError(t, sourceStore.Flush())
	_, err = RunBackup(ctx, logging.Testing(), sourceStore, storage, bucket, "second")
	require.NoError(t, err)
	manifest, err := ReadManifest(ctx, storage, ManifestKey(bucket))
	require.NoError(t, err)
	restored := restoreAuditKeyCheckpoint(t, storage, manifest)
	actual, err := attrs.AccountIncarnation.Get(restored, key.Bytes())
	require.NoError(t, err)
	require.True(t, expected.EqualVT(actual))
	old, err := attrs.Metadata.Get(restored, (domain.MetadataKey{AccountKey: key, Key: "old"}).Bytes())
	require.NoError(t, err)
	require.Nil(t, old)
	current, err := attrs.Metadata.Get(restored, (domain.MetadataKey{AccountKey: key, Key: "new"}).Bytes())
	require.NoError(t, err)
	require.Equal(t, "retain", commonpb.MetadataValueToString(current))
	volume, err := attrs.Volume.Get(restored, domain.NewVolumeKey(ledger, account, "USD", "").Bytes())
	require.NoError(t, err)
	require.Equal(t, "5", volume.GetInput().ToBigInt().String())
	require.Zero(t, volume.GetOutput().ToBigInt().Sign())
	auditKeyCheckerClean(t, restored)
	require.NoError(t, attributes.PrepareForBackup(restored))
	newScriptedNode(t, restored).apply(move(account, "world"))
	closed, err := attrs.AccountIncarnation.Get(restored, key.Bytes())
	require.NoError(t, err)
	require.Nil(t, closed)
	auditKeyCheckerClean(t, restored)
}
