package backup

import (
	"context"
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	internalauth "github.com/formancehq/ledger/v3/internal/adapter/auth"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/pkg/commands"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/pkg/actions"
)

const updatedAtRestoreLedger = "stamped"

func readUpdatedAtRestoreTransactions(t *testing.T, store *dal.Store) map[uint64]*commonpb.TransactionState {
	t.Helper()

	attrs := attributes.New()
	handle, err := store.NewDirectReadHandle()
	require.NoError(t, err)
	defer func() { require.NoError(t, handle.Close()) }()

	// Scan past the last allocated ID so an extra transaction would show up.
	transactions := map[uint64]*commonpb.TransactionState{}
	for id := range uint64(8) {
		tx, err := attrs.Transaction.Get(handle, domain.TransactionKey{LedgerName: updatedAtRestoreLedger, ID: id}.Bytes())
		require.NoError(t, err)
		if tx != nil {
			transactions[id] = tx
		}
	}

	return transactions
}

// TestBackup_TransactionUpdatedAtRestoreParity is the invariant #11 proof for
// TransactionState.updated_at: stamps written by marked orders after a first
// checkpoint must survive a restore of the second checkpoint, and the restored
// store must keep stamping later changes.
func TestBackup_TransactionUpdatedAtRestoreParity(t *testing.T) {
	t.Parallel()

	const bucketID = "bucket"

	ctx := context.Background()
	storage := newInMemoryBackupStorage()

	srcStore := newBackupTestStore(t)
	seedBackupTestAuditKey(t, srcStore)
	src := newScriptedNode(t, srcStore)

	src.applyClusterPolicy(&commonpb.ClusterPolicy{
		Revision:                    1,
		QueryCheckpointLimit:        10,
		MetadataMaxEntriesPerEntity: domain.DefaultMetadataMaxEntriesPerEntity,
		MetadataMaxKeyBytes:         domain.DefaultMetadataMaxKeyBytes,
		MetadataMaxValueBytes:       domain.DefaultMetadataMaxValueBytes,
		MetadataMaxEntityBytes:      domain.DefaultMetadataMaxEntityBytes,
		MetadataMaxCommandBytes:     domain.DefaultMetadataMaxCommandBytes,
	})
	activationCtx := internalauth.WithSystemActor(logging.TestingContext(), commands.ComponentClusterPolicy)
	_, err := src.admission.AdmitCapabilityTransition(activationCtx, &commonpb.CapabilityActivation{
		Id: uint32(capabilities.TransactionUpdatedAt), Active: true,
	})
	require.NoError(t, err)

	posting := func(destination string) []*commonpb.Posting {
		return []*commonpb.Posting{actions.NewPosting("world", destination, big.NewInt(100), "USD/2")}
	}
	src.apply(actions.CreateLedgerAction(updatedAtRestoreLedger, nil))
	src.apply(actions.CreateTransactionAction(updatedAtRestoreLedger, posting("alice"), map[string]string{"k": "v"}, nil))
	src.apply(actions.CreateTransactionAction(updatedAtRestoreLedger, posting("bob"), nil, nil))
	src.apply(actions.CreateTransactionAction(updatedAtRestoreLedger, posting("carol"), nil, nil))
	require.NoError(t, srcStore.Flush())

	_, err = RunBackup(ctx, logging.Testing(), srcStore, storage, bucketID, "bk-full")
	require.NoError(t, err)

	atCheckpoint := readUpdatedAtRestoreTransactions(t, srcStore)
	require.Len(t, atCheckpoint, 3)
	for id, tx := range atCheckpoint {
		require.Nilf(t, tx.GetUpdatedAt(), "transaction %d is unchanged at the first checkpoint", id)
	}

	// After the first checkpoint: a metadata save on tx 1, a metadata delete
	// on tx 1 later still, and a revert of tx 2. tx 3 stays unchanged.
	src.apply(actions.SaveTransactionMetadataAction(updatedAtRestoreLedger, 1, map[string]string{"k": "w"}))
	savedAt := readUpdatedAtRestoreTransactions(t, srcStore)[1].GetUpdatedAt()
	src.apply(actions.DeleteTransactionMetadataAction(updatedAtRestoreLedger, 1, "k"))
	src.apply(actions.RevertTransactionAction(updatedAtRestoreLedger, 2, false, false, nil))
	require.NoError(t, srcStore.Flush())

	live := readUpdatedAtRestoreTransactions(t, srcStore)
	require.Len(t, live, 4)
	require.NotNil(t, savedAt)
	require.Greater(t, live[1].GetUpdatedAt().GetData(), savedAt.GetData(), "the delete restamps tx 1")
	require.Greater(t, savedAt.GetData(), live[1].GetTimestamp().GetData())
	require.Greater(t, live[2].GetUpdatedAt().GetData(), live[2].GetTimestamp().GetData(), "the revert stamps tx 2")
	require.Nil(t, live[3].GetUpdatedAt())
	require.Nil(t, live[4].GetUpdatedAt(), "the compensating transaction is new")

	_, err = RunBackup(ctx, logging.Testing(), srcStore, storage, bucketID, "bk-second")
	require.NoError(t, err)
	manifest, err := ReadManifest(ctx, storage, ManifestKey(bucketID))
	require.NoError(t, err)
	require.NotNil(t, manifest.Checkpoint)
	require.Equal(t, CurrentManifestFormatVersion, manifest.FormatVersion)

	restored := restoreAuditKeyCheckpoint(t, storage, manifest)
	got := readUpdatedAtRestoreTransactions(t, restored)
	require.Len(t, got, len(live))
	for id, tx := range live {
		require.Truef(t, proto.Equal(tx, got[id]), "transaction %d: want %v, got %v", id, tx, got[id])
	}
	auditKeyCheckerClean(t, restored)

	// The restored cluster keeps the activation, so a later change is marked
	// and stamps the restored transaction again.
	require.NoError(t, attributes.PrepareForBackup(restored))
	newScriptedNode(t, restored).apply(actions.SaveTransactionMetadataAction(updatedAtRestoreLedger, 3, map[string]string{"k": "x"}))
	after := readUpdatedAtRestoreTransactions(t, restored)
	require.NotNil(t, after[3].GetUpdatedAt())
	require.Greater(t, after[3].GetUpdatedAt().GetData(), after[3].GetTimestamp().GetData())
	require.True(t, proto.Equal(live[1], after[1]))
	auditKeyCheckerClean(t, restored)
}
