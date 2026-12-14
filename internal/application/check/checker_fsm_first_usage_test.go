package check

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func fsmDatedTransactionOrder(source, destination, reference string, timestamp uint64) *raftcmdpb.Order {
	order := fsmPurgeTransactionOrder(source, destination, reference)
	order.GetLedgerScoped().GetApply().GetCreateTransaction().Timestamp = &commonpb.Timestamp{Data: timestamp}

	return order
}

func readIncarnation(t *testing.T, store *dal.Store, attrs *attributes.Attributes, account string) *commonpb.AccountIncarnation {
	t.Helper()
	handle, err := store.NewDirectReadHandle()
	require.NoError(t, err)
	defer func() { require.NoError(t, handle.Close()) }()
	row, err := attrs.AccountIncarnation.Get(handle, domain.AccountKey{LedgerName: "ledger", Account: account}.Bytes())
	require.NoError(t, err)
	require.NotNil(t, row)

	return row
}

// setupFirstUsageLedger applies proposals 1..5, dated 1700000001..1700000005.
func setupFirstUsageLedger(t *testing.T) (*dal.Store, *attributes.Attributes) {
	t.Helper()
	machine, store, attrs := newFSMPurgeMachine(t)
	applyFSMPurgeProposal(t, machine, store, attrs, 1,
		fsmPurgeCreateLedgerOrder(commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL))
	applyFSMPurgeProposal(t, machine, store, attrs, 2,
		fsmDatedTransactionOrder("world", "t-13:a", "backdated", 1000))
	applyFSMPurgeProposal(t, machine, store, attrs, 3,
		fsmPurgeSaveMetadataOrder("t-13:a", "owner", "alice"),
		fsmPurgeSaveMetadataOrder("t-13:c", "owner", "carol"))
	applyFSMPurgeProposal(t, machine, store, attrs, 4,
		fsmDatedTransactionOrder("t-13:a", "world", "earlier", 500))
	applyFSMPurgeProposal(t, machine, store, attrs, 5,
		fsmDatedTransactionOrder("world", "t-13:a", "future-a", 2000000000),
		fsmDatedTransactionOrder("world", "t-13:b", "future-b", 2000000000))
	require.NoError(t, store.Flush())

	batch := store.OpenWriteSession()
	require.NoError(t, batch.SetProto([]byte{dal.ZoneClusterPersistent, dal.SubGlobPersistedConfig}, &commonpb.PersistedConfig{StorageSchemaVersion: dal.CurrentStorageSchemaVersion}))
	require.NoError(t, batch.Commit())

	return store, attrs
}

func TestCheckerFSMAccountFirstUsage(t *testing.T) {
	t.Parallel()
	store, attrs := setupFirstUsageLedger(t)

	a := readIncarnation(t, store, attrs, "t-13:a")
	require.Equal(t, uint64(1700000002), a.GetInsertedAt().GetData())
	require.Equal(t, uint64(500), a.GetFirstUsage().GetData(), "an earlier transaction lowers first usage")
	b := readIncarnation(t, store, attrs, "t-13:b")
	require.Equal(t, uint64(2000000000), b.GetFirstUsage().GetData(), "a transaction write takes effect at its timestamp")
	c := readIncarnation(t, store, attrs, "t-13:c")
	require.Equal(t, uint64(1700000003), c.GetFirstUsage().GetData(), "a metadata write takes effect at the proposal date")

	require.Empty(t, runFSMPurgeCheck(t, store, attrs))
}

func TestCheckerFSMRejectsTamperedFirstUsage(t *testing.T) {
	t.Parallel()
	store, attrs := setupFirstUsageLedger(t)

	row := readIncarnation(t, store, attrs, "t-13:a")
	row.FirstUsage = &commonpb.Timestamp{Data: 1000}
	batch := store.OpenWriteSession()
	_, err := attrs.AccountIncarnation.Set(batch, domain.AccountKey{LedgerName: "ledger", Account: "t-13:a"}.Bytes(), row)
	require.NoError(t, err)
	require.NoError(t, batch.Commit())

	findings := runFSMPurgeCheck(t, store, attrs)
	require.Len(t, findings, 1)
	require.Equal(t, servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_ACCOUNT_INCARNATION_MISMATCH, findings[0].GetErrorType())
}
