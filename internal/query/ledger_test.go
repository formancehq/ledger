package query_test

import (
	"context"
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"

	libtime "github.com/formancehq/go-libs/v5/pkg/types/time"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/policyrecord"
)

func TestReadLedgers(t *testing.T) {
	t.Parallel()
	s := newTestStore(t)

	handle, err := s.NewDirectReadHandle()
	require.NoError(t, err)
	defer func() { _ = handle.Close() }()

	// Initially no ledgers
	cursor, err := query.ReadLedgers(context.Background(), handle)
	require.NoError(t, err)
	ledgers, err := collectLedgers(cursor)
	require.NoError(t, err)
	require.Empty(t, ledgers)

	// Register first ledger
	registerLedger(t, s, "ledger-1")
	cursor, err = query.ReadLedgers(context.Background(), handle)
	require.NoError(t, err)
	ledgers, err = collectLedgers(cursor)
	require.NoError(t, err)
	require.Len(t, ledgers, 1)
	require.Equal(t, "ledger-1", ledgers[0].GetName())

	// Register second ledger
	registerLedger(t, s, "ledger-2")
	cursor, err = query.ReadLedgers(context.Background(), handle)
	require.NoError(t, err)
	ledgers, err = collectLedgers(cursor)
	require.NoError(t, err)
	require.Len(t, ledgers, 2)
}

func TestGetLedgerByName(t *testing.T) {
	t.Parallel()
	s := newTestStore(t)

	registerLedger(t, s, "my-ledger")

	ledger, err := query.GetLedgerByNameFromStore(context.Background(), s, "my-ledger")
	require.NoError(t, err)
	require.NotNil(t, ledger)
	require.Equal(t, "my-ledger", ledger.GetName())

	ledger, err = query.GetLedgerByNameFromStore(context.Background(), s, "non-existing")
	require.Error(t, err)
	require.Nil(t, ledger)
}

func TestFragmentedLedgerReadsUsePinnedPhysicalOwner(t *testing.T) {
	t.Parallel()

	store := newTestStore(t)
	const owner = "physical"
	info := &commonpb.LedgerInfo{
		Name:         "embedded",
		AccountTypes: map[string]*commonpb.AccountType{"original": {}},
	}
	key, err := policyrecord.OwnerKey(policyrecord.Global, owner)
	require.NoError(t, err)
	stage := func(value *commonpb.LedgerInfo) {
		batch := store.OpenWriteSession()
		defer func() { require.NoError(t, batch.Cancel()) }()
		require.NoError(t, batch.PublishFragmentedStorage())
		manifest, err := policyrecord.Stage(batch, policyrecord.Global, owner, value)
		require.NoError(t, err)
		require.NoError(t, batch.SetBytes(key, manifest))
		require.NoError(t, batch.Commit())
	}
	stage(info)

	pinned, err := store.NewReadHandle()
	require.NoError(t, err)
	defer func() {
		if pinned != nil {
			require.NoError(t, pinned.Close())
		}
	}()

	deleted := info.CloneVT()
	deleted.AccountTypes = map[string]*commonpb.AccountType{"replacement": {}}
	deleted.DeletedAt = &commonpb.Timestamp{Data: 42}
	stage(deleted)

	got, err := query.GetLedgerByName(t.Context(), pinned, owner)
	require.NoError(t, err)
	require.True(t, info.EqualVT(got))
	rows, err := query.ReadLedgers(t.Context(), pinned)
	require.NoError(t, err)
	values, err := collectLedgers(rows)
	require.NoError(t, err)
	require.Len(t, values, 1)
	require.True(t, info.EqualVT(values[0]))

	require.NoError(t, pinned.Close())
	pinned = nil
	_, err = query.GetLedgerByNameFromStore(t.Context(), store, owner)
	require.ErrorIs(t, err, domain.ErrNotFound)
}

func TestFragmentedLedgerReadRejectsUnavailableFields(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name        string
		published   bool
		inProgress  bool
		wantMessage string
	}{
		{"unpublished layout", false, false, "not supported by the published storage layout"},
		{"migration in progress", false, true, "migration is still in progress"},
		{"missing fields", true, false, "incomplete ledger policy fields"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newTestStore(t)
			const name = "ledger"
			key, err := policyrecord.OwnerKey(policyrecord.Global, name)
			require.NoError(t, err)
			batch := store.OpenWriteSession()
			defer func() { require.NoError(t, batch.Cancel()) }()
			if tt.published {
				require.NoError(t, batch.PublishFragmentedStorage())
			}
			if tt.inProgress {
				require.NoError(t, batch.SetBytes([]byte{dal.ZoneGlobal, dal.SubGlobFragmentedStorageMigration}, []byte{1}))
			}
			manifest, err := policyrecord.Stage(batch, policyrecord.Global, name, &commonpb.LedgerInfo{
				Name:         name,
				AccountTypes: map[string]*commonpb.AccountType{"pending": {}},
			})
			require.NoError(t, err)
			require.NoError(t, batch.SetBytes(key, manifest))
			fields := []byte{dal.ZonePerLedger, dal.SubPLLedgerPolicy, byte(policyrecord.Global)}
			require.NoError(t, batch.DeleteRangeNoSync(fields, dal.PrefixUpperBound(fields)))
			require.NoError(t, batch.Commit())
			_, err = query.GetLedgerByNameFromStore(t.Context(), store, name)
			require.ErrorContains(t, err, tt.wantMessage)

			handle, err := store.NewReadHandle()
			require.NoError(t, err)
			defer func() { require.NoError(t, handle.Close()) }()
			rows, err := query.ReadLedgers(t.Context(), handle)
			require.NoError(t, err)
			defer func() { require.NoError(t, rows.Close()) }()
			_, err = rows.Next()
			require.ErrorContains(t, err, tt.wantMessage)
		})
	}
}

func TestReadLedgersSoftDelete(t *testing.T) {
	t.Parallel()
	s := newTestStore(t)
	attrs := attributes.New()

	const ledgerName = "test-ledger"

	createdAt := commonpb.NewTimestamp(libtime.Now())
	batch := s.OpenWriteSession()
	err := state.SaveLedger(batch, ledgerName, &commonpb.LedgerInfo{
		Name:      ledgerName,
		CreatedAt: createdAt,
	})
	require.NoError(t, err)
	require.NoError(t, batch.Commit())

	// Add some data
	batch = s.OpenWriteSession()
	worldKey := domain.VolumeKey{AccountKey: domain.AccountKey{LedgerName: "test-ledger", Account: "world"}, Asset: "USD"}
	worldCanonicalKey := worldKey.Bytes()
	_, err = attrs.Volume.Set(batch, worldCanonicalKey, &raftcmdpb.VolumePair{
		Output: commonpb.NewUint256FromUint64(100),
	})
	require.NoError(t, err)

	metadataKey := domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: "test-ledger", Account: "bank"}, Key: "key"}
	metadataCanonicalKey := metadataKey.Bytes()
	_, err = attrs.Metadata.Set(batch, metadataCanonicalKey, commonpb.NewStringValue("value"))
	require.NoError(t, err)
	txKey := domain.TransactionKey{LedgerName: "test-ledger", ID: 1}
	_, err = attrs.Transaction.Set(batch, txKey.Bytes(), &commonpb.TransactionState{
		CreatedByLog: 1,
	})
	require.NoError(t, err)
	require.NoError(t, batch.Commit())

	handle, err := s.NewDirectReadHandle()
	require.NoError(t, err)
	defer func() { _ = handle.Close() }()

	// Verify ledger exists and is not deleted
	cursor, err := query.ReadLedgers(context.Background(), handle)
	require.NoError(t, err)
	ledgers, err := collectLedgers(cursor)
	require.NoError(t, err)
	require.Len(t, ledgers, 1)
	require.Nil(t, ledgers[0].GetDeletedAt())

	// Soft delete ledger
	deletedAt := commonpb.NewTimestamp(libtime.Now())
	batch = s.OpenWriteSession()
	require.NoError(t, state.SaveLedger(batch, ledgerName, &commonpb.LedgerInfo{
		Name:      ledgerName,
		CreatedAt: createdAt,
		DeletedAt: deletedAt,
	}))
	require.NoError(t, batch.Commit())

	// Verify ledger still exists but is marked as deleted
	cursor, err = query.ReadLedgers(context.Background(), handle)
	require.NoError(t, err)
	ledgers, err = collectLedgers(cursor)
	require.NoError(t, err)
	require.Len(t, ledgers, 1)
	require.NotNil(t, ledgers[0].GetDeletedAt())
	require.Equal(t, deletedAt.GetData(), ledgers[0].GetDeletedAt().GetData())

	// Verify data still exists (soft delete doesn't remove data)
	volumeResult, err := attrs.Volume.Get(s, worldCanonicalKey)
	require.NoError(t, err)
	require.Equal(t, big.NewInt(100), volumeResult.GetOutput().ToBigInt())
}
