package ctrl

import (
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/pkg/filterexpr"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

// Exercise controller compilation, aligned projection iteration, pagination and
// main-store hydration together. Projection events beyond the main pin must
// not change the selected accounts or their hydrated balances.
func TestListAccountsBalanceFilters(t *testing.T) {
	t.Parallel()
	const ledger = "balance-filter"
	logger := logging.NopZap()
	meter := noop.NewMeterProvider().Meter("test")
	store := newCtrlTestStore(t)
	attrs := attributes.New()
	rs, err := readstore.New(t.TempDir(), logger, readstore.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, rs.Close()) })
	main := store.OpenWriteSession()
	require.NoError(t, state.SaveLedger(main, ledger, &commonpb.LedgerInfo{Name: ledger, MetadataSchema: &commonpb.MetadataSchema{AccountFields: map[string]*commonpb.MetadataFieldSchema{"category": {Type: commonpb.MetadataType_METADATA_TYPE_STRING}}}}))
	balanceID := indexes.AccountBuiltinID(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_BALANCE)
	metadataID := indexes.MetadataID(commonpb.TargetType_TARGET_TYPE_ACCOUNT, "category")
	for _, id := range []*commonpb.IndexID{balanceID, metadataID} {
		seedIndex(t, attrs, main, ledger, id)
	}
	batch := rs.NewBatch()
	kb := dal.NewKeyBuilder()
	for _, id := range []*commonpb.IndexID{balanceID, metadataID} {
		require.NoError(t, rs.WriteIndexVersionState(batch, ledger, indexes.Canonical(id), readstore.IndexVersionState{CurrentVersion: 1, HighWater: 1, CurrentTypeDeclared: true, CurrentType: commonpb.MetadataType_METADATA_TYPE_STRING}))
	}
	for _, row := range []struct {
		account, category, color string
		amount                   uint64
	}{
		{"alice", "customer", "", 10}, {"bob", "customer", "", 0}, {"carol", "other", "", 20}, {"dave", "customer", "BLUE", 30}, {"erin", "customer", "", 0}, {"erin", "customer", "BLUE", 40},
	} {
		_, err := attrs.Volume.Set(main, domain.NewVolumeKey(ledger, row.account, "USD/2", row.color).Bytes(), &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(row.amount), Output: commonpb.NewUint256FromUint64(0)})
		require.NoError(t, err)
		_, err = attrs.Metadata.Set(main, (domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: ledger, Account: row.account}, Key: "category"}).Bytes(), commonpb.NewStringValue(row.category))
		require.NoError(t, err)
		require.NoError(t, batch.SetBytes(readstore.MetadataIndexEventKeyV(kb, ledger, readstore.NamespaceAccount, "category", 1, readstore.EncodeString(nil, row.category), []byte(row.account), 1, readstore.IndexEventAdd), nil))
		require.NoError(t, batch.SetBytes(readstore.MetadataIndexEventKeyV(kb, ledger, readstore.NamespaceBalance, readstore.BalanceIndexField("USD", 2, row.color), 1, readstore.EncodeBalance(nil, new(big.Int).SetUint64(row.amount)), []byte(row.account), 1, readstore.IndexEventAdd), nil))
	}
	// Future fold drains alice and credits bob. Main remains pinned before both.
	for _, change := range []struct {
		account   string
		old, next int64
	}{{"alice", 10, 0}, {"bob", 0, 15}} {
		field := readstore.BalanceIndexField("USD", 2, "")
		require.NoError(t, batch.SetBytes(readstore.MetadataIndexEventKeyV(kb, ledger, readstore.NamespaceBalance, field, 1, readstore.EncodeBalance(nil, big.NewInt(change.old)), []byte(change.account), 11, readstore.IndexEventDel), nil))
		require.NoError(t, batch.SetBytes(readstore.MetadataIndexEventKeyV(kb, ledger, readstore.NamespaceBalance, field, 1, readstore.EncodeBalance(nil, big.NewInt(change.next)), []byte(change.account), 11, readstore.IndexEventAdd), nil))
	}
	require.NoError(t, state.AppendLogs(main, []*commonpb.Log{{Sequence: 10}}))
	require.NoError(t, state.SetAppliedIndex(main, 10))
	require.NoError(t, main.Commit())
	require.NoError(t, rs.WriteProgress(batch, 11))
	require.NoError(t, rs.WriteRaftProgress(batch, 11))
	require.NoError(t, batch.Commit())
	controller := NewDefaultController(nil, store, logger, attrs, rs, nil, meter, nil)
	for _, tc := range []struct {
		name, expr string
		want       []string
	}{
		{"metadata only", `metadata[category] == "customer"`, []string{"alice", "bob", "dave", "erin"}},
		{"balance only", `balance[USD/2] != 0`, []string{"alice", "carol"}},
		{"intersection", `metadata[category] == "customer" and balance[USD/2] != 0`, []string{"alice"}},
		{"union", `metadata[category] == "customer" or balance[USD/2] > 15`, []string{"alice", "bob", "carol", "dave", "erin"}},
		{"complement", `not (balance[USD/2] != 0)`, []string{"bob", "dave", "erin"}},
		{"explicit color", `balance[USD/2,"BLUE"] > 0`, []string{"dave", "erin"}},
		{"zero retained", `balance[USD/2] == 0`, []string{"bob", "erin"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			filter, err := filterexpr.Parse(tc.expr, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS)
			require.NoError(t, err)
			collect := func(reverse bool, after string, size uint32) []string {
				page, err := controller.ListAccounts(t.Context(), ledger, size, after, filter, reverse)
				require.NoError(t, err)
				rows, err := cursor.Collect(page)
				require.NoError(t, err)
				got := make([]string, 0, len(rows))
				for _, row := range rows {
					got = append(got, row.GetAddress())
				}

				return got
			}
			require.Equal(t, tc.want, collect(false, "", 100))
			reversed := append([]string(nil), tc.want...)
			for i, j := 0, len(reversed)-1; i < j; i, j = i+1, j-1 {
				reversed[i], reversed[j] = reversed[j], reversed[i]
			}
			require.Equal(t, reversed, collect(true, "", 100))
			// ListAccounts fetches one lookahead; the transport strips it. Check a
			// resumed page to exercise absolute seeking in composed iterators.
			if len(tc.want) > 1 {
				require.Equal(t, tc.want[1:], collect(false, tc.want[0], 100))
			}
		})
	}
}
