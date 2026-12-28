package query_test

import (
	"math/big"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/pkg/filterexpr"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

// A nil MainReader proves predicate selection never fetches primary balances.
func TestBalanceCompileUsesOnlyReadIndex(t *testing.T) {
	t.Parallel()
	store, err := readstore.New(t.TempDir(), logging.FromContext(logging.TestingContext()), readstore.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	kb := dal.NewKeyBuilder()
	batch := store.NewBatch()
	for _, row := range []struct {
		account, value, color string
		seq                   uint64
		op                    byte
	}{
		{"a", "-184467440737095516160", "", 1, readstore.IndexEventAdd},
		{"b", "-10", "", 1, readstore.IndexEventAdd},
		{"c", "0", "", 1, readstore.IndexEventAdd},
		{"d", "20", "", 1, readstore.IndexEventAdd},
		{"d", "20", "", 20, readstore.IndexEventDel},
		{"d", "0", "", 20, readstore.IndexEventAdd},
		{"b", "90", "BLUE", 1, readstore.IndexEventAdd},
	} {
		value, ok := new(big.Int).SetString(row.value, 10)
		require.True(t, ok)
		key := readstore.MetadataIndexEventKeyV(kb, "ledger", readstore.NamespaceBalance, readstore.BalanceIndexField("USD", 2, row.color), 1, readstore.EncodeBalance(nil, value), []byte(row.account), row.seq, row.op)
		require.NoError(t, batch.SetBytes(key, nil))
	}
	require.NoError(t, batch.Commit())
	id := indexes.AccountBuiltinID(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_BALANCE)
	options := query.CompileOptions{IndexReader: store.DB(), KeyBuilder: kb, Target: commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, LedgerName: "ledger", LedgerInfo: &commonpb.LedgerInfo{Name: "ledger"}, Pin: 10, IndexRegistry: staticIndexLookup{indexes.KeyFor("ledger", id): {Ledger: "ledger", Id: id}}}
	options.Parameters = map[string]*commonpb.ParameterValue{
		"minimum":       {Value: &commonpb.ParameterValue_StringValue{StringValue: "20"}},
		"signedMinimum": {Value: &commonpb.ParameterValue_Int64Value{Int64Value: -10}},
		"uintMinimum":   {Value: &commonpb.ParameterValue_Uint64Value{Uint64Value: 20}},
	}
	for _, test := range []struct {
		expr string
		pin  uint64
		want []string
	}{
		{"balance[USD/2] != 0", 10, []string{"a", "b", "d"}},
		{"balance[USD/2] == 0", 10, []string{"c"}},
		{"balance[USD/2] == 0", 20, []string{"c", "d"}},
		{"balance[USD/2] >= -10 and balance[USD/2] <= 20", 10, []string{"b", "c", "d"}},
		{"balance[USD/2] < -184467440737095516159", 10, []string{"a"}},
		{"balance[USD/2] > 999999999999999999999999999999999999999999999999999999999999999999999999999999999999999", 10, nil},
		{"balance[USD/2,BLUE] == 90", 10, []string{"b"}},
		{"balance[EUR/2] == 0", 10, nil},
		{"balance[USD/2] >= $minimum", 10, []string{"d"}},
		{"balance[USD/2] >= $signedMinimum", 10, []string{"b", "c", "d"}},
		{"balance[USD/2] >= $uintMinimum", 10, []string{"d"}},
	} {
		t.Run(test.expr+new(big.Int).SetUint64(test.pin).String(), func(t *testing.T) {
			f, err := filterexpr.Parse(test.expr, options.Target)
			require.NoError(t, err)
			options.Pin = test.pin
			iter, err := query.Compile(f, options)
			require.NoError(t, err)
			var got []string
			for iter.Next() {
				got = append(got, string(iter.Current()))
			}
			require.NoError(t, iter.Err())
			iter.Close()
			require.Equal(t, test.want, got)
			rev, err := query.CompileReverse(f, options)
			require.NoError(t, err)
			got = nil
			for rev.Next() {
				got = append(got, string(rev.Current()))
			}
			require.NoError(t, rev.Err())
			rev.Close()
			want := slices.Clone(test.want)
			slices.Reverse(want)
			require.Equal(t, want, got)
			require.True(t, query.AlignmentOwed(f, options.Target))
		})
	}
}

func TestBalanceCompileReadinessAndParameters(t *testing.T) {
	t.Parallel()
	f, err := filterexpr.Parse("balance[USD/2] >= $minimum", commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS)
	require.NoError(t, err)
	id := indexes.AccountBuiltinID(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_BALANCE)
	options := query.CompileOptions{KeyBuilder: dal.NewKeyBuilder(), Target: commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, LedgerName: "ledger", LedgerInfo: &commonpb.LedgerInfo{Name: "ledger"}}
	_, err = query.Compile(f, options)
	var missing *domain.ErrIndexNotFound
	require.ErrorAs(t, err, &missing)
	options.IndexRegistry = staticIndexLookup{indexes.KeyFor("ledger", id): {Ledger: "ledger", Id: id}}
	options.IndexVersionFor = func(string) (readstore.ResolvedIndexVersion, bool, error) {
		return readstore.ResolvedIndexVersion{}, true, nil
	}
	_, err = query.Compile(f, options)
	var building *domain.ErrIndexBuilding
	require.ErrorAs(t, err, &building)
	options.IndexVersionFor = nil
	_, err = query.Compile(f, options)
	require.ErrorContains(t, err, "missing balance parameter")
	options.Parameters = map[string]*commonpb.ParameterValue{"minimum": {Value: &commonpb.ParameterValue_StringValue{StringValue: "1.5"}}}
	_, err = query.CompileReverse(f, options)
	require.ErrorContains(t, err, "invalid balance bound")
	options.Parameters = map[string]*commonpb.ParameterValue{"minimum": {Value: &commonpb.ParameterValue_BoolValue{BoolValue: true}}}
	_, err = query.Compile(f, options)
	require.ErrorContains(t, err, "must be an integer or an exact decimal string")
	options.Target = commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS
	_, err = query.Compile(f, options)
	require.Error(t, err)
}
