package ctrl

import (
	"testing"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/pkg/filterexpr"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

// Exercise the real listing wrappers with a primary universe and a typed,
// versioned projection at a different horizon. Compiling against a default
// version, a live resolver, the wrong reader, or an unpinned event stream must
// change the independently known results rather than merely an options struct.
func TestListWrappersPreservePinnedCompileInputs(t *testing.T) {
	t.Parallel()
	const ledger = "compile-inputs"
	const pin = uint64(10)
	store := newCtrlTestStore(t)
	attrs := attributes.New()
	main := store.OpenWriteSession()
	id := indexes.MetadataID(commonpb.TargetType_TARGET_TYPE_ACCOUNT, "n")
	seedIndex(t, attrs, main, ledger, id)
	for i, account := range []string{"alice", "bob", "carol"} {
		_, err := attrs.Metadata.Set(main, (domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: ledger, Account: account}, Key: "n"}).Bytes(), commonpb.NewIntValue(int64(i+1)))
		require.NoError(t, err)
	}
	require.NoError(t, main.Commit())
	reader, err := store.NewReadHandle()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reader.Close()) })
	rs, err := readstore.New(t.TempDir(), logging.NopZap(), readstore.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, rs.Close()) })
	batch := rs.NewBatch()
	kb := dal.NewKeyBuilder()
	for i, account := range []string{"alice", "bob", "carol"} {
		require.NoError(t, batch.SetBytes(readstore.MetadataIndexEventKeyV(kb, ledger, readstore.NamespaceAccount, "n", 2, readstore.EncodeInt64(nil, int64(i+1)), []byte(account), 5, readstore.IndexEventAdd), nil))
	}
	// Future changes are already folded in the index snapshot. The query must
	// still exclude carol at pin 10 and retain alice, whose matching addition is later.
	require.NoError(t, batch.SetBytes(readstore.MetadataIndexEventKeyV(kb, ledger, readstore.NamespaceAccount, "n", 2, readstore.EncodeInt64(nil, 3), []byte("carol"), 11, readstore.IndexEventDel), nil))
	require.NoError(t, batch.SetBytes(readstore.MetadataIndexEventKeyV(kb, ledger, readstore.NamespaceAccount, "n", 2, readstore.EncodeInt64(nil, 3), []byte("alice"), 11, readstore.IndexEventAdd), nil))
	require.NoError(t, rs.WriteIndexVersionState(batch, ledger, indexes.Canonical(id), readstore.IndexVersionState{CurrentVersion: 2, HighWater: 2, ActivationSequence: 4, CurrentTypeDeclared: true, CurrentType: commonpb.MetadataType_METADATA_TYPE_INT64}))
	require.NoError(t, batch.Commit())
	snapshot := rs.NewSnapshot()
	t.Cleanup(func() { require.NoError(t, snapshot.Close()) })
	// The served version changes after acquisition; the wrappers borrow a
	// resolver bound to the captured snapshot rather than following this head.
	batch = rs.NewBatch()
	require.NoError(t, rs.WriteIndexVersionState(batch, ledger, indexes.Canonical(id), readstore.IndexVersionState{CurrentVersion: 3, HighWater: 3, ActivationSequence: 4, CurrentTypeDeclared: true, CurrentType: commonpb.MetadataType_METADATA_TYPE_INT64}))
	require.NoError(t, batch.Commit())
	filter, err := filterexpr.Parse(`not (metadata[n] == 3)`, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS)
	require.NoError(t, err)
	for _, reverse := range []bool{false, true} {
		name := "ascending"
		if reverse {
			name = "descending"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			profile := &query.QueryProfile{}
			params := entityListParams[string]{target: commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, ledgerName: ledger, pageSize: 10, filter: filter,
				schema: map[string]*commonpb.MetadataFieldSchema{"n": {Type: commonpb.MetadataType_METADATA_TYPE_INT64}}, info: &commonpb.LedgerInfo{Name: ledger},
				profile: profile, pebbleReader: reader, indexRegistry: query.NewPebbleIndexReader(attrs.Index, reader), indexVersionFor: rs.PinnedVersionResolver(snapshot, ledger, pin), pin: pin,
			}
			var out [][]byte
			if reverse {
				require.NoError(t, listDescFiltered(snapshot, params, &out))
			} else {
				require.NoError(t, listAscending(snapshot, params, &out))
			}
			got := make([]string, 0, len(out))
			for _, account := range out {
				got = append(got, string(account))
			}
			want := []string{"alice", "bob"}
			if reverse {
				want = []string{"bob", "alice"}
			}
			require.Equal(t, want, got)
			require.NotNil(t, profile.Root)
			require.Positive(t, profile.Root.NextCalls)
		})
	}
}
