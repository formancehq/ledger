package query_test

import (
	"context"
	"math/big"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	ledgerproto "github.com/formancehq/ledger/v3/internal/proto"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

type seededVolume struct {
	account, asset, color string
	input, output         uint64
}

func seedVolumes(t *testing.T, store *dal.Store, attrs *attributes.Attributes, ledger string, entries ...seededVolume) {
	t.Helper()

	batch := store.OpenWriteSession()
	for _, e := range entries {
		_, err := attrs.Volume.Set(batch, domain.NewVolumeKey(ledger, e.account, e.asset, e.color).Bytes(), &raftcmdpb.VolumePair{
			Input:  commonpb.NewUint256FromUint64(e.input),
			Output: commonpb.NewUint256FromUint64(e.output),
		})
		require.NoError(t, err)
	}
	require.NoError(t, batch.Commit())
}

// An exactly unfiltered prepared aggregation must produce the same result as
// the direct, ledger-wide volume scan, because the prepared path selects the
// shared fast path (one volume iterator) rather than enumerating accounts and
// scanning per-account volume iterators.
func TestExecute_NilFilterAggregateMatchesDirectLedgerWideScan(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name         string
		seed         []seededVolume
		metadataOnly bool
	}{
		{name: "empty ledger"},
		{name: "metadata-only accounts", metadataOnly: true},
		{
			name: "zero volumes",
			seed: []seededVolume{
				{account: "a", asset: "USD/2", input: 0, output: 0},
				{account: "b", asset: "EUR/4", input: 0, output: 0},
			},
		},
		{
			name: "multiple assets precisions and colors",
			seed: []seededVolume{
				{account: "world", asset: "USD/2", input: 100, output: 0},
				{account: "bank", asset: "USD/2", input: 100, output: 50},
				{account: "bank", asset: "USD/4", input: 5, output: 0},
				{account: "user", asset: "USD/2", color: "RED", input: 30, output: 0},
				{account: "user", asset: "EUR/3", input: 0, output: 7},
				{account: "z", asset: "GOLD", color: "BLUE", input: 1, output: 2},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			store := newTestStore(t)
			registerLedger(t, store, "l")

			rs := newTestReadStore(t)

			attrs := attributes.New()
			seedVolumes(t, store, attrs, "l", tc.seed...)
			if tc.metadataOnly {
				batch := store.OpenWriteSession()
				for _, account := range []string{"a", "b"} {
					key := domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: "l", Account: account}, Key: "label"}
					_, err := attrs.Metadata.Set(batch, key.Bytes(), commonpb.NewStringValue("metadata only"))
					require.NoError(t, err)
				}
				require.NoError(t, batch.Commit())
			}
			seedPreparedQuery(t, store, attrs, "l", "q", commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, nil)

			req := &servicepb.ExecutePreparedQueryRequest{
				Ledger:    "l",
				QueryName: "q",
				Mode:      commonpb.QueryMode_QUERY_MODE_AGGREGATE_VOLUMES,
			}

			profile := &query.QueryProfile{}
			resp, err := query.Execute(context.Background(), rs, store, attrs.Volume, attrs.PreparedQuery, attrs.Index, req, profile, nil)
			require.NoError(t, err)

			got := resp.GetAggregate()
			require.NotNil(t, got)
			if tc.metadataOnly {
				require.Empty(t, got.GetVolumes())
				require.Empty(t, got.GetGroups())
			}

			// The direct unfiltered aggregation path reads the same ledger-wide
			// volume stream through the same handle shape.
			handle, releaseHold, err := query.OpenQueryHandle(rs, store, nil, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS)
			require.NoError(t, err)
			defer releaseHold()
			defer func() { _ = handle.Close() }()

			want, err := query.AggregateAllVolumes(handle, attrs.Volume, "l", query.AggregateOptions{})
			require.NoError(t, err)

			require.True(t, proto.Equal(want, got),
				"prepared nil-filter aggregate must match the direct ledger-wide scan\nwant: %v\ngot:  %v",
				want, got)

			require.Nil(t, profile.Root,
				"an unfiltered aggregate must not compile an account-universe iterator")
		})
	}
}

// A parameterized (non-nil) filter is NOT the unfiltered fast path: it must
// still compile through the account-iterator strategy and aggregate only the
// matched account. No empty or parameterized filter is treated as nil.
func TestExecute_ParameterizedFilterAggregateStillUsesAccountIterator(t *testing.T) {
	t.Parallel()

	store := newTestStore(t)
	registerLedger(t, store, "l")

	rs := newTestReadStore(t)

	attrs := attributes.New()
	seedVolumes(t, store, attrs, "l",
		seededVolume{account: "users:alice", asset: "USD/2", input: 10, output: 0},
		seededVolume{account: "merchants:shop", asset: "USD/2", input: 999, output: 0},
	)

	filter := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Address{
		Address: &commonpb.AddressMatch{
			Match: &commonpb.AddressMatch_ParamExact{ParamExact: "account"},
		},
	}}
	seedPreparedQuery(t, store, attrs, "l", "q", commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, filter)

	req := &servicepb.ExecutePreparedQueryRequest{
		Ledger:    "l",
		QueryName: "q",
		Mode:      commonpb.QueryMode_QUERY_MODE_AGGREGATE_VOLUMES,
		Parameters: map[string]*commonpb.ParameterValue{
			"account": {Value: &commonpb.ParameterValue_StringValue{StringValue: "users:alice"}},
		},
	}

	profile := &query.QueryProfile{}
	resp, err := query.Execute(context.Background(), rs, store, attrs.Volume, attrs.PreparedQuery, attrs.Index, req, profile, nil)
	require.NoError(t, err)

	require.NotNil(t, profile.Root,
		"a non-nil (parameterized) filter must still compile through the account iterator")

	got := resp.GetAggregate()
	require.NotNil(t, got)
	require.Len(t, got.GetVolumes(), 1)
	require.Equal(t, "USD/2", got.GetVolumes()[0].GetAsset())

	var input uint256.Int
	bigUintInto(t, got.GetVolumes()[0].GetInput(), &input)
	require.Equal(t, uint256.NewInt(10), &input,
		"only the matched account's volumes may be aggregated")
}

// A total above 2^256 is served exactly by Execute and by the direct scan.
func TestExecute_NilFilterAggregateAbove2Pow256(t *testing.T) {
	t.Parallel()

	for _, side := range []string{"input", "output"} {
		t.Run(side, func(t *testing.T) {
			t.Parallel()
			store := newTestStore(t)
			registerLedger(t, store, "l")
			rs := newTestReadStore(t)
			attrs := attributes.New()
			batch := store.OpenWriteSession()
			for i, amount := range []*uint256.Int{new(uint256.Int).SetAllOne(), uint256.NewInt(1)} {
				pair := &raftcmdpb.VolumePair{}
				if side == "input" {
					pair.Input = commonpb.NewUint256(amount)
				} else {
					pair.Output = commonpb.NewUint256(amount)
				}
				_, err := attrs.Volume.Set(batch, domain.NewVolumeKey("l", []string{"a", "b"}[i], "USD/2", "").Bytes(), pair)
				require.NoError(t, err)
			}
			require.NoError(t, batch.Commit())
			seedPreparedQuery(t, store, attrs, "l", "q", commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, nil)

			profile := &query.QueryProfile{}
			resp, err := query.Execute(context.Background(), rs, store, attrs.Volume, attrs.PreparedQuery, attrs.Index,
				&servicepb.ExecutePreparedQueryRequest{Ledger: "l", QueryName: "q", Mode: commonpb.QueryMode_QUERY_MODE_AGGREGATE_VOLUMES}, profile, nil)
			require.NoError(t, err)
			require.Nil(t, profile.Root, "the total must come from the unfiltered fast path")
			volumes := resp.GetAggregate().GetVolumes()
			require.Len(t, volumes, 1)
			total := new(big.Int).Lsh(big.NewInt(1), 256)
			input, output, err := volumes[0].Totals()
			require.NoError(t, err)
			if side == "input" {
				require.Zero(t, total.Cmp(input))
				require.Zero(t, output.Sign())
			} else {
				require.Zero(t, input.Sign())
				require.Zero(t, total.Cmp(output))
			}

			handle, err := store.NewReadHandle()
			require.NoError(t, err)
			defer func() { _ = handle.Close() }()
			direct, err := query.AggregateAllVolumes(handle, attrs.Volume, "l", query.AggregateOptions{})
			require.NoError(t, err)
			require.True(t, proto.Equal(resp.GetAggregate(), direct))
		})
	}
}

func TestAggregateRoutes_UseMaxPrecisionFactorAbove2Pow256(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name      string
		aggregate func(*dal.Store, *attributes.Attributes) (*commonpb.AggregateResult, error)
	}{
		{
			name: "unfiltered",
			aggregate: func(store *dal.Store, attrs *attributes.Attributes) (*commonpb.AggregateResult, error) {
				handle, err := store.NewReadHandle()
				if err != nil {
					return nil, err
				}
				defer func() { _ = handle.Close() }()

				return query.AggregateAllVolumes(handle, attrs.Volume, "l", query.AggregateOptions{UseMaxPrecision: true})
			},
		},
		{
			name: "filtered",
			aggregate: func(store *dal.Store, attrs *attributes.Attributes) (*commonpb.AggregateResult, error) {
				handle, err := store.NewReadHandle()
				if err != nil {
					return nil, err
				}
				defer func() { _ = handle.Close() }()

				accounts := readstore.Slice[readstore.Asc]([][]byte{[]byte("users:alice"), []byte("users:bob")})

				return query.AggregateVolumes(handle, attrs.Volume, "l", accounts, query.AggregateOptions{UseMaxPrecision: true})
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			store := newTestStore(t)
			attrs := attributes.New()
			seedVolumes(t, store, attrs, "l",
				seededVolume{account: "users:alice", asset: "USD", input: 1, output: 1},
				seededVolume{account: "users:bob", asset: "USD/78", input: 1, output: 1},
			)

			result, err := tc.aggregate(store, attrs)
			require.NoError(t, err)
			require.Len(t, result.GetVolumes(), 1)
			want := new(big.Int).Exp(big.NewInt(10), big.NewInt(78), nil)
			want.Add(want, big.NewInt(1))
			input, output, err := result.GetVolumes()[0].Totals()
			require.NoError(t, err)
			require.Zero(t, want.Cmp(input))
			require.Zero(t, want.Cmp(output))
		})
	}
}

// The fast path must use the definition, ledger and volumes from the reserved
// snapshot even if a writer changes the live store immediately after it opens.
func TestExecute_NilFilterAggregateUsesPinnedSnapshot(t *testing.T) {
	t.Parallel()

	for _, mutation := range []string{"query deleted", "target changed", "ledger deleted"} {
		t.Run(mutation, func(t *testing.T) {
			t.Parallel()
			store := newTestStore(t)
			registerLedger(t, store, "l")
			rs := newTestReadStore(t)
			attrs := attributes.New()
			seedPreparedQuery(t, store, attrs, "l", "q", commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, nil)
			seedVolumes(t, store, attrs, "l", seededVolume{account: "a", asset: "USD/2", input: 10})

			opener := &mutatingQueryHandleStore{Store: store, afterOpen: func() {
				// The reservation must already protect history before this callback.
				require.Zero(t, rs.Leases().BeginGC(100))
				switch mutation {
				case "query deleted":
					batch := store.OpenWriteSession()
					require.NoError(t, attrs.PreparedQuery.Delete(batch, domain.PreparedQueryKey{LedgerName: "l", Name: "q"}.Bytes()))
					require.NoError(t, batch.Commit())
				case "target changed":
					seedPreparedQuery(t, store, attrs, "l", "q", commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS, nil)
				case "ledger deleted":
					batch := store.OpenWriteSession()
					require.NoError(t, state.SaveLedger(batch, "l", &commonpb.LedgerInfo{Name: "l", DeletedAt: &commonpb.Timestamp{}}))
					require.NoError(t, batch.Commit())
				}
				seedVolumes(t, store, attrs, "l", seededVolume{account: "a", asset: "USD/2", input: 999})
			}}
			profile := &query.QueryProfile{}
			resp, err := query.Execute(t.Context(), rs, opener, attrs.Volume, attrs.PreparedQuery, attrs.Index,
				&servicepb.ExecutePreparedQueryRequest{Ledger: "l", QueryName: "q", Mode: commonpb.QueryMode_QUERY_MODE_AGGREGATE_VOLUMES}, profile, nil)
			require.NoError(t, err)
			require.Len(t, resp.GetAggregate().GetVolumes(), 1)
			volume := resp.GetAggregate().GetVolumes()[0]
			require.Equal(t, "USD/2", volume.GetAsset())
			require.True(t, proto.Equal(commonpb.NewBigUintFromUint64(10), volume.GetInput()))
			require.Nil(t, profile.Root)
			require.Equal(t, uint64(100), rs.Leases().BeginGC(100), "the reservation must be released after the fast path")
		})
	}
}

func TestExecute_NilFilterAggregateValidatesPinnedTarget(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	registerLedger(t, store, "l")
	rs := newTestReadStore(t)
	attrs := attributes.New()
	seedPreparedQuery(t, store, attrs, "l", "q", commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS, nil)
	opener := &mutatingQueryHandleStore{Store: store, afterOpen: func() {
		seedPreparedQuery(t, store, attrs, "l", "q", commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, nil)
	}}
	resp, err := query.Execute(t.Context(), rs, opener, attrs.Volume, attrs.PreparedQuery, attrs.Index,
		&servicepb.ExecutePreparedQueryRequest{Ledger: "l", QueryName: "q", Mode: commonpb.QueryMode_QUERY_MODE_AGGREGATE_VOLUMES}, nil, nil)
	require.Nil(t, resp)

	var targetErr *query.ErrPreparedQueryAggregateTarget
	require.ErrorAs(t, err, &targetErr)
	require.Equal(t, commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS, targetErr.Target)
	require.Equal(t, ledgerproto.KindValidation, targetErr.Kind())
	require.Equal(t, uint64(100), rs.Leases().BeginGC(100), "validation failure must release the reservation")
}

// TestExecute_UnsupportedModeWinsOverFilterCompilation pins the guard ordering:
// an unsupported QueryMode must surface as ErrQueryModeUnsupported even when the
// stored filter has an unresolvable parameter that Compile would reject first.
// If the mode guard ran after Compile the caller would receive FILTER_COMPILATION
// instead of the mode error — the wrong error for the wrong reason.
func TestExecute_UnsupportedModeWinsOverFilterCompilation(t *testing.T) {
	t.Parallel()

	store := newTestStore(t)
	registerLedger(t, store, "l")
	rs := newTestReadStore(t)
	attrs := attributes.New()

	// Build a filter with an address param reference that has no binding supplied
	// at execution time — Compile would return FILTER_COMPILATION_ERROR if reached.
	filter := &commonpb.QueryFilter{
		Filter: &commonpb.QueryFilter_Address{
			Address: &commonpb.AddressMatch{
				Match: &commonpb.AddressMatch_ParamExact{ParamExact: "unbound_param"},
			},
		},
	}
	seedPreparedQuery(t, store, attrs, "l", "q", commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, filter)

	resp, err := query.Execute(t.Context(), rs, store, attrs.Volume, attrs.PreparedQuery, attrs.Index,
		&servicepb.ExecutePreparedQueryRequest{
			Ledger:    "l",
			QueryName: "q",
			Mode:      commonpb.QueryMode(999), // unsupported
			// no Parameters — Compile would fail on the unbound param if reached
		}, nil, nil)

	require.Nil(t, resp)

	var modeErr *query.ErrQueryModeUnsupported
	require.ErrorAs(t, err, &modeErr,
		"unsupported mode must surface before filter compilation; got: %v", err)
	require.Equal(t, commonpb.QueryMode(999), modeErr.Mode)
}

func bigUintInto(t *testing.T, value *commonpb.BigUint, dst *uint256.Int) {
	t.Helper()

	total, err := value.ToBigInt()
	require.NoError(t, err)
	require.False(t, dst.SetFromBig(total), "total %s exceeds uint256", total)
}
