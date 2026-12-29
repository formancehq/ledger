package grpc

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/internal/application/ctrl"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestListLedgersFiltersBeforePagination(t *testing.T) {
	t.Parallel()
	impl := newCheckpointGateFixture(t, func(store *dal.Store) {
		batch := store.OpenWriteSession()
		for _, name := range []string{"a", "b", "customer-c", "customer-d", "customer-e"} {
			require.NoError(t, state.SaveLedger(batch, name, &commonpb.LedgerInfo{Name: name}))
		}
		require.NoError(t, batch.Commit())
	})
	impl.localCtrl = ctrl.NewDefaultController(nil, impl.store, impl.logger, attributes.New(), impl.readStore, nil, noop.NewMeterProvider().Meter("test"), nil)
	impl.ctrl = impl.localCtrl
	filter := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_LedgerName{LedgerName: &commonpb.LedgerNameCondition{
		Match: &commonpb.LedgerNameCondition_Contains{Contains: "customer"},
	}}}
	stream := newFakeServerStream[commonpb.LedgerInfo](t)
	err := impl.ListLedgers(&servicepb.ListLedgersRequest{Options: &commonpb.ListOptions{Filter: filter, PageSize: 2}}, stream)
	require.NoError(t, err)
	require.Equal(t, []string{"customer-c", "customer-d"}, sentLedgerNames(stream))
	require.Equal(t, "customer-d", stream.trailerCursor())
}

func TestListLedgerFilterGRPCPageWalk(t *testing.T) {
	t.Parallel()
	impl := newCheckpointGateFixture(t, func(store *dal.Store) {
		attrs := attributes.New()
		batch := store.OpenWriteSession()
		for _, name := range []string{"a", "b", "customer-c", "customer-d", "customer-e", "customer-f"} {
			require.NoError(t, state.SaveLedger(batch, name, &commonpb.LedgerInfo{Name: name}))
			_, err := attrs.LedgerMetadata.Set(batch, domain.LedgerMetadataKey{LedgerName: name, Key: "environment"}.Bytes(), commonpb.NewStringValue("production"))
			require.NoError(t, err)
		}
		require.NoError(t, batch.Commit())
	})
	impl.localCtrl = ctrl.NewDefaultController(nil, impl.store, impl.logger, attributes.New(), impl.readStore, nil, noop.NewMeterProvider().Meter("test"), nil)
	impl.ctrl = impl.localCtrl
	batch := impl.store.OpenWriteSession()
	_, mutationErr := attributes.New().LedgerMetadata.Set(batch, domain.LedgerMetadataKey{LedgerName: "customer-d", Key: "environment"}.Bytes(), commonpb.NewStringValue("staging"))
	require.NoError(t, mutationErr)
	require.NoError(t, batch.Commit())
	filter, err := commonpb.DecodeQueryFilterJSON([]byte(`{"$and":[{"$contains":{"name":"customer"}},{"$match":{"metadata[environment]":"production"}}]}`), commonpb.QueryTarget_QUERY_TARGET_LEDGERS)
	require.NoError(t, err)
	for _, checkpoint := range []uint64{0, gateCheckpointID} {
		for _, reverse := range []bool{false, true} {
			options := &commonpb.ListOptions{Filter: filter, PageSize: 2, Reverse: reverse, Read: &commonpb.ReadOptions{CheckpointId: checkpoint}}
			first := newFakeServerStream[commonpb.LedgerInfo](t)
			require.NoError(t, impl.ListLedgers(&servicepb.ListLedgersRequest{Options: options}, first))
			next := first.trailer.Get(NextCursorTrailerKey)
			require.Len(t, next, 1)
			options.Cursor = next[0]
			second := newFakeServerStream[commonpb.LedgerInfo](t)
			require.NoError(t, impl.ListLedgers(&servicepb.ListLedgersRequest{Options: options}, second))
			require.Empty(t, second.trailer.Get(NextCursorTrailerKey))
			names := append(sentLedgerNames(first), sentLedgerNames(second)...)
			expected := []string{"customer-c", "customer-d", "customer-e", "customer-f"}
			if reverse {
				expected = []string{"customer-f", "customer-e", "customer-d", "customer-c"}
			}
			if checkpoint == 0 {
				expected = []string{"customer-c", "customer-e", "customer-f"}
				if reverse {
					expected = []string{"customer-f", "customer-e", "customer-c"}
				}
			}
			require.Equal(t, expected, names)
			previous := second.trailer.Get(PreviousCursorTrailerKey)
			require.Len(t, previous, 1)
			options.Cursor = previous[0]
			back := newFakeServerStream[commonpb.LedgerInfo](t)
			require.NoError(t, impl.ListLedgers(&servicepb.ListLedgersRequest{Options: options}, back))
			require.Equal(t, sentLedgerNames(first), sentLedgerNames(back))
		}
	}
}

func TestListLedgerFilterRejectsMalformedProtobuf(t *testing.T) {
	t.Parallel()
	impl, _ := newListHandlerHarness(t)
	for _, filter := range []*commonpb.QueryFilter{
		{Filter: &commonpb.QueryFilter_LedgerName{LedgerName: &commonpb.LedgerNameCondition{}}},
		{Filter: &commonpb.QueryFilter_Address{Address: &commonpb.AddressMatch{Match: &commonpb.AddressMatch_HardcodedExact{HardcodedExact: "a"}}}},
		{Filter: &commonpb.QueryFilter_Field{Field: &commonpb.FieldCondition{Field: &commonpb.FieldRef{Metadata: "x"}, Condition: &commonpb.FieldCondition_IntCond{IntCond: &commonpb.IntCondition{ParamMin: "x"}}}}},
	} {
		// A real controller performs the same validation as the HTTP decoder,
		// before touching its store. Nil stores make accidental IO fail loudly.
		impl.ctrl = ctrl.NewDefaultController(nil, nil, impl.logger, attributes.New(), nil, nil, noop.NewMeterProvider().Meter("test"), nil)
		stream := newFakeServerStream[commonpb.LedgerInfo](t)
		err := impl.ListLedgers(&servicepb.ListLedgersRequest{Options: &commonpb.ListOptions{Filter: filter}}, stream)
		require.Equal(t, codes.InvalidArgument, status.Code(convertToGRPCError(err, testLogger())))
		require.Empty(t, stream.sent)
	}
}

func TestListLedgerFilterRejectsBeforeRoutingOrCheckpointOpen(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name         string
		checkpointID uint64
	}{
		{name: "live"},
		{name: "checkpoint", checkpointID: gateCheckpointID},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			// No controller calls are expected, and no checkpoint store is wired.
			impl, _ := newListHandlerHarness(t)
			stream := newFakeServerStream[commonpb.LedgerInfo](t)
			filter := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_LedgerName{
				LedgerName: &commonpb.LedgerNameCondition{},
			}}
			err := impl.ListLedgers(&servicepb.ListLedgersRequest{Options: &commonpb.ListOptions{
				Filter: filter,
				Read:   &commonpb.ReadOptions{CheckpointId: test.checkpointID},
			}}, stream)
			require.Equal(t, codes.InvalidArgument, status.Code(convertToGRPCError(err, testLogger())))
			require.Empty(t, stream.sent)
		})
	}
}

func TestListLedgerTypedProtobufFilters(t *testing.T) {
	t.Parallel()
	impl := newCheckpointGateFixture(t, func(store *dal.Store) {
		attrs := attributes.New()
		batch := store.OpenWriteSession()
		for name, value := range map[string]*commonpb.MetadataValue{
			"signed":   commonpb.NewIntValue(42),
			"unsigned": commonpb.NewUintValue(42),
			"maximum":  commonpb.NewUintValue(math.MaxUint64),
			"datetime": {Type: &commonpb.MetadataValue_DatetimeValue{DatetimeValue: 42}},
			"null":     {Type: &commonpb.MetadataValue_NullValue{NullValue: &commonpb.NullValue{}}},
			"empty":    {},
		} {
			require.NoError(t, state.SaveLedger(batch, name, &commonpb.LedgerInfo{Name: name}))
			_, err := attrs.LedgerMetadata.Set(batch, domain.LedgerMetadataKey{LedgerName: name, Key: "n"}.Bytes(), value)
			require.NoError(t, err)
		}
		require.NoError(t, batch.Commit())
	})
	impl.ctrl = ctrl.NewDefaultController(nil, impl.store, impl.logger, attributes.New(), impl.readStore, nil, noop.NewMeterProvider().Meter("test"), nil)
	fortyTwo := uint64(42)
	maximum := uint64(math.MaxUint64)
	for _, test := range []struct {
		filter *commonpb.QueryFilter
		names  []string
	}{
		{&commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Field{Field: &commonpb.FieldCondition{Field: &commonpb.FieldRef{Metadata: "n"}, Condition: &commonpb.FieldCondition_UintCond{UintCond: &commonpb.UintCondition{Min: &fortyTwo, Max: &fortyTwo}}}}}, []string{"datetime", "signed", "unsigned"}},
		{&commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Field{Field: &commonpb.FieldCondition{Field: &commonpb.FieldRef{Metadata: "n"}, Condition: &commonpb.FieldCondition_UintCond{UintCond: &commonpb.UintCondition{Min: &maximum, Max: &maximum}}}}}, []string{"maximum"}},
		{&commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Field{Field: &commonpb.FieldCondition{Field: &commonpb.FieldRef{Metadata: "n"}, Condition: &commonpb.FieldCondition_ExistsCond{ExistsCond: &commonpb.ExistsCondition{IncludeNull: true}}}}}, []string{"datetime", "maximum", "null", "signed", "unsigned"}},
		{&commonpb.QueryFilter{Filter: &commonpb.QueryFilter_And{And: &commonpb.AndFilter{}}}, []string{"datetime", "empty", "maximum", "null", "signed", "unsigned"}},
		{&commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Or{Or: &commonpb.OrFilter{}}}, []string{}},
	} {
		stream := newFakeServerStream[commonpb.LedgerInfo](t)
		require.NoError(t, impl.ListLedgers(&servicepb.ListLedgersRequest{Options: &commonpb.ListOptions{Filter: test.filter}}, stream))
		require.Equal(t, test.names, sentLedgerNames(stream))
	}
}

func TestListLedgerFilteredMetadataReadFailure(t *testing.T) {
	t.Parallel()
	impl := newCheckpointGateFixture(t, func(store *dal.Store) {
		batch := store.OpenWriteSession()
		for _, name := range []string{"a", "b"} {
			require.NoError(t, state.SaveLedger(batch, name, &commonpb.LedgerInfo{Name: name}))
		}
		key := append(dal.DefaultBucketKey(dal.BucketZoneAttributes, dal.SubAttrLedgerMetadata), domain.LedgerMetadataKey{LedgerName: "b", Key: "broken"}.Bytes()...)
		require.NoError(t, batch.SetBytes(key, []byte{0xff}))
		require.NoError(t, batch.Commit())
	})
	impl.ctrl = ctrl.NewDefaultController(nil, impl.store, impl.logger, attributes.New(), impl.readStore, nil, noop.NewMeterProvider().Meter("test"), nil)
	filter := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_LedgerName{LedgerName: &commonpb.LedgerNameCondition{Match: &commonpb.LedgerNameCondition_Contains{Contains: ""}}}}
	filtered := newFakeServerStream[commonpb.LedgerInfo](t)
	err := impl.ListLedgers(&servicepb.ListLedgersRequest{Options: &commonpb.ListOptions{Filter: filter}}, filtered)
	require.ErrorContains(t, err, "reading filtered ledger metadata")
	require.Equal(t, []string{"a"}, sentLedgerNames(filtered))
	unfiltered := newFakeServerStream[commonpb.LedgerInfo](t)
	require.NoError(t, impl.ListLedgers(&servicepb.ListLedgersRequest{}, unfiltered))
	require.Equal(t, []string{"a", "b"}, sentLedgerNames(unfiltered))
}

func TestListLedgerFilterMetadataUsesListingSnapshot(t *testing.T) {
	t.Parallel()
	attrs := attributes.New()
	impl := newCheckpointGateFixture(t, func(store *dal.Store) {
		batch := store.OpenWriteSession()
		for _, name := range []string{"a", "b"} {
			require.NoError(t, state.SaveLedger(batch, name, &commonpb.LedgerInfo{Name: name}))
			_, err := attrs.LedgerMetadata.Set(batch, domain.LedgerMetadataKey{LedgerName: name, Key: "enabled"}.Bytes(), commonpb.NewBoolValue(true))
			require.NoError(t, err)
		}
		require.NoError(t, batch.Commit())
	})
	impl.ctrl = ctrl.NewDefaultController(nil, impl.store, impl.logger, attrs, impl.readStore, nil, noop.NewMeterProvider().Meter("test"), nil)
	filter, err := commonpb.DecodeQueryFilterJSON([]byte(`{"$match":{"metadata[enabled]":true}}`), commonpb.QueryTarget_QUERY_TARGET_LEDGERS)
	require.NoError(t, err)
	stream := NewMockServerStreamingServer[commonpb.LedgerInfo](gomock.NewController(t))
	stream.EXPECT().Context().Return(t.Context()).AnyTimes()
	var names []string
	stream.EXPECT().Send(gomock.Any()).DoAndReturn(func(ledger *commonpb.LedgerInfo) error {
		names = append(names, ledger.GetName())
		if len(names) == 1 {
			batch := impl.store.OpenWriteSession()
			_, err := attributes.New().LedgerMetadata.Set(batch, domain.LedgerMetadataKey{LedgerName: "b", Key: "enabled"}.Bytes(), commonpb.NewBoolValue(false))
			require.NoError(t, err)
			require.NoError(t, batch.Commit())
		}

		return nil
	}).AnyTimes()
	stream.EXPECT().SetTrailer(gomock.Any()).AnyTimes()
	require.NoError(t, impl.ListLedgers(&servicepb.ListLedgersRequest{Options: &commonpb.ListOptions{Filter: filter}}, stream))
	require.Equal(t, []string{"a", "b"}, names)
	fresh := newFakeServerStream[commonpb.LedgerInfo](t)
	require.NoError(t, impl.ListLedgers(&servicepb.ListLedgersRequest{Options: &commonpb.ListOptions{Filter: filter}}, fresh))
	require.Equal(t, []string{"a"}, sentLedgerNames(fresh))
}
