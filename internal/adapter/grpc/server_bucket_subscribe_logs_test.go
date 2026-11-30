package grpc

import (
	"context"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestReadLogSubscriptionPageUsesExclusiveGlobalSequence(t *testing.T) {
	t.Parallel()
	logs := []*commonpb.Log{
		{Sequence: 1, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{Apply: &commonpb.ApplyLedgerLog{LedgerName: "first", Log: &commonpb.LedgerLog{Id: 1}}}}},
		{Sequence: 2, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{Apply: &commonpb.ApplyLedgerLog{LedgerName: "second", Log: &commonpb.LedgerLog{Id: 1}}}}},
		{Sequence: 3, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_RemovedEventsSink{RemovedEventsSink: &commonpb.RemovedEventsSinkLog{Name: "old"}}}},
	}
	store, err := dal.NewStore(t.TempDir(), noopLogger{}, noop.NewMeterProvider().Meter("test"), dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	batch := store.OpenWriteSession()
	for _, log := range logs {
		key := dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, dal.SubHistoryLog).PutUint64(log.GetSequence()).Build()
		require.NoError(t, batch.SetProto(key, log))
	}
	require.NoError(t, batch.Commit())
	impl := &BucketServiceServerImpl{store: store}
	page, err := impl.readLogSubscriptionPage(context.Background(), 0)
	require.NoError(t, err)
	require.Equal(t, logs, page)
	page, err = impl.readLogSubscriptionPage(context.Background(), 1)
	require.NoError(t, err)
	require.Equal(t, logs[1:], page)
	page, err = impl.readLogSubscriptionPage(context.Background(), 3)
	require.NoError(t, err)
	require.Empty(t, page)
}

func TestSubscribeLogsRejectsOverflowingCursor(t *testing.T) {
	t.Parallel()
	impl := &BucketServiceServerImpl{}
	err := impl.SubscribeLogs(&servicepb.SubscribeLogsRequest{AfterSequence: math.MaxUint64}, nil)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}
