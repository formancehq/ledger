package grpc

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/pkg/proto/v3/ledgerpb"

	"github.com/formancehq/ledger/v3/internal/application/ctrl"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	commonpb "github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/pkg/pagecursor"
)

// Exercise the real ListTransactions handler/controller/cursor while its first
// stream is still sending from the checkpoint. Only the stream transport is
// mocked, so the second request must acquire the same frozen Pebble stores.
func TestListTransactionsServesOverlappingCheckpointStreams(t *testing.T) {
	t.Parallel()

	const ledger = "checkpoint-list-transactions"
	attrs := attributes.New()
	impl := newCheckpointGateFixture(t, func(store *dal.Store) {
		batch := store.OpenWriteSession()
		require.NoError(t, state.SaveLedger(batch, ledger, &ledgerpb.LedgerInfo{Name: ledger}))
		// The thirteenth row exercises the peek that produces a next-page
		// cursor while the request itself returns exactly twelve rows.
		for id := uint64(1); id <= 13; id++ {
			key := domain.TransactionKey{LedgerName: ledger, ID: id}
			_, err := attrs.Transaction.Set(batch, key.Bytes(), &commonpb.TransactionState{CreatedByLog: id})
			require.NoError(t, err)
			require.NoError(t, state.AppendLogs(batch, []*ledgerpb.Log{{
				Sequence: id,
				Payload: &ledgerpb.LogPayload{Type: &ledgerpb.LogPayload_Apply{Apply: &ledgerpb.ApplyLedgerLog{
					LedgerName: ledger,
					Log: &ledgerpb.LedgerLog{Data: &ledgerpb.LedgerLogPayload{
						Payload: &ledgerpb.LedgerLogPayload_CreatedTransaction{CreatedTransaction: &ledgerpb.CreatedTransaction{
							Transaction: &ledgerpb.Transaction{Id: id},
						}},
					}},
				}}},
			}}))
		}
		require.NoError(t, batch.Commit())
	})
	impl.localCtrl = ctrl.NewDefaultController(nil, impl.store, impl.logger, attrs, impl.readStore, nil, noop.NewMeterProvider().Meter("test"), nil)
	req := &servicepb.ListTransactionsRequest{
		Ledger: ledger,
		Options: &ledgerpb.ListOptions{
			PageSize: 12,
			Reverse:  true,
			Read:     &ledgerpb.ReadOptions{CheckpointId: gateCheckpointID},
		},
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	mocks := gomock.NewController(t)
	sending, unblock := make(chan struct{}), make(chan struct{})
	firstDone := make(chan error, 1)
	var firstRows, secondRows []uint64
	var firstTrailer, secondTrailer metadata.MD
	newStream := func(rows *[]uint64, trailer *metadata.MD, hold bool) *MockServerStreamingServer[ledgerpb.Transaction] {
		stream := NewMockServerStreamingServer[ledgerpb.Transaction](mocks)
		stream.EXPECT().Context().Return(ctx).AnyTimes()
		stream.EXPECT().Send(gomock.Any()).DoAndReturn(func(tx *ledgerpb.Transaction) error {
			*rows = append(*rows, tx.GetId())
			if hold && len(*rows) == 1 {
				close(sending)
				select {
				case <-unblock:
				case <-ctx.Done():
					return ctx.Err()
				}
			}

			return nil
		}).AnyTimes()
		stream.EXPECT().SetTrailer(gomock.Any()).Do(func(md metadata.MD) {
			*trailer = metadata.Join(*trailer, md)
		}).AnyTimes()

		return stream
	}
	first := newStream(&firstRows, &firstTrailer, true)
	second := newStream(&secondRows, &secondTrailer, false)
	// Always let the first handler finish and close its cursor/stores before
	// fixture cleanup, including when the second open fails on the old code.
	var firstResult *error
	defer func() {
		close(unblock)
		if firstResult == nil {
			select {
			case err := <-firstDone:
				firstResult = &err
			case <-time.After(5 * time.Second):
				t.Error("first ListTransactions handler did not finish")

				return
			}
		}
		require.NoError(t, *firstResult)
		require.Equal(t, []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}, firstRows)
		require.Equal(t, []string{pagecursor.Cursor{Key: "12"}.Encode()}, firstTrailer.Get(NextCursorTrailerKey))
	}()
	go func() { firstDone <- impl.ListTransactions(req, first) }()
	select {
	case <-sending:
	case err := <-firstDone:
		firstResult = &err
		t.Fatalf("first handler ended before sending a row: %v", err)
	case <-ctx.Done():
		t.Fatal("first handler did not reach the sending barrier")
	}
	err := impl.ListTransactions(req, second)
	if err != nil {
		t.Logf("raw=%v; gRPC=%s", err, status.Code(convertToGRPCError(err, testLogger())))
	}
	require.NoError(t, err, "a second ListTransactions stream must succeed while the first still holds its checkpoint stores")
	require.Equal(t, []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}, secondRows)
	require.Equal(t, []string{pagecursor.Cursor{Key: "12"}.Encode()}, secondTrailer.Get(NextCursorTrailerKey))
}
