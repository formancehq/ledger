package grpc

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

type failingAnalyzeTransactionsStream struct {
	servicepb.BucketService_AnalyzeTransactionsServer

	ctx   context.Context
	err   error
	sends int
}

func (s *failingAnalyzeTransactionsStream) Context() context.Context { return s.ctx }

func (s *failingAnalyzeTransactionsStream) Send(*servicepb.AnalyzeTransactionsEvent) error {
	s.sends++

	return s.err
}

func TestAnalyzeTransactionsStopsAfterProgressSendFailure(t *testing.T) {
	t.Parallel()
	sendErr := errors.New("progress stream closed")
	stream := &failingAnalyzeTransactionsStream{ctx: t.Context(), err: sendErr}
	controller := NewMockController(gomock.NewController(t))
	controller.EXPECT().AnalyzeTransactions(gomock.Any(), "ledger", uint32(0), gomock.Any()).DoAndReturn(
		func(ctx context.Context, _ string, _ uint32, progress func(uint64, uint64)) (*servicepb.AnalyzeTransactionsResponse, error) {
			progress(1, 10)
			require.ErrorIs(t, ctx.Err(), context.Canceled, "failed send must stop the scan")
			progress(2, 10)

			return nil, ctx.Err()
		},
	)
	server := &BucketServiceServerImpl{ctrl: controller}
	err := server.AnalyzeTransactions(&servicepb.AnalyzeTransactionsRequest{Ledger: "ledger"}, stream)
	require.ErrorIs(t, err, sendErr)
	require.Equal(t, 1, stream.sends, "no further progress or result should be sent")
}
