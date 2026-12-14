package main

import (
	"context"
	"net"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

type seedFixtureServer struct {
	servicepb.UnimplementedBucketServiceServer

	ledgers map[string]string
}

func (s seedFixtureServer) GetLedger(_ context.Context, req *servicepb.GetLedgerRequest) (*commonpb.LedgerInfo, error) {
	marker, exists := s.ledgers[req.GetLedger()]
	if !exists {
		return nil, status.Error(codes.NotFound, "ledger does not exist")
	}
	if marker == "" {
		return &commonpb.LedgerInfo{}, nil
	}

	return &commonpb.LedgerInfo{Metadata: commonpb.MetadataFromGoMap(map[string]string{seedMarkerKey: marker})}, nil
}

func (s seedFixtureServer) AggregateVolumes(ctx context.Context, req *servicepb.AggregateVolumesRequest) (*commonpb.AggregateResult, error) {
	_, err := s.GetLedger(ctx, &servicepb.GetLedgerRequest{Ledger: req.GetLedger()})
	if err != nil {
		return nil, err
	}

	return &commonpb.AggregateResult{}, nil
}

func TestSeedReuseRequiresCompleteMatchingFixture(t *testing.T) {
	t.Parallel()

	const marker = "v1:1:2:1:3"
	for _, tc := range []struct {
		name    string
		ledgers map[string]string
		wantErr string
	}{
		{name: "all ledgers marked", ledgers: map[string]string{"fixture-s00": marker, "fixture-b00": marker}},
		{name: "first ledger readable before population", ledgers: map[string]string{"fixture-s00": ""}, wantErr: "no matching seed completion marker"},
		{name: "later ledger missing", ledgers: map[string]string{"fixture-s00": marker}, wantErr: "fixture-b00\" is missing"},
		{name: "different fixture size", ledgers: map[string]string{"fixture-s00": "v1:1:2:1:8"}, wantErr: "no matching seed completion marker"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			listener := bufconn.Listen(1 << 20)
			server := grpc.NewServer()
			servicepb.RegisterBucketServiceServer(server, seedFixtureServer{ledgers: tc.ledgers})
			done := make(chan error, 1)
			go func() { done <- server.Serve(listener) }()
			t.Cleanup(func() {
				server.Stop()
				if err := <-done; err != nil {
					require.ErrorIs(t, err, grpc.ErrServerStopped)
				}
			})
			conn, err := grpc.NewClient("passthrough:///fixture",
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
					return listener.DialContext(ctx)
				}))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, conn.Close()) })

			b := &bench{
				cfg:    config{run: "fixture", ledgers: 1, accounts: 2, bigLedgers: 1, bigAccounts: 3},
				client: servicepb.NewBucketServiceClient(conn),
			}
			err = b.seed(t.Context())
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.ErrorContains(t, err, "choose a fresh -run prefix")

				return
			}
			require.NoError(t, err)
		})
	}
}
