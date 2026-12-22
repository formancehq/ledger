package main

import (
	"context"
	"net"
	"net/http"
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

	const marker = "v2:1:2:1:3:1"
	for _, tc := range []struct {
		name    string
		ledgers map[string]string
		wantErr string
	}{
		{name: "all ledgers marked", ledgers: map[string]string{"fixture-s00": marker, "fixture-b00": marker}},
		{name: "first ledger readable before population", ledgers: map[string]string{"fixture-s00": ""}, wantErr: "no matching seed completion marker"},
		{name: "later ledger missing", ledgers: map[string]string{"fixture-s00": marker}, wantErr: "fixture-b00\" is missing"},
		{name: "legacy fixture could be skewed", ledgers: map[string]string{"fixture-s00": "v1:1:2:1:3"}, wantErr: "no matching seed completion marker"},
		{name: "different settlement group", ledgers: map[string]string{"fixture-s00": "v2:1:2:1:3:0"}, wantErr: "no matching seed completion marker"},
		{name: "different fixture size", ledgers: map[string]string{"fixture-s00": "v2:1:2:1:8:1"}, wantErr: "no matching seed completion marker"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			conn := connectFixture(t, seedFixtureServer{ledgers: tc.ledgers})

			b := &bench{
				cfg:    config{run: "fixture", ledgers: 1, accounts: 2, bigLedgers: 1, bigAccounts: 3, settleGroup: 1},
				client: conn,
			}
			err := b.seed(t.Context())
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.ErrorContains(t, err, "choose a fresh -run prefix")

				return
			}
			require.NoError(t, err)
		})
	}
}

func connectFixture(t *testing.T, fixture servicepb.BucketServiceServer) servicepb.BucketServiceClient {
	t.Helper()

	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	servicepb.RegisterBucketServiceServer(server, fixture)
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

	return servicepb.NewBucketServiceClient(conn)
}

type cancellationFixtureServer struct {
	seedFixtureServer

	writes chan []string
}

func (s cancellationFixtureServer) BatchAggregateVolumes(_ context.Context, req *servicepb.BatchAggregateVolumesRequest) (*servicepb.BatchAggregateVolumesResponse, error) {
	return &servicepb.BatchAggregateVolumesResponse{Results: make([]*commonpb.AggregateResult, len(req.GetItems()))}, nil
}

func (s cancellationFixtureServer) Apply(ctx context.Context, req *servicepb.ApplyRequest) (*servicepb.ApplyResponse, error) {
	var ledgers []string
	for _, item := range req.GetUnsigned().GetRequests() {
		ledgers = append(ledgers, item.GetApply().GetLedger())
	}
	select {
	case s.writes <- ledgers:
		return &servicepb.ApplyResponse{}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestCancellationWritePreservesSettlementGroupOnReuse(t *testing.T) {
	t.Parallel()

	const marker = "v2:3:2:1:3:2"
	fixture := cancellationFixtureServer{
		seedFixtureServer: seedFixtureServer{ledgers: map[string]string{
			"fixture-s00": marker, "fixture-s01": marker, "fixture-s02": marker, "fixture-b00": marker,
		}},
		writes: make(chan []string, 1),
	}
	b, _ := pprofStub(t, func(w http.ResponseWriter, _ *http.Request, _ int64) {
		_, _ = w.Write([]byte(profileWith(0))) // The fixture has no running batch handlers.
	})
	b.client = connectFixture(t, fixture)
	b.cfg.run = "fixture"
	b.cfg.ledgers, b.cfg.accounts = 3, 2
	b.cfg.bigLedgers, b.cfg.bigAccounts = 1, 3
	b.cfg.settleGroup = 2
	b.report = map[string]any{}

	require.NoError(t, b.seed(t.Context()))
	require.NoError(t, b.cancel(t.Context()))

	reused := &bench{cfg: b.cfg, client: b.client}
	require.NoError(t, reused.seed(t.Context()))
	select {
	case ledgers := <-fixture.writes:
		require.Equal(t, []string{"fixture-s00", "fixture-s01"}, ledgers)
		require.Equal(t, reused.settlementLedgers(), ledgers)
	default:
		t.Fatal("cancellation scenario did not write the settlement")
	}
}
