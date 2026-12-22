package main

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/sdktest"
)

// pagedBalanceServer serves a balanced ledger over two ListAccounts pages:
// the credited account first, world (the offsetting debit) on the second.
type pagedBalanceServer struct {
	servicepb.UnimplementedBucketServiceServer

	failSecondPage bool
}

func balancedAccount(address, input, output, balance string) *commonpb.Account {
	return &commonpb.Account{Address: address, Volumes: []*commonpb.AccountVolume{{
		Asset: "COIN",
		Volumes: &commonpb.VolumesWithBalance{
			Input:   commonpb.MustBigUintFromDecimal(input),
			Output:  commonpb.MustBigUintFromDecimal(output),
			Balance: commonpb.MustSignedBigIntFromDecimal(balance),
		},
	}}}
}

func (s *pagedBalanceServer) ListAccounts(req *servicepb.ListAccountsRequest, stream grpc.ServerStreamingServer[commonpb.Account]) error {
	if req.GetOptions().GetCursor() == "" {
		stream.SetTrailer(metadata.Pairs("x-next-cursor", "page-2"))

		return stream.Send(balancedAccount("users:1", "10", "0", "10"))
	}
	if s.failSecondPage {
		return status.Error(codes.Internal, "account stream failed")
	}

	return stream.Send(balancedAccount("world", "0", "10", "-10"))
}

func TestCheckBalancedReadsEveryPage(t *testing.T) {
	t.Parallel()
	const balanced = "double-entry: sum of balances should be 0"
	for _, failSecond := range []bool{false, true} {
		t.Run(map[bool]string{false: "complete", true: "failed_second_page"}[failSecond], func(t *testing.T) {
			t.Parallel()
			events := sdktest.Capture(t, func() {
				client := sdktest.Client(t, &pagedBalanceServer{failSecondPage: failSecond})
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				checkBalanced(ctx, client, "sdk-paged")
			})
			if events == nil {
				return
			}
			if failSecond {
				event := sdktest.Find(t, events, "listAccounts returned unexpected error")
				require.False(t, event.Condition)
				sdktest.Absent(t, events, balanced)

				return
			}
			event := sdktest.Find(t, events, balanced)
			require.True(t, event.Condition, "world on the second page offsets the first page")
			require.Equal(t, "0", event.Details["volumes"])
		})
	}
}
