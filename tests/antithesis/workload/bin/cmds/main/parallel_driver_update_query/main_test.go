package main

import (
	"context"
	"fmt"
	"testing"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/pkg/actions"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal"
	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/drivertest"
	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/sdktest"
)

func TestUpdateQueryDriver(t *testing.T) {
	if !assert.Enabled {
		t.Skip("requires enable_antithesis_sdk for SDK emission")
	}
	drivertest.CheckDriver(t, main,
		"should be able to update prepared query",
		"updated query should return a response",
	)
}

func TestPreparedQueryFilters(t *testing.T) {
	// StartServer configures the driver's process environment.
	ctx, client := drivertest.StartServer(t)
	const ledger = "filters"
	const target = commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS
	_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("seed", actions.CreateLedgerAction(ledger, nil)))
	require.NoError(t, err)

	// Exercise every Hegel choice, independent of which one the driver draws.
	for i, change := range filterChanges() {
		name := fmt.Sprintf("change-%d", i)
		require.False(t, proto.Equal(change.before, change.after))
		require.NoError(t, actions.CreatePreparedQuery(ctx, client, name, ledger, target, change.before))
		require.NoError(t, actions.UpdatePreparedQuery(ctx, client, ledger, name, target, change.after))
		resp, err := actions.ExecutePreparedQuery(ctx, client, ledger, name, commonpb.QueryMode_QUERY_MODE_LIST, 100)
		require.NoError(t, err)
		require.NotNil(t, resp.GetCursor())
	}

	// The old generator submitted these exact addresses as prefixes.
	for _, address := range []string{"world", "users:0", "users:1"} {
		invalid := actions.AddressPrefixFilter(address)
		for _, err := range []error{
			actions.CreatePreparedQuery(ctx, client, "bad-prefix", ledger, target, invalid),
			actions.UpdatePreparedQuery(ctx, client, ledger, "change-0", target, invalid),
		} {
			require.Equal(t, codes.InvalidArgument, status.Code(err))
			require.Equal(t, domain.ErrReasonFilterCompilation, internal.ErrorReason(err))
		}
	}
}

func TestFailedUpdateCannotSatisfyCoverage(t *testing.T) {
	if !assert.Enabled {
		t.Skip("requires enable_antithesis_sdk for SDK emission")
	}
	for _, code := range []codes.Code{codes.Unavailable, codes.InvalidArgument} {
		t.Run(code.String(), func(t *testing.T) {
			drivertest.CheckEmissions(t, func() {
				var calls []string
				client := sdktest.Client(t, &servicepb.UnimplementedBucketServiceServer{}, grpc.WithUnaryInterceptor(
					func(_ context.Context, _ string, req, _ any, _ *grpc.ClientConn, _ grpc.UnaryInvoker, _ ...grpc.CallOption) error {
						action := req.(*servicepb.ApplyRequest).GetUnsigned().GetRequests()[0]
						switch {
						case action.GetCreatePreparedQuery() != nil:
							calls = append(calls, "create")
						case action.GetUpdatePreparedQuery() != nil:
							calls = append(calls, "update")

							return status.Error(code, "injected update error")
						case action.GetDeletePreparedQuery() != nil:
							calls = append(calls, "cleanup")
						}

						return nil
					}))
				runUpdate(t.Context(), client, "ledger", "query", filterChanges()[0])
				require.Equal(t, []string{"create", "update", "cleanup"}, calls)
			}, func(records []drivertest.Assertion) {
				var failed, unexpected bool
				for _, record := range records {
					if !record.Hit {
						continue
					}
					switch record.Message {
					case "should be able to update prepared query":
						require.False(t, record.Condition)
						failed = true
					case "prepared query update returned unexpected error":
						require.False(t, record.Condition)
						unexpected = true
					case "updated query should return a response":
						t.Fatal("executed after a failed update")
					}
				}
				require.Equal(t, code == codes.InvalidArgument, failed)
				require.Equal(t, code == codes.InvalidArgument, unexpected)
			})
		})
	}
}
