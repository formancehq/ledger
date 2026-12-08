package main

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/sdktest"
)

type typedVolumeSDKServer struct {
	servicepb.UnimplementedBucketServiceServer

	list []*commonpb.Account
	get  map[string]*commonpb.Account
}

func (s *typedVolumeSDKServer) ListAccounts(_ *servicepb.ListAccountsRequest, stream grpc.ServerStreamingServer[commonpb.Account]) error {
	for _, account := range s.list {
		if err := stream.Send(account); err != nil {
			return err
		}
	}

	return nil
}

func (s *typedVolumeSDKServer) GetAccount(_ context.Context, req *servicepb.GetAccountRequest) (*commonpb.Account, error) {
	if account, ok := s.get[req.GetAddress()]; ok {
		return account, nil
	}

	return &commonpb.Account{Address: req.GetAddress()}, nil
}

func typedAccount(address string, volumes *commonpb.VolumesWithBalance) *commonpb.Account {
	return &commonpb.Account{Address: address, Volumes: []*commonpb.AccountVolume{{Asset: "COIN", Color: "blue", Volumes: volumes}}}
}

func typedVolumes(input, output, balance string) *commonpb.VolumesWithBalance {
	return &commonpb.VolumesWithBalance{
		Input:   commonpb.MustBigUintFromDecimal(input),
		Output:  commonpb.MustBigUintFromDecimal(output),
		Balance: commonpb.MustSignedBigIntFromDecimal(balance),
	}
}

func TestTypedVolumeValidationSDK(t *testing.T) {
	if !assert.Enabled {
		t.Skip("requires enable_antithesis_sdk for SDK emission")
	}
	t.Parallel()
	const (
		balanced          = "double-entry: sum of balances should be 0"
		consistent        = "reported balance and volumes should be consistent"
		matching          = "list/get balance pair verified matching"
		doubleEntryAbsent = "double-entry: account volume balance field is absent"
		doubleEntryBad    = "double-entry: account volume balance is invalid"
		listMissing       = "cross-check: account volume has missing required fields"
		listBad           = "cross-check: account volume has invalid typed amount"
		getAbsent         = "cross-check: GetAccount volume balance is absent"
		getBad            = "cross-check: GetAccount volume balance is invalid"
		accountMissing    = "account volume entry has missing required fields"
		accountBalanceBad = "account volume balance is invalid"
	)
	failures := []string{
		doubleEntryAbsent, doubleEntryBad, listMissing, listBad, getAbsent, getBad,
		accountMissing, "account volume input is invalid", "account volume output is invalid", accountBalanceBad,
	}
	withBalance := func(balance *commonpb.SignedBigInt) *commonpb.VolumesWithBalance {
		v := typedVolumes("10", "0", "10")
		v.Balance = balance

		return v
	}
	world := typedAccount("world", typedVolumes("0", "10", "-10"))
	healthyUser := typedAccount("users:1", typedVolumes("10", "0", "10"))
	for _, tc := range []struct {
		name     string
		list     []*commonpb.Account
		get      *commonpb.Account
		failures []string
	}{
		{
			name: "healthy",
			list: []*commonpb.Account{world, healthyUser},
			get:  healthyUser,
		},
		{
			name:     "list_balance_absent",
			list:     []*commonpb.Account{typedAccount("users:1", withBalance(nil))},
			get:      healthyUser,
			failures: []string{doubleEntryAbsent, listMissing},
		},
		{
			name:     "list_balance_invalid",
			list:     []*commonpb.Account{typedAccount("users:1", withBalance(&commonpb.SignedBigInt{Negative: true}))},
			get:      healthyUser,
			failures: []string{doubleEntryBad, listBad},
		},
		{
			name:     "get_balance_absent",
			list:     []*commonpb.Account{healthyUser, world},
			get:      typedAccount("users:1", withBalance(nil)),
			failures: []string{accountMissing, getAbsent},
		},
		{
			name:     "get_balance_invalid",
			list:     []*commonpb.Account{healthyUser, world},
			get:      typedAccount("users:1", withBalance(&commonpb.SignedBigInt{Negative: true})),
			failures: []string{accountBalanceBad, getBad},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			events := sdktest.Capture(t, func() {
				get := map[string]*commonpb.Account{"world": world, "users:1": tc.get}
				client := sdktest.Client(t, &typedVolumeSDKServer{list: tc.list, get: get})
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				checkBalanced(ctx, client, "sdk-typed")
				checkAccountBalances(ctx, client, "sdk-typed")
				checkVolumesConsistent(ctx, client, "sdk-typed", 100)
			})
			if events == nil {
				return
			}
			for _, failure := range failures {
				if !slices.Contains(tc.failures, failure) {
					sdktest.Absent(t, events, failure)
				}
			}
			for _, failure := range tc.failures {
				event := sdktest.Find(t, events, failure)
				require.Equal(t, "Unreachable", event.DisplayType)
				require.False(t, event.MustHit)
				require.False(t, event.Condition)
				require.Equal(t, "sdk-typed", event.Details["ledger"])
				require.Equal(t, "COIN", event.Details["asset"])
				require.Equal(t, "blue", event.Details["color"])
				require.Contains(t, []any{event.Details["account"], event.Details["address"]}, "users:1")
			}
			// Skipped buckets must not unbalance the double-entry sum.
			event := sdktest.Find(t, events, balanced)
			require.Equal(t, "Always", event.DisplayType)
			require.True(t, event.Condition)
			if tc.failures == nil {
				event = sdktest.Find(t, events, consistent)
				require.Equal(t, "Always", event.DisplayType)
				require.True(t, event.Condition)
				require.True(t, sdktest.Find(t, events, matching).MustHit)

				return
			}
			// users:1 is listed first, so a wrongly verified pair would be the
			// one observation the SDK keeps for this message.
			for _, event := range events {
				if event.Message == matching {
					require.NotEqual(t, "users:1", event.Details["account"])
				}
			}
		})
	}
}
