package state_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/application/check/auditreplay"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
)

func auditFixturePosting(source, destination, asset string, amount uint64) *commonpb.Posting {
	return &commonpb.Posting{Source: source, Destination: destination, Asset: asset, Amount: commonpb.NewUint256FromUint64(amount)}
}

func TestAuditReplayRevertPostingOrderFromProposalCapability(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name             string
		expectedPostings []*commonpb.Posting
		capability       bool
	}{
		{name: "historical proposal", expectedPostings: []*commonpb.Posting{
			auditFixturePosting("A", "world", "USD", 10), auditFixturePosting("B", "A", "USD", 10),
		}},
		{name: "reverse posting order proposal", expectedPostings: []*commonpb.Posting{
			auditFixturePosting("B", "A", "USD", 10), auditFixturePosting("A", "world", "USD", 10),
		}, capability: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store, expectedCapabilities := state.ApplyAuditRevertFixture(t, tc.capability)

			handle, err := store.NewDirectReadHandle()
			require.NoError(t, err)
			defer func() { _ = handle.Close() }()
			replayer, err := auditreplay.New(t.Context(), logging.Testing(), auditreplay.DefaultConfig())
			require.NoError(t, err)
			defer func() { require.NoError(t, replayer.Close()) }()
			for sequence := uint64(1); sequence <= 2; sequence++ {
				entry, err := query.ReadAuditEntry(t.Context(), handle, sequence)
				require.NoError(t, err)
				items, err := query.ReadAuditItems(t.Context(), handle, sequence)
				require.NoError(t, err)
				orders := make([]*raftcmdpb.Order, len(items))
				for i, item := range items {
					orders[i] = new(raftcmdpb.Order)
					require.NoError(t, orders[i].UnmarshalVT(item.GetSerializedOrder()))
				}
				logs, err := replayer.Replay(entry.GetTimestamp(), orders, entry.GetRequiredCapabilities()...)
				require.NoError(t, err)
				if sequence == 2 {
					require.Equal(t, expectedCapabilities, entry.GetRequiredCapabilities())
					got := logs[0].GetPayload().GetApply().GetLog().GetData().GetRevertedTransaction().GetRevertTransaction().GetPostings()
					require.Equal(t, tc.expectedPostings, got)
				}
			}
		})
	}
}
