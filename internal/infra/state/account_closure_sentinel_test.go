package state

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestAccountClosureSentinelLifecycle(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"closure", "closure_then_refund", "corrupt_refund"} {
		refund := mode != "closure"
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			fsm, store, attrs := newTestMachine(t)
			fsm.sentinel = dal.NewSentinelFactory(store, true)
			fsm.sentinelMode = true
			const ledger, address = "sentinel-closure", "clearing:one"
			apply := func(entries ...*raftpb.Entry) {
				t.Helper()
				result, err := fsm.ApplyEntries(t.Context(), store, entries...)
				require.NoError(t, err)
				for _, r := range result.Results {
					require.NoError(t, r.Error)
				}
			}
			apply(makeEntry(t, 1, makeProposal(1, createLedgerOrder(ledger))),
				makeEntry(t, 2, makeProposal(2, createTransactionOrder(ledger, true, newPosting("world", address, "USD", 10), newPosting("world", "clearing:two", "USD", 10)), ephemeralMetadataOrder(ledger, address), ephemeralMetadataOrder(ledger, "clearing:two"))))
			addType := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger: ledger, Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
					Data: &raftcmdpb.LedgerApplyOrder_AddAccountType{AddAccountType: &raftcmdpb.AddAccountTypeOrder{
						AccountType: &commonpb.AccountType{Name: "clearing", Pattern: "clearing:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL},
					}},
				}},
			}}}
			metadata := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger: ledger, Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
					Data: &raftcmdpb.LedgerApplyOrder_DeleteMetadata{DeleteMetadata: &raftcmdpb.DeleteMetadataOrder{
						Target: &commonpb.Target{Target: &commonpb.Target_Account{Account: &commonpb.TargetAccount{Addr: address}}},
						Key:    "owner",
					}},
				}},
			}}}
			// A NORMAL drain survives until the later metadata deletion proposal
			// classifies and closes the account. All entries share one commit.
			entries := []*raftpb.Entry{
				makeEntry(t, 3, makeProposal(3, createTransactionOrder(ledger, true, newPosting(address, "world", "USD", 10), newPosting("clearing:two", "world", "USD", 10)))),
				makeEntry(t, 4, makeProposal(4, addType)),
				makeEntry(t, 5, makeProposal(5, metadata)),
			}
			otherMetadata := metadata.CloneVT()
			otherMetadata.GetLedgerScoped().GetApply().GetDeleteMetadata().GetTarget().GetAccount().Addr = "clearing:two"
			entries = append(entries, makeEntry(t, 6, makeProposal(6, otherMetadata)))
			if refund {
				entries = append(entries, makeEntry(t, 7, makeProposal(7, createTransactionOrder(ledger, true, newPosting("world", address, "USD", 7)))))
			}
			prepared, err := fsm.PrepareEntries(t.Context(), store, entries...)
			require.NoError(t, err)
			for _, r := range prepared.Result.Results {
				require.NoError(t, r.Error)
			}
			// Deliberate corruption must still fail exact-value checks
			// after the old lifetime has been removed from the expectations.
			if mode == "corrupt_refund" {
				_, err = attrs.Volume.Set(prepared.batch, domain.NewVolumeKey(ledger, address, "USD", "").Bytes(), &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(8)})
				require.NoError(t, err)
				require.ErrorContains(t, fsm.CommitPreparedBatch(t.Context(), prepared), "volume divergence")

				return
			}
			require.NoError(t, fsm.CommitPreparedBatch(t.Context(), prepared))
			other, err := attrs.Volume.Get(store, domain.NewVolumeKey(ledger, "clearing:two", "USD", "").Bytes())
			require.NoError(t, err)
			require.Nil(t, other)
			pair, err := attrs.Volume.Get(store, domain.NewVolumeKey(ledger, address, "USD", "").Bytes())
			require.NoError(t, err)
			if refund {
				require.NotNil(t, pair)
				require.Equal(t, "7", pair.GetInput().ToBigInt().String())
				require.Zero(t, pair.GetOutput().ToBigInt().Sign())
			} else {
				require.Nil(t, pair)
			}
		})
	}
}
