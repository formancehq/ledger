package state

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestEphemeralOrderLifecycleAtomicityAndAccounting(t *testing.T) {
	t.Parallel()
	for _, scenario := range []string{"repeated_recreation", "same_transaction", "another_asset", "another_color", "skipped_order", "rejected_batch"} {
		t.Run(scenario, func(t *testing.T) {
			t.Parallel()
			machine, store, attrs := newTestMachine(t)
			machine.sentinelMode = true
			machine.sentinel = dal.NewSentinelFactory(store, true)
			const ledger, account = "lifecycle", "ephemeral:one"
			apply := func(index uint64, orders ...*raftcmdpb.Order) *ApplyEntriesResult {
				t.Helper()
				result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, index, func() *raftcmdpb.Proposal {
					proposal := makeProposal(index, orders...)
					for _, order := range orders {
						if reference := order.GetLedgerScoped().GetApply().GetCreateTransaction().GetReference(); reference != "" {
							id, _ := attributes.MakeKey((domain.TransactionReferenceKey{LedgerName: ledger, Reference: reference}).Bytes())
							proposal.ExecutionPlan.Attributes = append(proposal.ExecutionPlan.Attributes, declareTestPlan(id, dal.SubAttrReference))
						}
						for _, posting := range order.GetLedgerScoped().GetApply().GetCreateTransaction().GetPostings() {
							if posting.GetColor() == "" {
								continue
							}
							for _, address := range []string{posting.GetSource(), posting.GetDestination()} {
								key := domain.NewVolumeKey(ledger, address, posting.GetAsset(), posting.GetColor())
								volume, owner := declareAccountTestPlan(key.AccountKey, key.Bytes(), dal.SubAttrVolume)
								proposal.ExecutionPlan.Attributes = append(proposal.ExecutionPlan.Attributes, volume, owner)
							}
						}
					}
					proposal.ExecutionPlan.Attributes = uniqueTestPlans(proposal.GetExecutionPlan().GetAttributes())

					return proposal
				}()))
				require.NoError(t, err)

				return result
			}
			require.NoError(t, apply(1, createLedgerOrderWithAccountTypes(ledger, map[string]*commonpb.AccountType{"ephemeral": {Name: "ephemeral", Pattern: "ephemeral:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL}})).Results[0].Error)
			move := func(source, destination, asset string, amount int64) *raftcmdpb.Order {
				return createTransactionOrder(ledger, false, newPosting(source, destination, asset, amount))
			}
			seed := move("world", account, "USD", 10)
			seed.GetLedgerScoped().GetApply().GetCreateTransaction().Reference = "seed"
			if scenario == "another_color" {
				colored := newPosting("world", account, "USD", 5)
				colored.Color = "RED"
				seed.GetLedgerScoped().GetApply().GetCreateTransaction().Postings = append(seed.GetLedgerScoped().GetApply().GetCreateTransaction().Postings, colored)
			}
			require.NoError(t, apply(2, seed).Results[0].Error)
			key := domain.AccountKey{LedgerName: ledger, Account: account}
			prior, err := attrs.AccountIncarnation.Get(store, key.Bytes())
			require.NoError(t, err)
			var orders []*raftcmdpb.Order
			switch scenario {
			case "repeated_recreation":
				orders = []*raftcmdpb.Order{move(account, "world", "USD", 10), move("world", account, "USD", 7), move(account, "world", "USD", 7), move("world", account, "USD", 3)}
			case "same_transaction":
				orders = []*raftcmdpb.Order{createTransactionOrder(ledger, false, newPosting(account, "world", "USD", 10), newPosting("world", account, "USD", 3))}
			case "another_color":
				orders = []*raftcmdpb.Order{move(account, "world", "USD", 10), move("world", account, "USD", 3)}
			case "another_asset":
				orders = []*raftcmdpb.Order{move("world", account, "EUR", 5), move(account, "world", "USD", 10), move("world", account, "USD", 3)}
			case "skipped_order":
				skipped := createTransactionOrder(ledger, false, newPosting(account, "world", "USD", 10), newPosting(account, "world", "USD", 1))
				skipped.GetLedgerScoped().GetApply().GetCreateTransaction().Reference = "seed"
				skipped.GetLedgerScoped().GetApply().SkippableReasons = []commonpb.ErrorReason{commonpb.ErrorReason_ERROR_REASON_TRANSACTION_REFERENCE_CONFLICT}
				orders = []*raftcmdpb.Order{skipped, move("world", account, "USD", 3)}
			case "rejected_batch":
				orders = []*raftcmdpb.Order{move(account, "world", "USD", 10), move("world", account, "USD", 3), move(account, "world", "USD", 4)}
			}
			result := apply(3, orders...)
			current, err := attrs.AccountIncarnation.Get(store, key.Bytes())
			require.NoError(t, err)
			require.NotNil(t, current)
			volume, err := attrs.Volume.Get(store, domain.NewVolumeKey(ledger, account, "USD", "").Bytes())
			require.NoError(t, err)
			require.NotNil(t, volume)
			switch scenario {
			case "repeated_recreation":
				require.NoError(t, result.Results[0].Error)
				require.Greater(t, current.GetBirthSequence(), prior.GetBirthSequence())
				require.Equal(t, "3", volume.GetInput().ToBigInt().String())
				require.Zero(t, volume.GetOutput().ToBigInt().Sign())
				for _, i := range []int{0, 2} {
					require.Equal(t, []string{account}, result.Results[0].Logs[i].GetCreatedLog().GetPayload().GetApply().GetLog().GetPurgedAccounts())
				}
			case "same_transaction":
				require.NoError(t, result.Results[0].Error)
				require.Equal(t, prior.GetBirthSequence(), current.GetBirthSequence())
				require.Equal(t, "13", volume.GetInput().ToBigInt().String())
				require.Equal(t, "10", volume.GetOutput().ToBigInt().String())
			case "another_asset", "another_color":
				require.NoError(t, result.Results[0].Error)
				require.Equal(t, prior.GetBirthSequence(), current.GetBirthSequence())
				require.Equal(t, uint64(2), current.GetLiveVolumeCount())
				require.Equal(t, "3", volume.GetInput().ToBigInt().String())
				require.Zero(t, volume.GetOutput().ToBigInt().Sign())
			case "skipped_order":
				require.NoError(t, result.Results[0].Error)
				require.Equal(t, prior.GetBirthSequence(), current.GetBirthSequence())
				require.Equal(t, "13", volume.GetInput().ToBigInt().String())
				require.Zero(t, volume.GetOutput().ToBigInt().Sign())
			case "rejected_batch":
				require.Error(t, result.Results[0].Error)
				require.True(t, prior.EqualVT(current))
				require.Equal(t, "10", volume.GetInput().ToBigInt().String())
				require.Zero(t, volume.GetOutput().ToBigInt().Sign())
				require.NoError(t, apply(4, move(account, "world", "USD", 10)).Results[0].Error, "a rejected proposal must not publish its incarnation or volume resets to cache")
			}
		})
	}
}
