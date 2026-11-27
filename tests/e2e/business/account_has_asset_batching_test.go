//go:build e2e

package business

import (
	"math/big"
	"slices"
	"time"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/pkg/actions"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The same transactions, committed in one bulk or in two, must give the same
// `has asset` answer for an EPHEMERAL account funded then drained to zero.
var _ = Describe("AccountHasAssetBatching", func() {
	hasUSD2Filter := &commonpb.QueryFilter{
		Filter: &commonpb.QueryFilter_AccountHasAsset{
			AccountHasAsset: &commonpb.AccountHasAssetCondition{AssetBase: "USD", Precision: 2},
		},
	}

	fund := func(ledger, account string) *servicepb.Request {
		return actions.CreateTransactionAction(ledger, []*commonpb.Posting{
			actions.NewPosting("world", account, big.NewInt(100), "USD/2"),
		}, nil, nil)
	}
	drain := func(ledger, account string) *servicepb.Request {
		return actions.CreateTransactionAction(ledger, []*commonpb.Posting{
			actions.NewPosting(account, "world", big.NewInt(100), "USD/2"),
		}, nil, nil)
	}
	apply := func(reqs ...*servicepb.Request) {
		_, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("", reqs...))
		Expect(err).To(Succeed())
	}
	createIndex := func(ledger string) {
		apply(actions.CreateAccountAssetIndexAction(ledger))
		Expect(actions.WaitForAccountAssetIndexReady(sharedCtx, sharedClient, ledger)).To(Succeed())
	}

	DescribeTable("fund and drain on an EPHEMERAL account",
		func(ledger string, indexFirst bool) {
			apply(actions.CreateLedgerAction(ledger, nil))
			apply(&servicepb.Request{Type: &servicepb.Request_AddAccountType{
				AddAccountType: &servicepb.AddAccountTypeLedgerRequest{
					Ledger: ledger,
					AccountType: &commonpb.AccountType{
						Name:        "transit",
						Pattern:     "transit:{id}",
						Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL,
					},
				},
			}}, actions.AddAccountTypeAction(ledger, "bank", "bank:{id}"))
			if indexFirst {
				createIndex(ledger)
			}

			// Two bulks: the funded cell survives the first commit.
			apply(fund(ledger, "transit:split"))
			apply(drain(ledger, "transit:split"))
			// One bulk: the cell is created and drained before commit.
			apply(fund(ledger, "transit:single"), drain(ledger, "transit:single"))
			// A NORMAL account touched last tells when the index has caught up.
			apply(fund(ledger, "bank:marker"))

			if !indexFirst {
				createIndex(ledger)
			}

			var addresses []string
			Eventually(func(g Gomega) {
				accounts, err := actions.ListAccountsFiltered(sharedCtx, sharedClient, ledger, 0, "", hasUSD2Filter)
				g.Expect(err).To(Succeed())
				addresses = addresses[:0]
				for _, a := range accounts {
					addresses = append(addresses, a.Address)
				}
				g.Expect(addresses).To(ContainElement("bank:marker"))
			}).Within(10 * time.Second).ProbeEvery(200 * time.Millisecond).Should(Succeed())

			Expect(addresses).To(ContainElement("world"))
			Expect(slices.Contains(addresses, "transit:split")).To(Equal(slices.Contains(addresses, "transit:single")),
				"has asset USD/2 = %v: membership must not depend on how the same transactions were batched", addresses)
		},
		Entry("index READY before the transactions (live fold)", "has-asset-batching-live", true),
		Entry("index created after the transactions (backfill)", "has-asset-batching-backfill", false),
	)
})

