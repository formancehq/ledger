//go:build e2e

package business

import (
	"math/big"
	"time"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/pkg/actions"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// `has asset` lists the accounts that hold a volume cell of the asset, so the
// answer is the same whether the same transactions were committed in one bulk
// or in several.
var _ = Describe("AccountHasAssetBatching", func() {
	hasUSD2Filter := &commonpb.QueryFilter{
		Filter: &commonpb.QueryFilter_AccountHasAsset{
			AccountHasAsset: &commonpb.AccountHasAssetCondition{AssetBase: "USD", Precision: 2},
		},
	}

	move := func(ledger, source, destination, color string) *servicepb.Request {
		posting := actions.NewPosting(source, destination, big.NewInt(100), "USD/2")
		posting.Color = color

		return actions.CreateTransactionAction(ledger, []*commonpb.Posting{posting}, nil, nil)
	}
	apply := func(reqs ...*servicepb.Request) {
		_, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("", reqs...))
		Expect(err).To(Succeed())
	}
	createIndex := func(ledger string) {
		apply(actions.CreateAccountAssetIndexAction(ledger))
		Expect(actions.WaitForAccountAssetIndexReady(sharedCtx, sharedClient, ledger)).To(Succeed())
	}

	DescribeTable("fund and drain",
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
			}}, actions.AddAccountTypeAction(ledger, "bank", "bank:{id}"),
				actions.AddAccountTypeAction(ledger, "staging", "staging:{id}"))
			if indexFirst {
				createIndex(ledger)
			}

			// EPHEMERAL, two bulks: the funded cell survives the first commit.
			apply(move(ledger, "world", "transit:split", ""))
			apply(move(ledger, "transit:split", "world", ""))
			// EPHEMERAL, one bulk: the cell is created and drained before commit.
			apply(move(ledger, "world", "transit:single", ""), move(ledger, "transit:single", "world", ""))
			// EPHEMERAL, two colors: draining one keeps the other cell.
			apply(move(ledger, "world", "transit:colors", "RED"), move(ledger, "world", "transit:colors", ""))
			apply(move(ledger, "transit:colors", "world", "RED"))
			// NORMAL: a drained cell is kept at zero balance.
			apply(move(ledger, "world", "bank:drained", ""))
			apply(move(ledger, "bank:drained", "world", ""))
			// Cells persisted before their type became TRANSIENT are kept until
			// drained, then purged; a purged or never-persisted TRANSIENT cell
			// is not held.
			apply(
				move(ledger, "world", "staging:kept", ""), move(ledger, "world", "staging:kept", ""),
				move(ledger, "world", "staging:drained", ""),
				move(ledger, "world", "staging:reused", ""),
			)
			apply(actions.RemoveAccountTypeAction(ledger, "staging"),
				actions.AddAccountTypeWithPersistenceAction(ledger, "staging", "staging:{id}",
					commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT))
			apply(
				move(ledger, "staging:kept", "world", ""),
				move(ledger, "staging:drained", "world", ""),
				move(ledger, "staging:reused", "world", ""),
			)
			apply(move(ledger, "world", "staging:reused", ""), move(ledger, "staging:reused", "world", ""))
			apply(move(ledger, "world", "staging:fresh", ""), move(ledger, "staging:fresh", "world", ""))
			// Touched last, it tells when the index has caught up.
			apply(move(ledger, "world", "bank:marker", ""))

			if !indexFirst {
				createIndex(ledger)
			}

			Eventually(func(g Gomega) {
				accounts, err := actions.ListAccountsFiltered(sharedCtx, sharedClient, ledger, 0, "", hasUSD2Filter)
				g.Expect(err).To(Succeed())
				addresses := make([]string, len(accounts))
				for i, a := range accounts {
					addresses[i] = a.Address
				}
				g.Expect(addresses).To(ConsistOf("world", "transit:colors", "bank:drained", "staging:kept", "bank:marker"))
			}).Within(10 * time.Second).ProbeEvery(200 * time.Millisecond).Should(Succeed())
		},
		Entry("index READY before the transactions (live fold)", "has-asset-batching-live", true),
		Entry("index created after the transactions (backfill)", "has-asset-batching-backfill", false),
	)
})
