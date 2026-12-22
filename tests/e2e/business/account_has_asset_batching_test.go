//go:build e2e

package business

import (
	"math/big"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/pkg/actions"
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
			apply(actions.AddAccountTypeAction(ledger, "bank", "bank:{id}"))
			if indexFirst {
				createIndex(ledger)
			}

			// NORMAL: a drained cell is kept at zero balance.
			apply(move(ledger, "world", "bank:drained", ""))
			apply(move(ledger, "bank:drained", "world", ""))
			// A cell created and drained within one bulk is retained too.
			apply(move(ledger, "world", "bank:wash", ""), move(ledger, "bank:wash", "world", ""))
			// Membership covers every color, including a drained color.
			apply(move(ledger, "world", "bank:colors", "RED"), move(ledger, "world", "bank:colors", ""))
			apply(move(ledger, "bank:colors", "world", "RED"))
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
				g.Expect(addresses).To(ConsistOf("world", "bank:drained", "bank:wash", "bank:colors", "bank:marker"))
			}).Within(10 * time.Second).ProbeEvery(200 * time.Millisecond).Should(Succeed())
		},
		Entry("index READY before the transactions (live fold)", "has-asset-batching-live", true),
		Entry("index created after the transactions (backfill)", "has-asset-batching-backfill", false),
	)
})
