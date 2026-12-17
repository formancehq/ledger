//go:build e2e

package business

import (
	"fmt"
	"strings"
	"time"

	"github.com/formancehq/ledger/v3/pkg/actions"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var _ = Describe("Numscript", Ordered, func() {

	Context("When creating transactions with Numscript", Ordered, func() {
		var ledgerName = "numscript-ledger"

		BeforeAll(func() {
			_, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("", actions.CreateLedgerAction(ledgerName, nil)))
			Expect(err).To(Succeed())
		})

		It("Should create a simple transaction with Numscript", func() {
			script := `
vars {
  account $source
  account $destination
  monetary $amount
}

send $amount (
  source = $source
  destination = $destination
)
`
			resp, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("", actions.CreateScriptTransactionAction(ledgerName, script, map[string]string{
				"source":      "world",
				"destination": "bank",
				"amount":      "USD/2 1000",
			}, nil)))
			Expect(err).To(Succeed())
			Expect(resp).NotTo(BeNil())
			Expect(resp.Logs).To(HaveLen(1))

			// Verify transaction details
			log := resp.Logs[0]
			applyLog := log.Payload.GetApply()
			Expect(applyLog).NotTo(BeNil())
			createdTx := applyLog.Log.Data.GetCreatedTransaction()
			Expect(createdTx).NotTo(BeNil())
			Expect(createdTx.Transaction.Postings).To(HaveLen(1))
			Expect(createdTx.Transaction.Postings[0].Source).To(Equal("world"))
			Expect(createdTx.Transaction.Postings[0].Destination).To(Equal("bank"))
			Expect(createdTx.Transaction.Postings[0].Asset).To(Equal("USD/2"))
			// Verify the posting amount is correct
			Expect(createdTx.Transaction.Postings[0].Amount.ToBigInt().String()).To(Equal("1000"))

			// Verify account balance (use Eventually to handle potential timing issues)
			Eventually(func(g Gomega) {
				account, err := sharedClient.GetAccount(sharedCtx, &servicepb.GetAccountRequest{
					Ledger:  ledgerName,
					Address: "bank",
				})
				g.Expect(err).To(Succeed())
				g.Expect(account.FindVolume("USD/2", "")).NotTo(BeNil(), "expected USD/2 entry on account")
				g.Expect(account.FindVolume("USD/2", "").GetBalance().DecimalString()).To(Equal("1000"))
			}).Within(10 * time.Second).WithPolling(100 * time.Millisecond).Should(Succeed())
		})

		It("Should create a transaction with world source (unbounded)", func() {
			script := `
vars {
  account $destination
  monetary $amount
}

send $amount (
  source = @world
  destination = $destination
)
`
			resp, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("", actions.CreateScriptTransactionAction(ledgerName, script, map[string]string{
				"destination": "users:alice",
				"amount":      "EUR/2 5000",
			}, nil)))
			Expect(err).To(Succeed())
			Expect(resp).NotTo(BeNil())
			Expect(resp.Logs).To(HaveLen(1))

			// Verify account balance
			Eventually(func(g Gomega) {
				account, err := sharedClient.GetAccount(sharedCtx, &servicepb.GetAccountRequest{
					Ledger:  ledgerName,
					Address: "users:alice",
				})
				g.Expect(err).To(Succeed())
				g.Expect(account.FindVolume("EUR/2", "")).NotTo(BeNil(), "expected EUR/2 entry on account")
				g.Expect(account.FindVolume("EUR/2", "").GetBalance().DecimalString()).To(Equal("5000"))
			}).Within(10 * time.Second).WithPolling(100 * time.Millisecond).Should(Succeed())
		})

		It("Should create a transaction with multiple destinations (percentage split)", func() {
			// First fund the source account
			_, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("", actions.CreateScriptTransactionAction(ledgerName, `
send [USD/2 10000] (
  source = @world
  destination = @sales:revenue
)
`, nil, nil)))
			Expect(err).To(Succeed())

			// Now split the payment
			script := `
vars {
  account $source
  account $tax_account
  account $main_account
  monetary $amount
}

send $amount (
  source = $source
  destination = {
    20% to $tax_account
    remaining to $main_account
  }
)
`
			resp, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("", actions.CreateScriptTransactionAction(ledgerName, script, map[string]string{
				"source":       "sales:revenue",
				"tax_account":  "taxes:vat",
				"main_account": "bank:main",
				"amount":       "USD/2 1000",
			}, nil)))
			Expect(err).To(Succeed())
			Expect(resp).NotTo(BeNil())
			Expect(resp.Logs).To(HaveLen(1))

			// Verify transaction has 2 postings (20% tax + 80% main)
			log := resp.Logs[0]
			applyLog := log.Payload.GetApply()
			createdTx := applyLog.Log.Data.GetCreatedTransaction()
			Expect(createdTx.Transaction.Postings).To(HaveLen(2))

			// Verify account balances
			Eventually(func(g Gomega) {
				taxAccount, err := sharedClient.GetAccount(sharedCtx, &servicepb.GetAccountRequest{
					Ledger:  ledgerName,
					Address: "taxes:vat",
				})
				g.Expect(err).To(Succeed())
				g.Expect(taxAccount.FindVolume("USD/2", "")).NotTo(BeNil(), "expected USD/2 entry on taxAccount")
				g.Expect(taxAccount.FindVolume("USD/2", "").GetBalance().DecimalString()).To(Equal("200")) // 20% of 1000
			}).Within(10 * time.Second).WithPolling(100 * time.Millisecond).Should(Succeed())

			Eventually(func(g Gomega) {
				mainAccount, err := sharedClient.GetAccount(sharedCtx, &servicepb.GetAccountRequest{
					Ledger:  ledgerName,
					Address: "bank:main",
				})
				g.Expect(err).To(Succeed())
				g.Expect(mainAccount.FindVolume("USD/2", "")).NotTo(BeNil(), "expected USD/2 entry on mainAccount")
				g.Expect(mainAccount.FindVolume("USD/2", "").GetBalance().DecimalString()).To(Equal("800")) // 80% of 1000
			}).Within(10 * time.Second).WithPolling(100 * time.Millisecond).Should(Succeed())
		})

		It("Should create a transaction with multiple sources (fallback)", func() {
			// Fund the wallet and bank accounts
			_, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("", actions.CreateScriptTransactionAction(ledgerName, `
send [USD/2 50] (
  source = @world
  destination = @users:bob:wallet
)
`, nil, nil),
				actions.CreateScriptTransactionAction(ledgerName, `
send [USD/2 200] (
  source = @world
  destination = @users:bob:bank
)
`, nil, nil)))
			Expect(err).To(Succeed())

			// Now pay from multiple sources
			script := `
vars {
  account $wallet
  account $bank
  account $destination
  monetary $amount
}

send $amount (
  source = {
    $wallet
    $bank
  }
  destination = $destination
)
`
			resp, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("", actions.CreateScriptTransactionAction(ledgerName, script, map[string]string{
				"wallet":      "users:bob:wallet",
				"bank":        "users:bob:bank",
				"destination": "merchants:shop",
				"amount":      "USD/2 150",
			}, nil)))
			Expect(err).To(Succeed())
			Expect(resp).NotTo(BeNil())
			Expect(resp.Logs).To(HaveLen(1))

			// Verify account balances
			Eventually(func(g Gomega) {
				wallet, err := sharedClient.GetAccount(sharedCtx, &servicepb.GetAccountRequest{
					Ledger:  ledgerName,
					Address: "users:bob:wallet",
				})
				g.Expect(err).To(Succeed())
				g.Expect(wallet.FindVolume("USD/2", "")).NotTo(BeNil(), "expected USD/2 entry on wallet")
				drainedVol := wallet.FindVolume("USD/2", "")
				g.Expect(drainedVol.GetBalance()).NotTo(BeNil(), "balance field must be present on drained wallet")
				g.Expect(drainedVol.GetBalance().DecimalString()).To(Equal("0")) // Fully drained
			}).Within(10 * time.Second).WithPolling(100 * time.Millisecond).Should(Succeed())

			Eventually(func(g Gomega) {
				bank, err := sharedClient.GetAccount(sharedCtx, &servicepb.GetAccountRequest{
					Ledger:  ledgerName,
					Address: "users:bob:bank",
				})
				g.Expect(err).To(Succeed())
				g.Expect(bank.FindVolume("USD/2", "")).NotTo(BeNil(), "expected USD/2 entry on bank")
				g.Expect(bank.FindVolume("USD/2", "").GetBalance().DecimalString()).To(Equal("100")) // 200 - 100 (remainder)
			}).Within(10 * time.Second).WithPolling(100 * time.Millisecond).Should(Succeed())

			Eventually(func(g Gomega) {
				shop, err := sharedClient.GetAccount(sharedCtx, &servicepb.GetAccountRequest{
					Ledger:  ledgerName,
					Address: "merchants:shop",
				})
				g.Expect(err).To(Succeed())
				g.Expect(shop.FindVolume("USD/2", "")).NotTo(BeNil(), "expected USD/2 entry on shop")
				g.Expect(shop.FindVolume("USD/2", "").GetBalance().DecimalString()).To(Equal("150"))
			}).Within(10 * time.Second).WithPolling(100 * time.Millisecond).Should(Succeed())
		})

		It("Should create a transaction with bounded overdraft", func() {
			// Fund the account with some initial balance
			_, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("", actions.CreateScriptTransactionAction(ledgerName, `
send [EUR/2 100] (
  source = @world
  destination = @users:charlie
)
`, nil, nil)))
			Expect(err).To(Succeed())

			// Allow overdraft up to 500
			script := `
vars {
  account $source
  account $destination
  monetary $amount
}

send $amount (
  source = {
    $source allowing overdraft up to [EUR/2 500]
  }
  destination = $destination
)
`
			resp, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("", actions.CreateScriptTransactionAction(ledgerName, script, map[string]string{
				"source":      "users:charlie",
				"destination": "merchants:store",
				"amount":      "EUR/2 400",
			}, nil)))
			Expect(err).To(Succeed())
			Expect(resp).NotTo(BeNil())
			Expect(resp.Logs).To(HaveLen(1))

			// Verify charlie's balance is now negative (-300 = 100 - 400)
			Eventually(func(g Gomega) {
				charlie, err := sharedClient.GetAccount(sharedCtx, &servicepb.GetAccountRequest{
					Ledger:  ledgerName,
					Address: "users:charlie",
				})
				g.Expect(err).To(Succeed())
				g.Expect(charlie.FindVolume("EUR/2", "")).NotTo(BeNil(), "expected EUR/2 entry on charlie")
				g.Expect(charlie.FindVolume("EUR/2", "").GetBalance().DecimalString()).To(Equal("-300"))
			}).Within(10 * time.Second).WithPolling(100 * time.Millisecond).Should(Succeed())
		})

		It("Should fail when overdraft limit is exceeded", func() {
			// Fund the account with some initial balance
			_, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("", actions.CreateScriptTransactionAction(ledgerName, `
send [USD/2 100] (
  source = @world
  destination = @users:dave
)
`, nil, nil)))
			Expect(err).To(Succeed())

			// Try to overdraft more than allowed
			script := `
vars {
  account $source
  account $destination
  monetary $amount
}

send $amount (
  source = {
    $source allowing overdraft up to [USD/2 200]
  }
  destination = $destination
)
`
			_, err = sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("", actions.CreateScriptTransactionAction(ledgerName, script, map[string]string{
				"source":      "users:dave",
				"destination": "merchants:store",
				"amount":      "USD/2 500", // 100 balance + 200 overdraft = 300 max, but we try 500
			}, nil)))
			Expect(err).To(HaveOccurred())

			st, ok := status.FromError(err)
			Expect(ok).To(BeTrue())
			Expect(st.Code()).To(Equal(codes.FailedPrecondition))

			info := actions.ExtractGRPCErrorInfo(err)
			Expect(info).NotTo(BeNil())
			Expect(info.Reason).To(Equal(domain.ErrReasonInsufficientFunds))
		})

		It("Should create a transaction with unbounded overdraft", func() {
			script := `
vars {
  account $credit_line
  account $destination
  monetary $amount
}

send $amount (
  source = {
    $credit_line allowing unbounded overdraft
  }
  destination = $destination
)
`
			resp, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("", actions.CreateScriptTransactionAction(ledgerName, script, map[string]string{
				"credit_line": "credit:eve",
				"destination": "bank:main",
				"amount":      "USD/2 100000",
			}, nil)))
			Expect(err).To(Succeed())
			Expect(resp).NotTo(BeNil())

			// Verify credit line is negative
			Eventually(func(g Gomega) {
				creditLine, err := sharedClient.GetAccount(sharedCtx, &servicepb.GetAccountRequest{
					Ledger:  ledgerName,
					Address: "credit:eve",
				})
				g.Expect(err).To(Succeed())
				g.Expect(creditLine.FindVolume("USD/2", "")).NotTo(BeNil(), "expected USD/2 entry on creditLine")
				g.Expect(creditLine.FindVolume("USD/2", "").GetBalance().DecimalString()).To(Equal("-100000"))
			}).Within(10 * time.Second).WithPolling(100 * time.Millisecond).Should(Succeed())
		})

		It("Should create a transaction with set_tx_meta", func() {
			script := `
vars {
  account $buyer
  account $seller
  monetary $amount
}

set_tx_meta("type", "payment")
set_tx_meta("category", "purchase")

send $amount (
  source = @world
  destination = $seller
)
`
			resp, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("", actions.CreateScriptTransactionAction(ledgerName, script, map[string]string{
				"buyer":  "users:frank",
				"seller": "merchants:gadgets",
				"amount": "USD/2 299",
			}, nil)))
			Expect(err).To(Succeed())
			Expect(resp).NotTo(BeNil())
			Expect(resp.Logs).To(HaveLen(1))

			// Verify transaction metadata
			log := resp.Logs[0]
			applyLog := log.Payload.GetApply()
			createdTx := applyLog.Log.Data.GetCreatedTransaction()
			Expect(createdTx.Transaction.Metadata).NotTo(BeNil())
			metaMap := commonpb.MetadataToGoMap(createdTx.Transaction.Metadata)
			Expect(metaMap["type"]).To(Equal("payment"))
			Expect(metaMap["category"]).To(Equal("purchase"))
		})

		It("Should create a transaction with set_account_meta", func() {
			script := `
vars {
  account $destination
  monetary $amount
}

set_account_meta($destination, "account_type", "savings")
set_account_meta($destination, "created_by", "numscript")

send $amount (
  source = @world
  destination = $destination
)
`
			resp, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("", actions.CreateScriptTransactionAction(ledgerName, script, map[string]string{
				"destination": "users:grace:savings",
				"amount":      "USD/2 1000",
			}, nil)))
			Expect(err).To(Succeed())
			Expect(resp).NotTo(BeNil())

			// Verify account metadata
			account, err := sharedClient.GetAccount(sharedCtx, &servicepb.GetAccountRequest{
				Ledger:  ledgerName,
				Address: "users:grace:savings",
			})
			Expect(err).To(Succeed())
			metaMap := commonpb.MetadataToGoMap(account.Metadata)
			Expect(metaMap["account_type"]).To(Equal("savings"))
			Expect(metaMap["created_by"]).To(Equal("numscript"))
		})

		It("Should create a transaction with dynamic account address", func() {
			script := `
#![feature("experimental-account-interpolation")]

vars {
  account $buyer
  string $order_id
  monetary $amount
}

send $amount (
  source = $buyer
  destination = @escrow:$order_id
)
`
			// First fund the buyer
			_, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("", actions.CreateScriptTransactionAction(ledgerName, `
send [USD/2 1000] (
  source = @world
  destination = @users:henry
)
`, nil, nil)))
			Expect(err).To(Succeed())

			// Create escrow transaction with dynamic address
			resp, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("", actions.CreateScriptTransactionAction(ledgerName, script, map[string]string{
				"buyer":    "users:henry",
				"order_id": "order-12345",
				"amount":   "USD/2 500",
			}, nil)))
			Expect(err).To(Succeed())
			Expect(resp).NotTo(BeNil())

			// Verify the escrow account was created with the dynamic address
			escrow, err := sharedClient.GetAccount(sharedCtx, &servicepb.GetAccountRequest{
				Ledger:  ledgerName,
				Address: "escrow:order-12345",
			})
			Expect(err).To(Succeed())
			Expect(escrow.FindVolume("USD/2", "").GetBalance().DecimalString()).To(Equal("500"))
		})

		It("Should fail with invalid Numscript syntax", func() {
			script := `
send [USD/2 100] (
  source = @world
  destination = // missing destination
)
`
			_, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("", actions.CreateScriptTransactionAction(ledgerName, script, nil, nil)))
			Expect(err).To(HaveOccurred())

			st, ok := status.FromError(err)
			Expect(ok).To(BeTrue())
			Expect(st.Code()).To(Equal(codes.InvalidArgument))

			info := actions.ExtractGRPCErrorInfo(err)
			Expect(info).NotTo(BeNil())
			Expect(info.Reason).To(Equal(domain.ErrReasonNumscriptParseError))
			Expect(info.Domain).To(Equal("ledger"))
		})

		It("Should fail with missing variable", func() {
			script := `
vars {
  account $source
  account $destination
  monetary $amount
}

send $amount (
  source = $source
  destination = $destination
)
`
			_, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("", actions.CreateScriptTransactionAction(ledgerName, script, map[string]string{
				"source": "world",
				// missing "destination" and "amount"
			}, nil)))
			Expect(err).To(HaveOccurred())
			Expect(status.Code(err)).To(Equal(codes.FailedPrecondition))
			Expect(actions.ExtractGRPCErrorInfo(err).Reason).To(Equal(domain.ErrReasonNumscriptExecutionError))
		})

		It("Should create multiple transactions with Numscript in bulk", func() {
			script := `
vars {
  account $destination
  monetary $amount
}

send $amount (
  source = @world
  destination = $destination
)
`
			resp, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("", actions.CreateScriptTransactionAction(ledgerName, script, map[string]string{
				"destination": "bulk:account1",
				"amount":      "USD/2 100",
			}, nil),
				actions.CreateScriptTransactionAction(ledgerName, script, map[string]string{
					"destination": "bulk:account2",
					"amount":      "USD/2 200",
				}, nil),
				actions.CreateScriptTransactionAction(ledgerName, script, map[string]string{
					"destination": "bulk:account3",
					"amount":      "USD/2 300",
				}, nil)))
			Expect(err).To(Succeed())
			Expect(resp).NotTo(BeNil())
			Expect(resp.Logs).To(HaveLen(3))

			// Verify all accounts
			for i, expected := range []string{"100", "200", "300"} {
				address := fmt.Sprintf("bulk:account%d", i+1)
				expectedBalance := expected
				Eventually(func(g Gomega) {
					account, err := sharedClient.GetAccount(sharedCtx, &servicepb.GetAccountRequest{
						Ledger:  ledgerName,
						Address: address,
					})
					g.Expect(err).To(Succeed())
					g.Expect(account.FindVolume("USD/2", "")).NotTo(BeNil(), "expected USD/2 entry on account")
					g.Expect(account.FindVolume("USD/2", "").GetBalance().DecimalString()).To(Equal(expectedBalance))
				}).Within(10 * time.Second).WithPolling(100 * time.Millisecond).Should(Succeed())
			}
		})
	})

	// EN-1406: dependency discovery now uses the upstream ResolveDependencies
	// API instead of emulation. meta() is supported, oneof branches are fully
	// explored, and balance-derived / multi-send scripts are no longer rejected.
	Context("When using Numscript with meta() calls (EN-1406)", Ordered, func() {
		var ledgerName = "numscript-meta-supported"

		BeforeAll(func() {
			_, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("", actions.CreateLedgerAction(ledgerName, nil)))
			Expect(err).To(Succeed())
		})

		It("Should resolve a var origin via meta() and send to the resolved account", func() {
			// Seed the routing account's metadata that meta() will read.
			_, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("",
				actions.SaveAccountMetadataAction(ledgerName, "routing:orders", map[string]string{
					"destination": "orders:fulfilled",
				})))
			Expect(err).To(Succeed())

			script := `
vars {
  account $dest = meta(@routing:orders, "destination")
  monetary $amount
}

send $amount (
  source = @world
  destination = $dest
)
`
			resp, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("", actions.CreateScriptTransactionAction(ledgerName, script, map[string]string{
				"amount": "USD/2 5000",
			}, nil)))
			Expect(err).To(Succeed())
			Expect(resp).NotTo(BeNil())
			Expect(resp.Logs).To(HaveLen(1))

			createdTx := resp.Logs[0].Payload.GetApply().Log.Data.GetCreatedTransaction()
			Expect(createdTx).NotTo(BeNil())
			Expect(createdTx.Transaction.Postings).To(HaveLen(1))
			Expect(createdTx.Transaction.Postings[0].Destination).To(Equal("orders:fulfilled"))
		})
	})

	// CM-209 regression: a script with a bounded overdraft AND a
	// balance-checked source causes more than one balance read. The old
	// emulation rejected this as NON_DETERMINISTIC_SCRIPT; ResolveDependencies
	// handles it.
	Context("When a script reads multiple balances (CM-209)", Ordered, func() {
		var ledgerName = "numscript-cm209"

		BeforeAll(func() {
			_, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("", actions.CreateLedgerAction(ledgerName, nil)))
			Expect(err).To(Succeed())

			// Fund two accounts so both are balance-checked sources.
			_, err = sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("",
				actions.CreateScriptTransactionAction(ledgerName, `send [USD/2 1000] (source = @world destination = @cm209:a)`, nil, nil)))
			Expect(err).To(Succeed())
			_, err = sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("",
				actions.CreateScriptTransactionAction(ledgerName, `send [USD/2 1000] (source = @world destination = @cm209:b)`, nil, nil)))
			Expect(err).To(Succeed())
		})

		It("Should accept a script with an overdraft source and a balance-checked source", func() {
			script := `
send [USD/2 300] (
  source = {
    @cm209:a allowing overdraft up to [USD/2 100]
    @cm209:b
  }
  destination = @cm209:sink
)
`
			resp, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("",
				actions.CreateScriptTransactionAction(ledgerName, script, nil, nil)))
			Expect(err).To(Succeed())
			Expect(resp).NotTo(BeNil())
			Expect(resp.Logs).To(HaveLen(1))
		})
	})

	// CM-206 regression: a source whose posting depends on a non-zero current
	// balance must have its source volume preloaded. Under emulation (infinite
	// balances) the source volume could be missed, causing a coverage/preload
	// failure at apply. ResolveDependencies records the read, so admission
	// preloads it.
	Context("When a source depends on its current balance (CM-206)", Ordered, func() {
		var ledgerName = "numscript-cm206"

		BeforeAll(func() {
			_, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("", actions.CreateLedgerAction(ledgerName, nil)))
			Expect(err).To(Succeed())

			_, err = sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("",
				actions.CreateScriptTransactionAction(ledgerName, `send [USD/2 500] (source = @world destination = @cm206:wallet)`, nil, nil)))
			Expect(err).To(Succeed())
		})

		It("Should preload the source volume for a balance-derived send", func() {
			// Cap the send by the source's balance: this reads the balance.
			script := `
send [USD/2 200] (
  source = @cm206:wallet
  destination = @cm206:out
)
`
			resp, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("",
				actions.CreateScriptTransactionAction(ledgerName, script, nil, nil)))
			Expect(err).To(Succeed())
			Expect(resp).NotTo(BeNil())
			Expect(resp.Logs).To(HaveLen(1))

			Eventually(func(g Gomega) {
				account, err := sharedClient.GetAccount(sharedCtx, &servicepb.GetAccountRequest{
					Ledger:  ledgerName,
					Address: "cm206:wallet",
				})
				g.Expect(err).To(Succeed())
				usdVol := account.FindVolume("USD/2", "")
				g.Expect(usdVol).NotTo(BeNil())
				g.Expect(usdVol.GetBalance().DecimalString()).To(Equal("300"))
			}).Within(10 * time.Second).WithPolling(100 * time.Millisecond).Should(Succeed())
		})
	})

	Context("When a script fails during execution", Ordered, func() {
		const ledgerName = "numscript-execution-errors"

		BeforeAll(func() {
			_, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("", actions.CreateLedgerAction(ledgerName, nil)))
			Expect(err).To(Succeed())
			_, err = sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("", actions.CreateScriptTransactionAction(ledgerName,
				"send [USD 10] ( source = @world destination = @funded )", nil, nil)))
			Expect(err).To(Succeed())
			_, err = sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("", actions.CreateForceScriptTransactionAction(ledgerName,
				"send [USD 10] ( source = @neg destination = @sink )", nil, nil)))
			Expect(err).To(Succeed())
			_, err = sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("", actions.SaveAccountMetadataAction(ledgerName, "cfg",
				map[string]string{"amount": "not a monetary"})))
			Expect(err).To(Succeed())
		})

		DescribeTable("Should return structured Numscript failure details",
			func(script string, vars map[string]string, force bool, wantCode, wantFact string) {
				req := actions.CreateScriptTransactionAction(ledgerName, script, vars, nil)
				if force {
					req = actions.CreateForceScriptTransactionAction(ledgerName, script, vars, nil)
				}

				_, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("", req))
				Expect(err).To(HaveOccurred())

				st, ok := status.FromError(err)
				Expect(ok).To(BeTrue())
				wantStatus, wantReason := codes.FailedPrecondition, domain.ErrReasonNumscriptExecutionError
				if wantCode == "NUMSCRIPT_COMPILE_INVALID_VARIABLE_VALUE" {
					wantStatus, wantReason = codes.InvalidArgument, domain.ErrReasonNumscriptCompileError
				}
				Expect(st.Code()).To(Equal(wantStatus), "got %v", err)
				info := actions.ExtractGRPCErrorInfo(err)
				Expect(info).NotTo(BeNil())
				Expect(info.Reason).To(Equal(wantReason))
				Expect(st.Message()).To(HavePrefix(strings.ToLower(strings.ReplaceAll(wantCode, "_", " "))), "got %v", err)
				Expect(info.Metadata).To(HaveKey(wantFact), "got %v", err)
				Expect(info.Metadata[wantFact]).NotTo(BeEmpty(), "got %v", err)
			},
			Entry("negative amount from a var",
				"vars { monetary $m }\nsend $m ( source = @world destination = @x )",
				map[string]string{"m": "USD -10"}, false, "NUMSCRIPT_NEGATIVE_AMOUNT", "amount"),
			Entry("negative amount from arithmetic",
				"send [USD 1] - [USD 5] ( source = @world destination = @x )",
				nil, false, "NUMSCRIPT_NEGATIVE_AMOUNT", "amount"),
			Entry("negative amount from a balance",
				"vars { monetary $m = balance(@funded, USD) }\nsend $m - [USD 20] ( source = @world destination = @x )",
				nil, false, "NUMSCRIPT_NEGATIVE_AMOUNT", "amount"),
			Entry("allotment not summing to 1",
				"send [USD 10] ( source = @world destination = { 1/2 to @x 1/3 to @y } )",
				nil, false, "NUMSCRIPT_INVALID_ALLOTMENT_SUM", "actualSum"),
			Entry("send-all from an unbounded source",
				"send [USD *] ( source = @world destination = @x )",
				nil, false, "NUMSCRIPT_INVALID_UNCAPPED_SOURCE", "account"),
			Entry("forced send of a balance wider than 256 bits",
				"vars { monetary $all = balance(@a, USD) }\nsend $all ( source = @a destination = @x )",
				nil, true, "NUMSCRIPT_POSTING_AMOUNT_OVERFLOW", "amount"),
			Entry("account var with the @ prefix",
				"vars { account $a }\nsend [USD 1] ( source = @world destination = $a )",
				map[string]string{"a": "@world"}, false, "NUMSCRIPT_COMPILE_INVALID_VARIABLE_VALUE", "name"),
			Entry("missing var",
				"vars { account $a }\nsend [USD 1] ( source = @world destination = $a )",
				nil, false, "NUMSCRIPT_MISSING_VARIABLE", "name"),
			Entry("monetary var of the wrong type",
				"vars { monetary $m }\nsend $m ( source = @world destination = @x )",
				map[string]string{"m": "nope"}, false, "NUMSCRIPT_COMPILE_INVALID_VARIABLE_VALUE", "name"),
			Entry("mismatched currencies",
				"send [USD 1] + [EUR 5] ( source = @world destination = @x )",
				nil, false, "NUMSCRIPT_ASSET_MISMATCH", "expected"),
			Entry("portion var above 1",
				"vars { portion $p }\nsend [USD 10] ( source = @world destination = { $p to @x remaining to @y } )",
				map[string]string{"p": "3/2"}, false, "NUMSCRIPT_COMPILE_INVALID_VARIABLE_VALUE", "name"),
			Entry("division by zero in an allotment",
				"send [USD 10] ( source = @world destination = { 1/0 to @x remaining to @y } )",
				nil, false, "NUMSCRIPT_DIVIDE_BY_ZERO_WITH_NUMERATOR", "numerator"),
			Entry("missing metadata",
				"vars { account $a = meta(@cfg, \"missing\") }\nsend [USD 1] ( source = @world destination = $a )",
				nil, false, "NUMSCRIPT_METADATA_NOT_FOUND", "key"),
			Entry("metadata value of the wrong type",
				"vars { monetary $m = meta(@cfg, \"amount\") }\nsend $m ( source = @world destination = @x )",
				nil, false, "NUMSCRIPT_BAD_META_VALUE", "key"),
			Entry("balance of a negative account",
				"vars { monetary $m = balance(@neg, USD) }\nsend $m ( source = @world destination = @x )",
				nil, false, "NUMSCRIPT_NEGATIVE_BALANCE", "account"),
		)
	})
})
