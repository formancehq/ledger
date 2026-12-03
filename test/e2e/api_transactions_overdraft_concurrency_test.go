//go:build it

package test_suite

import (
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
	. "github.com/formancehq/go-libs/v5/pkg/testing/api"
	. "github.com/formancehq/go-libs/v5/pkg/testing/deferred/ginkgo"
	"github.com/formancehq/go-libs/v5/pkg/testing/platform/pgtesting"
	"github.com/formancehq/go-libs/v5/pkg/testing/testservice"
	"github.com/formancehq/go-libs/v5/pkg/types/pointer"

	ledgerclient "github.com/formancehq/ledger/pkg/client"
	"github.com/formancehq/ledger/pkg/client/models/components"
	"github.com/formancehq/ledger/pkg/client/models/operations"
	"github.com/formancehq/ledger/pkg/client/models/sdkerrors"
	. "github.com/formancehq/ledger/pkg/testserver"
	. "github.com/formancehq/ledger/pkg/testserver/ginkgo"
)

var _ = Context("Ledger transactions bounded overdraft concurrency tests", func() {
	const (
		nbUsers      = 10
		nbBursts     = 5
		txPerUser    = 20
		overdraftCap = 100
	)

	for _, data := range []struct {
		description      string
		numscriptRewrite bool
	}{
		{"default", false},
		{"numscript rewrite", true},
	} {
		Context(data.description, func() {
			var (
				db  = UseTemplatedDatabase()
				ctx = logging.TestingContext()
			)
			instruments := []testservice.Instrumentation{
				testservice.DebugInstrumentation(debug),
				testservice.OutputInstrumentation(GinkgoWriter),
			}
			if data.numscriptRewrite {
				instruments = append(instruments, ExperimentalNumscriptRewriteInstrumentation())
			}
			testServer := DeferTestServer(
				DeferMap(db, (*pgtesting.Database).ConnectionOptions),
				testservice.WithInstruments(instruments...),
				testservice.WithLogger(GinkgoT()),
			)

			BeforeEach(func(specContext SpecContext) {
				_, err := Wait(specContext, DeferClient(testServer)).Ledger.V2.CreateLedger(ctx, operations.V2CreateLedgerRequest{
					Ledger: "default",
				})
				Expect(err).To(BeNil())
			})

			It("should never exceed the overdraft under bursts of simultaneous transactions", func(specContext SpecContext) {
				// Stay under the loopback listen backlog: overflowing it drops connects and can lose requests.
				client := ledgerclient.New(
					ledgerclient.WithServerURL(testservice.GetServerURL(Wait(specContext, testServer)).String()),
					ledgerclient.WithClient(&http.Client{
						Timeout:   30 * time.Second,
						Transport: &http.Transport{MaxConnsPerHost: 100, MaxIdleConnsPerHost: 100},
					}),
				)

				successes := make([]int, nbBursts*nbUsers)
				for burst := 0; burst < nbBursts; burst++ {
					type result struct {
						user int
						err  error
					}
					results := make(chan result, nbUsers*txPerUser)
					start := make(chan struct{})
					wg := sync.WaitGroup{}
					for user := burst * nbUsers; user < (burst+1)*nbUsers; user++ {
						for i := 0; i < txPerUser; i++ {
							wg.Add(1)
							go func() {
								defer wg.Done()
								<-start
								req := operations.V2CreateTransactionRequest{
									Ledger:         "default",
									IdempotencyKey: pointer.For(fmt.Sprintf("users:%d:%d", user, i)),
									V2PostTransaction: components.V2PostTransaction{
										Script: &components.V2PostTransactionScript{
											Plain: pointer.For(fmt.Sprintf(`send [USD 100] (
  source = @users:%d allowing overdraft up to [USD %d]
  destination = @merchant
)`, user, overdraftCap)),
										},
									},
								}
								var err error
								// The idempotency key makes retrying transport errors safe.
								for attempt := 0; attempt < 10; attempt++ {
									_, err = client.Ledger.V2.CreateTransaction(ctx, req)
									var apiErr *sdkerrors.V2ErrorResponse
									if err == nil || errors.As(err, &apiErr) {
										break
									}
								}
								results <- result{user: user, err: err}
							}()
						}
					}
					close(start)
					wg.Wait()
					close(results)

					unexpectedErrors := make([]string, 0)
					for r := range results {
						if r.err == nil {
							successes[r.user]++
							continue
						}
						if ok, _ := HaveErrorCode(string(components.V2ErrorsEnumInsufficientFund)).Match(r.err); !ok {
							unexpectedErrors = append(unexpectedErrors, fmt.Sprintf("users:%d: %s", r.user, r.err))
						}
					}
					Expect(unexpectedErrors).To(BeEmpty(), "burst %d", burst)
					for user := burst * nbUsers; user < (burst+1)*nbUsers; user++ {
						account, err := client.Ledger.V2.GetAccount(ctx, operations.V2GetAccountRequest{
							Ledger:  "default",
							Address: fmt.Sprintf("users:%d", user),
							Expand:  pointer.For("volumes"),
						})
						Expect(err).To(BeNil())
						balance := account.V2AccountResponse.Data.Volumes["USD"].Balance
						Expect(balance).To(Equal(big.NewInt(-overdraftCap)),
							"burst %d: users:%d balance %s (overdraft up to %d, %d successful transactions)", burst, user, balance, overdraftCap, successes[user])
						Expect(successes[user]).To(Equal(1), "burst %d: users:%d", burst, user)
					}
				}

				balances := make(map[string]*big.Int, nbBursts*nbUsers)
				var cursor *string
				for {
					rsp, err := client.Ledger.V2.ListAccounts(ctx, operations.V2ListAccountsRequest{
						Ledger:      "default",
						PageSize:    pointer.For(int64(100)),
						Cursor:      cursor,
						Expand:      pointer.For("volumes"),
						RequestBody: map[string]any{"$match": map[string]any{"address": "users:"}},
					})
					Expect(err).To(BeNil())
					for _, account := range rsp.V2AccountsCursorResponse.Cursor.Data {
						balances[account.Address] = account.Volumes["USD"].Balance
					}
					if !rsp.V2AccountsCursorResponse.Cursor.HasMore {
						break
					}
					cursor = rsp.V2AccountsCursorResponse.Cursor.Next
				}
				Expect(balances).To(HaveLen(nbBursts * nbUsers))
				for address, balance := range balances {
					Expect(balance).To(Equal(big.NewInt(-overdraftCap)), "%s", address)
				}

				merchant, err := client.Ledger.V2.GetAccount(ctx, operations.V2GetAccountRequest{
					Ledger:  "default",
					Address: "merchant",
					Expand:  pointer.For("volumes"),
				})
				Expect(err).To(BeNil())
				Expect(merchant.V2AccountResponse.Data.Volumes["USD"].Balance).To(Equal(big.NewInt(nbBursts * nbUsers * overdraftCap)))
			})
		})
	}
})
