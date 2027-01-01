package main

import (
	"context"
	"fmt"
	"sync"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal"
	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/generation"
)

func main() {
	internal.RunGeneratedDriver("parallel_driver_concurrent_ledger_delete", func(ctx context.Context, client servicepb.BucketServiceClient, _ string, src *generation.Source) {
		// Generate worker-owned inputs before launching goroutines.
		payloads := make([]*servicepb.CreateTransactionPayload, 5)
		for i := range payloads {
			payloads[i] = &servicepb.CreateTransactionPayload{
				Postings: []*commonpb.Posting{{
					Source:      "world",
					Destination: fmt.Sprintf("users:%d", src.Intn(int(internal.UserAccountCount))),
					Amount:      commonpb.NewUint256FromUint64(100),
					Asset:       "USD/2",
				}},
				Force: true,
			}
		}

		// 1. Create a dedicated ephemeral ledger.
		ledger := internal.PrefixDeltest.New()
		if err := internal.CreateLedger(ctx, client, ledger); err != nil {
			return
		}

		details := internal.Details{"ledger": ledger}

		// 2. Concurrently: one goroutine writes transactions, the other deletes the ledger.
		var wg sync.WaitGroup

		// Track write results.
		var (
			writeErr      error
			deletedSeen   bool
			deleteOK      bool
			writeAttempts int
		)

		wg.Add(2)

		// Writer: send a few transactions.
		go func() {
			defer wg.Done()

			for _, payload := range payloads {
				writeAttempts++

				_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", &servicepb.Request{
					Type: &servicepb.Request_Apply{
						Apply: &servicepb.LedgerApplyRequest{
							Ledger: ledger,
							Action: &servicepb.LedgerAction{Data: &servicepb.LedgerAction_CreateTransaction{
								CreateTransaction: payload,
							}},
						},
					},
				}))
				if err != nil {
					if isLedgerRejection(err) {
						deletedSeen = true

						return
					}

					writeErr = err

					return
				}
			}
		}()

		// Deleter: delete the ledger.
		go func() {
			defer wg.Done()

			_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", &servicepb.Request{
				Type: &servicepb.Request_DeleteLedger{
					DeleteLedger: &servicepb.DeleteLedgerRequest{Name: ledger},
				},
			}))
			if err == nil {
				deleteOK = true

				return
			}

			if !internal.IsTransient(err) && !internal.IsLedgerDeleted(err) {
				assert.Unreachable("delete ledger should not fail unexpectedly",
					details.With(internal.Details{"error": err}))
			}
		}()

		wg.Wait()

		// If the delete failed (e.g. transient error during leadership change),
		// the ledger still exists — nothing to assert about post-delete writes.
		if !deleteOK {
			assert.Reachable("concurrent ledger delete: delete failed transiently", details)

			return
		}

		// 3. After deletion, any write should fail with LEDGER_DELETED or LEDGER_NOT_FOUND.
		_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", &servicepb.Request{
			Type: &servicepb.Request_Apply{
				Apply: &servicepb.LedgerApplyRequest{
					Ledger: ledger,
					Action: &servicepb.LedgerAction{Data: &servicepb.LedgerAction_CreateTransaction{
						CreateTransaction: &servicepb.CreateTransactionPayload{
							Postings: []*commonpb.Posting{{
								Source:      "world",
								Destination: "users:0",
								Amount:      commonpb.NewUint256FromUint64(1),
								Asset:       "USD/2",
							}},
							Force: true,
						},
					}},
				},
			},
		}))

		checkPostDeleteWrite(err, details.With(internal.Details{
			"deletedSeen":   deletedSeen,
			"writeErr":      writeErr,
			"writeAttempts": writeAttempts,
		}))
	})
}

func isLedgerRejection(err error) bool {
	return (status.Code(err) == codes.FailedPrecondition && internal.IsLedgerDeleted(err)) ||
		(internal.IsNotFound(err) && internal.HasErrorReason(err, domain.ErrReasonLedgerNotFound))
}

func checkPostDeleteWrite(err error, details internal.Details) {
	if err == nil {
		assert.Unreachable("write after delete should fail", details)

		return
	}
	details["error"] = err.Error()
	if internal.IsTolerated(err) {
		assert.Reachable("concurrent ledger delete: post-delete write inconclusive (transient)", details)

		return
	}

	rejected := isLedgerRejection(err)
	assert.AlwaysOrUnreachable(rejected,
		"write to deleted ledger should return LEDGER_DELETED or LEDGER_NOT_FOUND", details)
	if rejected {
		assert.Reachable("concurrent ledger delete: post-delete write rejected", details)
	}
}
