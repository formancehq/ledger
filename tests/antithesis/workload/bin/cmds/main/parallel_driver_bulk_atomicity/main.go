// Driver for the "bulk-mid-failure-no-partial-effects" property: a
// multi-request Apply (one proposal carrying multiple orders,
// raft_cmd.proto:362-365 "List of orders to execute atomically") whose LAST
// order deterministically fails must leave zero business effects from the
// earlier orders — no transactions, no account activity — plus only the
// deliberate Failure audit entry (one per failed proposal, never a Success
// entry). This is the untested failure half of the atomicity contract
// (parallel_driver_bulk only checks the success half; issue #343 alleges
// state can escape the WriteSet overlay).
//
// Soundness against benign interleavings:
//   - The ledgers are driver-owned ("bulkatom-" restricted prefix): nothing
//     can fund the engineered-overdraft source or write foreign entries into
//     the per-ledger audit stream.
//   - The failure is deterministic (overdraft from a never-funded source,
//     no Force), so a transparent UNAVAILABLE retry re-proposing the whole
//     bulk fails identically — retries cannot commit partial effects, they
//     can only add more Failure audit entries (hence "exactly one Failure
//     entry" is asserted per PROPOSAL via ProposalId dedup, not as a global
//     count).
//   - Effects checks run only after a definitive (FailedPrecondition-class)
//     rejection; ambiguous outcomes are skipped.
//   - Reads happen after a marker write in a SEPARATE owned helper ledger:
//     the default linearizable path defeats read staleness (#398 class)
//     without polluting the primary ledger's audit stream with marker
//     Success entries.
//   - Audit history is permanent, so a failed atomic bulk must always
//     leave its Failure entry readable.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/pkg/actions"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal"
	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/generation"
)

// isDefinitiveBulkRejection reports whether the error conclusively means the
// proposal did not and will never take effect.
func isDefinitiveBulkRejection(err error) bool {
	if internal.IsTolerated(err) {
		return false
	}

	st, ok := status.FromError(err)
	if !ok {
		return false
	}

	switch st.Code() {
	case codes.InvalidArgument, codes.FailedPrecondition, codes.NotFound:
		return true
	default:
		return false
	}
}

// listIsEmpty returns (empty, foundIDs, conclusive) for transactions matching
// the filter after an acknowledged marker. The default linearizable read is
// aligned to the marker's Raft horizon; read errors are inconclusive.
func listIsEmpty(
	ctx context.Context,
	client servicepb.BucketServiceClient,
	ledger string,
	filter *commonpb.QueryFilter,
) (bool, []uint64, bool) {
	ids, err := internal.ReadOracleTransactions(ctx, client, ledger, filter)

	return len(ids) == 0, ids, err == nil
}

func main() {
	internal.RunGeneratedDriver("parallel_driver_bulk_atomicity", func(ctx context.Context, client servicepb.BucketServiceClient, _ string, src *generation.Source) {
		if err := internal.EnsureAuditIndexes(ctx, client, commonpb.AuditField_AUDIT_FIELD_LEDGER); err != nil {
			return
		}

		// This identity isolates the oracle ledger and its retry/reference keys.
		r := internal.Rand()

		run := r.Uint64()
		ledger := internal.PrefixBulkAtomicity.WithSeed(run)
		if err := internal.CreateQueryOracleLedger(ctx, client, ledger, commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_REFERENCE, commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_ADDRESS); err != nil {
			return
		}

		// Menu axis: total order count in the proposal; the last order is the
		// engineered failure, all earlier ones are valid.
		bulkSize := generation.Choice(src, []int{2, 5, 10})

		var (
			requests []*servicepb.Request
			refs     []string
			accounts []string
		)

		for i := range bulkSize - 1 {
			ref := fmt.Sprintf("bulkatom-%d-%d", run, i)
			account := fmt.Sprintf("bulkatom-acc:%d:%d", run%1_000_000, i)
			refs = append(refs, ref)
			accounts = append(accounts, account)

			requests = append(requests, &servicepb.Request{
				Type: &servicepb.Request_Apply{
					Apply: &servicepb.LedgerApplyRequest{
						Ledger: ledger,
						Action: &servicepb.LedgerAction{Data: &servicepb.LedgerAction_CreateTransaction{
							CreateTransaction: &servicepb.CreateTransactionPayload{
								Postings: []*commonpb.Posting{{
									Source:      "world",
									Destination: account,
									Amount:      commonpb.NewUint256FromUint64(100),
									Asset:       "USD/2",
								}},
								Reference: ref,
								Force:     true,
							},
						}},
					},
				},
			})
		}

		// Last order: overdraft from a never-funded, driver-owned source
		// without Force — deterministically rejected with INSUFFICIENT_FUNDS.
		requests = append(requests, &servicepb.Request{
			Type: &servicepb.Request_Apply{
				Apply: &servicepb.LedgerApplyRequest{
					Ledger: ledger,
					Action: &servicepb.LedgerAction{Data: &servicepb.LedgerAction_CreateTransaction{
						CreateTransaction: &servicepb.CreateTransactionPayload{
							Postings: []*commonpb.Posting{{
								Source:      fmt.Sprintf("bulkatom-void:%d", run%1_000_000),
								Destination: "bulkatom-sink",
								Amount:      commonpb.NewUint256FromUint64(1),
								Asset:       "USD/2",
							}},
						},
					}},
				},
			},
		})

		_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", requests...))

		details := internal.Details{"ledger": ledger, "bulkSize": bulkSize}

		assert.Sometimes(isDefinitiveBulkRejection(err),
			"mid-failing atomic bulk definitively rejected",
			details.With(internal.Details{"error": fmt.Sprintf("%v", err)}))

		if !isDefinitiveBulkRejection(err) {
			// nil (the overdraft committed — owned by the insufficient-funds
			// driver, not an atomicity question) or ambiguous: inconclusive.
			return
		}

		// Consistency barrier: marker write in a separate owned helper ledger.
		// Log sequences are global, so the marker's sequence is a valid floor
		// for reads on the primary ledger; the marker's Success audit entry
		// lands in the helper ledger's stream, keeping the primary stream
		// limited to {CreateLedger success, bulk failures}.
		helper := fmt.Sprintf("bulkatom-%d-m", run%1_000_000)
		if err := internal.CreateLedger(ctx, client, helper); err != nil {
			return
		}

		markerResp, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", &servicepb.Request{
			Type: &servicepb.Request_Apply{
				Apply: &servicepb.LedgerApplyRequest{
					Ledger: helper,
					Action: &servicepb.LedgerAction{Data: &servicepb.LedgerAction_CreateTransaction{
						CreateTransaction: &servicepb.CreateTransactionPayload{
							Postings: []*commonpb.Posting{{
								Source:      "world",
								Destination: "bulkatom-marker",
								Amount:      commonpb.NewUint256FromUint64(1),
								Asset:       "USD/2",
							}},
							Force: true,
						},
					}},
				},
			},
		}))
		if err != nil || len(markerResp.GetLogs()) == 0 {
			return
		}

		markerSeq := markerResp.GetLogs()[len(markerResp.GetLogs())-1].GetSequence()
		details["markerSeq"] = markerSeq

		// Business effects: none of the earlier orders' references or account
		// activity may be visible — the whole proposal failed.
		assertBulkEffectsAbsent(ctx, client, ledger, refs, accounts, details)

		// Audit-side contract: the owned ledger's audit stream may contain at
		// most one Success entry (the CreateLedger proposal — a retried
		// create fails AlreadyExists and cannot add a second), and Failure
		// entries must be unique per ProposalId (a failed proposal writes
		// exactly one Failure entry by design, machine.go:1163-1204).
		auditStream, err := client.ListAuditEntries(ctx, &servicepb.ListAuditEntriesRequest{
			Options: &commonpb.ListOptions{
				// Audit has no dedicated ledger field — scope via the generic filter.
				Filter: &commonpb.QueryFilter{
					Filter: &commonpb.QueryFilter_Audit{
						Audit: &commonpb.AuditCondition{
							Field: commonpb.AuditField_AUDIT_FIELD_LEDGER,
							Condition: &commonpb.AuditCondition_StringCond{
								StringCond: &commonpb.StringCondition{
									Value: &commonpb.StringCondition_Hardcoded{Hardcoded: ledger},
								},
							},
						},
					},
				},
			},
		})
		if err != nil {
			return
		}

		var (
			successCount  int
			failureCount  int
			proposalSeen  = map[uint64]uint64{} // failure ProposalId → first audit sequence
			duplicateProp uint64
			hasDuplicate  bool
			readOK        = true
		)

		for {
			entry, err := auditStream.Recv()
			if errors.Is(err, io.EOF) {
				break
			}

			if err != nil {
				readOK = false

				break
			}

			switch {
			case entry.GetSuccess() != nil:
				successCount++
			case entry.GetFailure() != nil:
				failureCount++

				if _, dup := proposalSeen[entry.GetProposalId()]; dup {
					hasDuplicate = true
					duplicateProp = entry.GetProposalId()
				}

				proposalSeen[entry.GetProposalId()] = entry.GetSequence()
			}
		}

		if !readOK {
			// Aborted stream: inconclusive, never a violation.
			return
		}

		auditDetails := details.With(internal.Details{
			"successCount":        successCount,
			"failureCount":        failureCount,
			"duplicateProposalId": duplicateProp,
		})

		assert.Always(successCount <= 1,
			"failed atomic bulk yields no success audit entry beyond ledger creation",
			auditDetails)

		assert.Always(!hasDuplicate,
			"audit failure entries are unique per proposal",
			auditDetails)

		assert.Always(failureCount >= 1,
			"failure audit entry observed for failed atomic bulk",
			auditDetails)
	})
}

func assertBulkEffectsAbsent(ctx context.Context, client servicepb.BucketServiceClient, ledger string, refs, accounts []string, details internal.Details) {
	for i, ref := range refs {
		empty, ids, conclusive := listIsEmpty(ctx, client, ledger, actions.ReferenceFilter(ref))
		if conclusive {
			assert.Always(empty,
				"failed atomic bulk leaves no partial transaction effects",
				details.With(internal.Details{"reference": ref, "txIds": fmt.Sprintf("%v", ids)}))
		}

		empty, ids, conclusive = listIsEmpty(ctx, client, ledger, actions.AddressExactFilter(accounts[i]))
		if conclusive {
			assert.Always(empty,
				"failed atomic bulk leaves no partial account activity",
				details.With(internal.Details{"account": accounts[i], "txIds": fmt.Sprintf("%v", ids)}))
		}
	}
}
