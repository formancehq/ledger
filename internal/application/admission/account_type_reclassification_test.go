package admission

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/infra/node"
	"github.com/formancehq/ledger/v3/internal/infra/plan"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestAddEphemeralAccountTypeAdmissionScansIncarnations(t *testing.T) {
	t.Parallel()
	store := createTestStore(t)
	a, attrs := createTestAdmission(t, store)
	batch := store.OpenWriteSession()
	for _, account := range []string{"accounts:a", "accounts:b"} {
		_, err := attrs.AccountIncarnation.Set(batch, (domain.AccountKey{LedgerName: testLedgerName, Account: account}).Bytes(), &commonpb.AccountIncarnation{
			Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL, BirthSequence: 7,
		})
		require.NoError(t, err)
	}
	require.NoError(t, state.SetAppliedIndex(batch, 5))
	require.NoError(t, batch.Commit())
	req := &servicepb.Request{Type: &servicepb.Request_AddAccountType{AddAccountType: &servicepb.AddAccountTypeLedgerRequest{
		Ledger: testLedgerName, AccountType: &commonpb.AccountType{
			Name: "ephemeral", Pattern: "accounts:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL,
		},
	}}}
	prepared, err := a.prepareBatchOrders(context.Background(), verifiedBatch{requests: []*servicepb.Request{req}})
	require.NoError(t, err)
	cmd, build, err := a.buildExecutionBatchPreload(context.Background(), nil, verifiedBatch{}, prepared)
	require.NoError(t, err)
	defer build.ReleaseLoaders()
	candidates := cmd.GetBatch().GetOrders()[0].GetTechnical().GetAccountTypeReclassificationCandidates()
	require.Len(t, candidates, 2)
	require.Equal(t, "accounts:a", candidates[0].GetAddress())
	require.Equal(t, uint64(7), candidates[0].GetBirthSequence())
	require.Equal(t, "accounts:b", candidates[1].GetAddress())
	horizon, err := query.ReadLastAppliedIndex(store)
	require.NoError(t, err)
	require.Equal(t, uint64(5), horizon)
	require.Equal(t, horizon, cmd.GetBatch().GetOrders()[0].GetTechnical().GetAccountTypeReclassificationHorizon())
	for _, account := range []string{"accounts:a", "accounts:b"} {
		require.True(t, prepared.perOrder[0].Has(dal.SubAttrAccountIncarnation,
			(domain.AccountKey{LedgerName: testLedgerName, Account: account}).Bytes()))
	}

	// The same request cannot enter Raft when its scan alone exceeds the
	// configured plan cap; no partial account type mutation is proposed.
	c, err := cache.New(100, nil)
	require.NoError(t, err)
	a.builder = plan.NewBuilder(node.NewIndexTracker(1), c, attrs, store, nil, a.logger, 1)
	_, err = a.prepareBatchOrders(context.Background(), verifiedBatch{requests: []*servicepb.Request{req}})
	require.ErrorAs(t, err, new(*domain.ErrExecutionPlanTooLarge))
}

func TestAddEphemeralAccountTypeDoesNotInferBirthFromSkippablePosting(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	posting := func(destination string) *servicepb.Request {
		return &servicepb.Request{Type: &servicepb.Request_Apply{Apply: &servicepb.LedgerApplyRequest{
			Ledger: "metadata-replay",
			Action: &servicepb.LedgerAction{Data: &servicepb.LedgerAction_CreateTransaction{
				CreateTransaction: &servicepb.CreateTransactionPayload{
					Reference: "existing",
					Postings: []*commonpb.Posting{{
						Source: "world", Destination: destination, Asset: "USD", Amount: commonpb.NewUint256FromUint64(5),
					}},
				},
			}},
		}}}
	}
	_, err := h.admission.Admit(ctx, servicepb.UnsignedApplyRequest("", posting("preexisting")))
	require.NoError(t, err)

	skippable := posting("accounts:new")
	skippable.GetApply().SkippableReasons = []commonpb.ErrorReason{commonpb.ErrorReason_ERROR_REASON_TRANSACTION_REFERENCE_CONFLICT}
	add := &servicepb.Request{Type: &servicepb.Request_AddAccountType{AddAccountType: &servicepb.AddAccountTypeLedgerRequest{
		Ledger: "metadata-replay",
		AccountType: &commonpb.AccountType{
			Name: "ephemeral", Pattern: "accounts:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL,
		},
	}}}

	result, err := h.admission.Admit(ctx, servicepb.UnsignedApplyRequest("", skippable, add))
	require.NoError(t, err)
	require.Len(t, result.Logs, 2)
	skipped := result.Logs[0].GetPayload().GetApply().GetLog().GetData().GetOrderSkipped()
	require.NotNil(t, skipped.GetDetails().GetTransactionReferenceConflict())
	require.NotNil(t, result.Logs[1].GetPayload().GetApply().GetLog().GetData().GetAddedAccountType())
	candidate := h.proposals[len(h.proposals)-1]
	require.Empty(t, candidate.GetBatch().GetOrders()[1].GetTechnical().GetAccountTypeReclassificationCandidates())
}
