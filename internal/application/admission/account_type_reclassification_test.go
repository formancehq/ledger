package admission

import (
	"context"
	"math/big"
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
	"github.com/formancehq/ledger/v3/pkg/actions"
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

func TestRemoveNormalAccountTypePurgesNewlyEphemeralAccount(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	const ledger = "metadata-replay"
	const drained, funded, untouched = "clearing:drained", "clearing:funded", "clearing:untouched"
	admit := func(requests ...*servicepb.Request) *domain.ApplyResult {
		t.Helper()
		result, err := h.admission.Admit(ctx, servicepb.UnsignedApplyRequest("", requests...))
		require.NoError(t, err)

		return result
	}
	move := func(source, destination string) *servicepb.Request {
		return actions.CreateForceTransactionAction(ledger, []*commonpb.Posting{
			actions.NewPosting(source, destination, big.NewInt(5), "USD"),
		}, nil)
	}
	volumeKey := func(address string) domain.VolumeKey {
		return domain.NewVolumeKey(ledger, address, "USD", "")
	}
	metadataKey := func(address string) domain.MetadataKey {
		return domain.MetadataKey{AccountKey: volumeKey(address).AccountKey, Key: "status"}
	}
	admit(actions.AddAccountTypeAction(ledger, "normal", "clearing:{id}"),
		actions.AddAccountTypeAction(ledger, "still-normal", untouched),
		actions.AddEphemeralAccountTypeAction(ledger, "ephemeral", "{pool}:{id}"))
	admit(move("world", drained), move("world", funded), move("world", untouched))
	admit(move(drained, "world"), move(untouched, "world"))
	admit(actions.SaveAccountMetadataAction(ledger, drained, map[string]string{"status": "before"}),
		actions.SaveAccountMetadataAction(ledger, untouched, map[string]string{"status": "preserve"}))
	attrs, store := h.admission.attrs, h.admission.store
	drainedKey := volumeKey(drained)
	before, err := attrs.AccountIncarnation.Get(store, drainedKey.AccountKey.Bytes())
	require.NoError(t, err)
	require.NotNil(t, before)
	require.Zero(t, before.GetLiveVolumeCount())
	beforeVolume, err := attrs.Volume.Get(store, drainedKey.Bytes())
	require.NoError(t, err)
	require.NotNil(t, beforeVolume)
	beforeMeta, err := attrs.Metadata.Get(store, metadataKey(drained).Bytes())
	require.NoError(t, err)
	require.NotNil(t, beforeMeta)

	result := admit(actions.RemoveAccountTypeAction(ledger, "normal"))
	require.Len(t, result.Logs, 1)
	log := result.Logs[0].GetPayload().GetApply().GetLog()
	require.Equal(t, "normal", log.GetData().GetRemovedAccountType().GetName())
	require.Equal(t, []string{drained}, log.GetPurgedAccounts())
	current, err := attrs.AccountIncarnation.Get(store, drainedKey.AccountKey.Bytes())
	require.NoError(t, err)
	require.Nil(t, current)
	volume, err := attrs.Volume.Get(store, drainedKey.Bytes())
	require.NoError(t, err)
	require.Nil(t, volume)
	metadata, err := attrs.Metadata.Get(store, metadataKey(drained).Bytes())
	require.NoError(t, err)
	require.Nil(t, metadata)
	fundedKey := volumeKey(funded)
	retained, err := attrs.AccountIncarnation.Get(store, fundedKey.AccountKey.Bytes())
	require.NoError(t, err)
	require.Equal(t, commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL, retained.GetPersistence())
	require.EqualValues(t, 1, retained.GetLiveVolumeCount())
	metadata, err = attrs.Metadata.Get(store, metadataKey(untouched).Bytes())
	require.NoError(t, err)
	require.Equal(t, commonpb.NewStringValue("preserve"), metadata)

	admit(move("world", drained))
	reborn, err := attrs.AccountIncarnation.Get(store, drainedKey.AccountKey.Bytes())
	require.NoError(t, err)
	require.Greater(t, reborn.GetBirthSequence(), before.GetBirthSequence())
	volume, err = attrs.Volume.Get(store, drainedKey.Bytes())
	require.NoError(t, err)
	require.EqualValues(t, 5, volume.GetInput().ToBigInt().Uint64())
	require.Zero(t, volume.GetOutput().ToBigInt().Sign())
	metadata, err = attrs.Metadata.Get(store, metadataKey(drained).Bytes())
	require.NoError(t, err)
	require.Nil(t, metadata)
}
