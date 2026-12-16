package admission

import (
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/pkg/actions"
)

func TestAddEphemeralAccountTypeDoesNotDeclareExistingAccounts(t *testing.T) {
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
	require.NoError(t, batch.Commit())
	req := actions.AddEphemeralAccountTypeAction(testLedgerName, "ephemeral", "accounts:{id}")
	prepared, err := a.prepareBatchOrders(t.Context(), verifiedBatch{requests: []*servicepb.Request{req}})
	require.NoError(t, err)
	for _, account := range []string{"accounts:a", "accounts:b"} {
		require.False(t, prepared.needs.Has(dal.SubAttrAccountIncarnation,
			(domain.AccountKey{LedgerName: testLedgerName, Account: account}).Bytes()))
	}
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
	row, err := h.admission.attrs.AccountIncarnation.Get(h.admission.store, (domain.AccountKey{LedgerName: "metadata-replay", Account: "accounts:new"}).Bytes())
	require.NoError(t, err)
	require.Nil(t, row)
}

func TestRemoveNormalAccountTypeDefersConversionUntilNextWrite(t *testing.T) {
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
	require.Empty(t, log.GetPurgedAccounts())
	current, err := attrs.AccountIncarnation.Get(store, drainedKey.AccountKey.Bytes())
	require.NoError(t, err)
	require.Equal(t, before, current)
	volume, err := attrs.Volume.Get(store, drainedKey.Bytes())
	require.NoError(t, err)
	require.Equal(t, beforeVolume, volume)
	metadata, err := attrs.Metadata.Get(store, metadataKey(drained).Bytes())
	require.NoError(t, err)
	require.Equal(t, beforeMeta, metadata)
	// Type removal alone retains old state; a later write uses the new chart.
	admit(move("world", drained))
	converted, err := attrs.AccountIncarnation.Get(store, drainedKey.AccountKey.Bytes())
	require.NoError(t, err)
	require.NotNil(t, converted)
	require.Equal(t, before.GetBirthSequence(), converted.GetBirthSequence())
	require.Equal(t, commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL, converted.GetPersistence())
	admit(move(funded, "world"), move(drained, "world"))
	for _, address := range []string{drained, funded} {
		closed, err := attrs.AccountIncarnation.Get(store, volumeKey(address).AccountKey.Bytes())
		require.NoError(t, err)
		require.Nil(t, closed)
		volume, err := attrs.Volume.Get(store, volumeKey(address).Bytes())
		require.NoError(t, err)
		require.Nil(t, volume)
		metadata, err := attrs.Metadata.Get(store, metadataKey(address).Bytes())
		require.NoError(t, err)
		require.Nil(t, metadata)
	}
	retained, err := attrs.AccountIncarnation.Get(store, volumeKey(untouched).AccountKey.Bytes())
	require.NoError(t, err)
	require.NotNil(t, retained)
	require.Equal(t, commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL, retained.GetPersistence())
	metadata, err = attrs.Metadata.Get(store, metadataKey(untouched).Bytes())
	require.NoError(t, err)
	require.Equal(t, commonpb.NewStringValue("preserve"), metadata)
	// New accounts use the fallback and still close when drained.
	const fresh = "clearing:fresh"
	admit(move("world", fresh))
	created, err := attrs.AccountIncarnation.Get(store, volumeKey(fresh).AccountKey.Bytes())
	require.NoError(t, err)
	require.Equal(t, commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL, created.GetPersistence())
	admit(move(fresh, "world"))
	closed, err := attrs.AccountIncarnation.Get(store, volumeKey(fresh).AccountKey.Bytes())
	require.NoError(t, err)
	require.Nil(t, closed)
}

func TestEphemeralTypeStillConvertsTransientMetadataOwner(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	const ledger, address = "metadata-replay", "clearing:transient"
	admit := func(requests ...*servicepb.Request) {
		t.Helper()
		_, err := h.admission.Admit(ctx, servicepb.UnsignedApplyRequest("", requests...))
		require.NoError(t, err)
	}
	move := func(source, destination string) *servicepb.Request {
		return actions.CreateForceTransactionAction(ledger, []*commonpb.Posting{actions.NewPosting(source, destination, big.NewInt(5), "USD")}, nil)
	}
	transient := actions.AddAccountTypeAction(ledger, "clearing", "clearing:{id}")
	transient.GetAddAccountType().AccountType.Persistence = commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT
	admit(transient)
	admit(actions.SaveAccountMetadataAction(ledger, address, map[string]string{"owner": "before"}))
	key := domain.AccountKey{LedgerName: ledger, Account: address}
	attrs, store := h.admission.attrs, h.admission.store
	owner, err := attrs.AccountIncarnation.Get(store, key.Bytes())
	require.NoError(t, err)
	require.Equal(t, commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT, owner.GetPersistence())
	admit(actions.RemoveAccountTypeAction(ledger, "clearing"), actions.AddEphemeralAccountTypeAction(ledger, "clearing", "clearing:{id}"))
	admit(move("world", address))
	funded, err := attrs.AccountIncarnation.Get(store, key.Bytes())
	require.NoError(t, err)
	require.Equal(t, commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL, funded.GetPersistence())
	volume, err := attrs.Volume.Get(store, domain.NewVolumeKey(ledger, address, "USD", "").Bytes())
	require.NoError(t, err)
	require.NotNil(t, volume)
	require.EqualValues(t, 5, volume.GetInput().ToBigInt().Uint64())
	admit(move(address, "world"))
	closed, err := attrs.AccountIncarnation.Get(store, key.Bytes())
	require.NoError(t, err)
	require.Nil(t, closed)
}
