package admission

import (
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestAdmitConcurrentNormalFirstFunding(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := newMetadataReplayHarness(t)
		ctx := attributedTestContext(t.Context())
		h.pendingApplies = make(chan func(), 2)
		results := make(chan error, 2)
		submit := func(key string) {
			_, err := h.admission.Admit(ctx, metadataReplayRequest(key, "test"))
			results <- err
		}

		go submit("first")
		applyFirst := <-h.pendingApplies
		go submit("second")
		applySecond := <-h.pendingApplies
		applyFirst()
		require.NoError(t, <-results)
		applySecond()
		require.NoError(t, <-results)

		pair, err := h.admission.attrs.Volume.Get(h.admission.store,
			domain.NewVolumeKey("metadata-replay", "alice", "USD/2", "").Bytes())
		require.NoError(t, err)
		require.Equal(t, uint64(200), pair.GetInput().ToBigInt().Uint64())
	})
}

func TestAdmitTransientMetadataSurvivesColdPreload(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	const ledger = "metadata-replay"
	const addr = "clearing:one"
	add := &servicepb.Request{Type: &servicepb.Request_AddAccountType{
		AddAccountType: &servicepb.AddAccountTypeLedgerRequest{
			Ledger: ledger,
			AccountType: &commonpb.AccountType{
				Name: "clearing", Pattern: "clearing:{id}",
				Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT,
			},
		},
	}}
	_, err := h.admission.Admit(ctx, servicepb.UnsignedApplyRequest("", add))
	require.NoError(t, err)
	target := &commonpb.Target{Target: &commonpb.Target_Account{Account: &commonpb.TargetAccount{Addr: addr}}}
	apply := func(action *servicepb.LedgerAction) {
		t.Helper()
		_, err := h.admission.Admit(ctx, servicepb.UnsignedApplyRequest("", &servicepb.Request{
			Type: &servicepb.Request_Apply{Apply: &servicepb.LedgerApplyRequest{Ledger: ledger, Action: action}},
		}))
		require.NoError(t, err)
	}
	apply(&servicepb.LedgerAction{Data: &servicepb.LedgerAction_AddMetadata{
		AddMetadata: &commonpb.SaveMetadataCommand{
			Target: target, Metadata: map[string]*commonpb.MetadataValue{"status": commonpb.NewStringValue("open")},
		},
	}})
	account := domain.AccountKey{LedgerName: ledger, Account: addr}
	incarnation, err := h.admission.attrs.AccountIncarnation.Get(h.admission.store, account.Bytes())
	require.NoError(t, err)
	require.Positive(t, incarnation.GetBirthSequence())
	require.Nil(t, incarnation.GetInsertedAt())
	require.Nil(t, incarnation.GetUpdatedAt())

	// Retire both generations of just the child cache. The next admission
	// must read metadata from primary and use the persisted transient owner.
	h.machine.Registry.Cache.AccountMetadata.Rotate()
	h.machine.Registry.Cache.AccountMetadata.Rotate()
	apply(&servicepb.LedgerAction{Data: &servicepb.LedgerAction_DeleteMetadata{
		DeleteMetadata: &commonpb.DeleteMetadataCommand{Target: target, Key: "status"},
	}})
	proposal := h.proposals[len(h.proposals)-1]
	var seeded bool
	for _, coverage := range proposal.GetExecutionPlan().GetAttributes() {
		if coverage.GetAttrCode() == uint32(dal.SubAttrMetadata) {
			require.NotNil(t, coverage.GetValue())
			require.Equal(t, incarnation.GetBirthSequence(), coverage.GetValue().GetBirthSequence())
			seeded = true
		}
	}
	require.True(t, seeded)

	value, err := h.admission.attrs.Metadata.Get(h.admission.store,
		(domain.MetadataKey{AccountKey: account, Key: "status"}).Bytes())
	require.NoError(t, err)
	require.Nil(t, value)
}
