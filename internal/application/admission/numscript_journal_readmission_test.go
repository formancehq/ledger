package admission

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/pkg/kv"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

func TestNumscriptJournal_RedirectRejectsThenReadmitsOnce(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(context.Background())
	apply := func(action *servicepb.LedgerAction) *servicepb.ApplyRequest {
		return servicepb.UnsignedApplyRequest("", &servicepb.Request{Type: &servicepb.Request_Apply{
			Apply: &servicepb.LedgerApplyRequest{Ledger: "metadata-replay", Action: action},
		}})
	}
	deposit := func(account string) *servicepb.ApplyRequest {
		return apply(&servicepb.LedgerAction{Data: &servicepb.LedgerAction_CreateTransaction{
			CreateTransaction: &servicepb.CreateTransactionPayload{Postings: []*commonpb.Posting{{
				Source: "world", Destination: account, Asset: "USD/2", Amount: commonpb.NewUint256FromUint64(1000),
			}}},
		}})
	}
	metadata := func(account string) *servicepb.ApplyRequest {
		return apply(&servicepb.LedgerAction{Data: &servicepb.LedgerAction_AddMetadata{
			AddMetadata: &commonpb.SaveMetadataCommand{
				Target:   &commonpb.Target{Target: &commonpb.Target_Account{Account: &commonpb.TargetAccount{Addr: "config"}}},
				Metadata: map[string]*commonpb.MetadataValue{"payout_account": commonpb.NewStringValue(account)},
			},
		}})
	}
	for _, request := range []*servicepb.ApplyRequest{deposit("treasury"), deposit("reserve"), metadata("treasury")} {
		_, err := h.admission.Admit(ctx, request)
		require.NoError(t, err)
	}

	script := `vars { account $src = meta(@config, "payout_account") }
send [USD/2 100] (source = $src destination = @merchant)`
	scriptRequest := apply(&servicepb.LedgerAction{Data: &servicepb.LedgerAction_ExecuteNumscript{
		ExecuteNumscript: &servicepb.ExecuteNumscriptPayload{Script: &commonpb.Script{Plain: script}},
	}})
	// Admission prepares against treasury. Before this proposal applies, make
	// the committed dependency visible in both Pebble and the FSM cache.
	h.beforeApply = func(_ *raftcmdpb.Proposal) {
		h.beforeApply = nil
		moveJournalTestPayoutAccount(t, h)
	}
	_, err := h.admission.Admit(ctx, scriptRequest)
	require.ErrorIs(t, err, domain.ErrStaleInputsResolution)
	require.Len(t, h.proposals, 4)
	require.NotEmpty(t, h.proposals[3].GetBatch().GetOrders()[0].GetTechnical().GetPreparationReadJournal().GetReads())
	readBalance := func(account string) string {
		reader, readErr := h.admission.store.NewReadHandle()
		require.NoError(t, readErr)
		defer func() { require.NoError(t, reader.Close()) }()
		volume, readErr := h.admission.attrs.Volume.Get(reader, domain.NewVolumeKey("metadata-replay", account, "USD/2", "").Bytes())
		require.NoError(t, readErr)
		require.NotNil(t, volume)

		return volume.GetInput().ToBigInt().Sub(volume.GetInput().ToBigInt(), volume.GetOutput().ToBigInt()).String()
	}
	require.Equal(t, "1000", readBalance("reserve"), "rejected proposal must not debit reserve")

	_, err = h.admission.Admit(ctx, scriptRequest)
	require.NoError(t, err)
	require.Len(t, h.proposals, 5)
	require.NotEqual(t, h.proposals[3].GetBatch().GetOrders()[0].GetTechnical().GetPreparationReadJournal().GetReads(),
		h.proposals[4].GetBatch().GetOrders()[0].GetTechnical().GetPreparationReadJournal().GetReads())

	require.Equal(t, "900", readBalance("reserve"), "successful re-admission must debit reserve once")
	require.Equal(t, "1000", readBalance("treasury"), "redirect must leave treasury untouched")
	require.Equal(t, "100", readBalance("merchant"))
}

func moveJournalTestPayoutAccount(t *testing.T, h *metadataReplayHarness) {
	t.Helper()

	account := domain.AccountKey{LedgerName: "metadata-replay", Account: "config"}
	key := domain.MetadataKey{AccountKey: account, Key: "payout_account"}
	incarnation, getErr := h.admission.attrs.AccountIncarnation.Get(h.admission.store, account.Bytes())
	require.NoError(t, getErr)
	require.NotNil(t, incarnation)
	batch := h.admission.store.OpenWriteSession()
	_, putErr := h.admission.attrs.Metadata.Set(batch, key.Bytes(), commonpb.NewStringValue("reserve"))
	require.NoError(t, putErr)
	_, _, putErr = h.machine.Registry.AccountMetadata.KeyStore().Put(key.Bytes(), attributes.AccountValue[*commonpb.MetadataValue]{Payload: commonpb.NewStringValue("reserve"), Birth: kv.Some(incarnation.GetBirthSequence())})
	require.NoError(t, putErr)
	require.NoError(t, batch.Commit())
}
