package admission

import (
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/pkg/actions"
)

func TestEphemeralClosurePreparesLaterMetadataReadsFromNewLifetime(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	const ledger = "metadata-replay"
	move := func(from, to string) *servicepb.Request {
		return actions.CreateForceTransactionAction(ledger, []*commonpb.Posting{actions.NewPosting(from, to, big.NewInt(5), "USD")}, nil)
	}
	for _, requests := range [][]*servicepb.Request{
		{actions.AddAccountTypeAction(ledger, "normal", "{id}"), actions.AddEphemeralAccountTypeAction(ledger, "ephemeral", "e:{id}")},
		{move("world", "e:cfg"), actions.SaveAccountMetadataAction(ledger, "e:cfg", map[string]string{"dest": "config"}), actions.SaveAccountMetadataAction(ledger, "config", map[string]string{"dest": "merchant"})},
	} {
		_, err := h.admission.Admit(ctx, servicepb.UnsignedApplyRequest("", requests...))
		require.NoError(t, err)
	}
	script := &servicepb.Request{Type: &servicepb.Request_Apply{Apply: &servicepb.LedgerApplyRequest{Ledger: ledger, Action: &servicepb.LedgerAction{Data: &servicepb.LedgerAction_ExecuteNumscript{ExecuteNumscript: &servicepb.ExecuteNumscriptPayload{Script: &commonpb.Script{Plain: `vars {
 account $cfg = meta(@e:cfg, "dest")
 account $dst = meta($cfg, "dest")
}
send [USD 1] (source = @world destination = $dst)`}}}}}}}
	key := domain.AccountKey{LedgerName: ledger, Account: "e:cfg"}
	before, err := h.admission.attrs.AccountIncarnation.Get(h.admission.store, key.Bytes())
	require.NoError(t, err)
	require.NotNil(t, before)
	checkMissing := func(err error) {
		t.Helper()
		require.Error(t, err)
		require.NotErrorIs(t, err, domain.ErrStaleInputsResolution)
		var execution *domain.ErrNumscriptExecution
		require.ErrorAs(t, err, &execution)
		missing := execution.Details.GetNumscriptMetadataNotFound()
		require.NotNil(t, missing)
		require.Equal(t, "e:cfg", missing.GetAccount())
		require.Equal(t, "dest", missing.GetKey())
	}
	for range 2 {
		_, err := h.admission.Admit(ctx, servicepb.UnsignedApplyRequest("", move("e:cfg", "world"), script))
		checkMissing(err)
		prepared := h.proposals[len(h.proposals)-1].GetBatch().GetOrders()[1].GetTechnical().GetPreparationReadJournal()
		require.GreaterOrEqual(t, len(prepared.GetReads()), 2, "preparation saw old metadata and reached the dependent second read")
		retained, readErr := h.admission.attrs.AccountIncarnation.Get(h.admission.store, key.Bytes())
		require.NoError(t, readErr)
		require.Equal(t, before, retained, "the later failure rolls back the earlier drain and lifetime closure")
	}
	// Splitting the successful drain from the script produces the same definitive
	// missing-metadata verdict; it also proves the combined failure saw no old value.
	_, err = h.admission.Admit(ctx, servicepb.UnsignedApplyRequest("", move("e:cfg", "world")))
	require.NoError(t, err)
	_, err = h.admission.Admit(ctx, servicepb.UnsignedApplyRequest("", script))
	checkMissing(err)
}
