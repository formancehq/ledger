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

func TestAdmitEphemeralRecreationClearsMetadataBeforeScriptResolution(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	const ledger, account = "metadata-replay", "clearing:one"
	admit := func(requests ...*servicepb.Request) *domain.ApplyResult {
		t.Helper()
		result, err := h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("", requests...))
		require.NoError(t, err)

		return result
	}
	move := func(source, destination string) *servicepb.Request {
		return actions.CreateTransactionAction(ledger, []*commonpb.Posting{actions.NewPosting(source, destination, big.NewInt(5), "USD")}, nil, nil)
	}
	admit(actions.AddEphemeralAccountTypeAction(ledger, "clearing", "clearing:{id}"), actions.AddAccountTypeAction(ledger, "destination", "destination"))
	admit(move("world", account), actions.SaveAccountMetadataAction(ledger, account, map[string]string{"owner": "old"}))
	accountKey := domain.AccountKey{LedgerName: ledger, Account: account}
	prior, err := h.admission.attrs.AccountIncarnation.Get(h.admission.store, accountKey.Bytes())
	require.NoError(t, err)
	_, err = h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("", move(account, "world"), move("world", account), actions.CreateScriptTransactionAction(ledger, `vars { account $dest = meta(@clearing:one, "owner") }
send [USD 1] (source = @clearing:one destination = $dest)`, nil, nil)))
	require.Error(t, err, "dependency discovery must see absent metadata after closure, rather than the old incarnation's owner")
	require.ErrorContains(t, err, "owner")
	// The script must resolve the new lifetime's metadata, without stale input
	// checkpoints caused by the old lifetime or an earlier same-batch write.
	result := admit(move(account, "world"), move("world", account), actions.SaveAccountMetadataAction(ledger, account, map[string]string{"owner": "destination"}),
		actions.CreateScriptTransactionAction(ledger, `vars { account $dest = meta(@clearing:one, "owner") }
send [USD 1] (source = @clearing:one destination = $dest)`, nil, nil))
	require.Len(t, result.Logs, 4)
	current, err := h.admission.attrs.AccountIncarnation.Get(h.admission.store, accountKey.Bytes())
	require.NoError(t, err)
	require.Greater(t, current.GetBirthSequence(), prior.GetBirthSequence())
	volume, err := h.admission.attrs.Volume.Get(h.admission.store, domain.NewVolumeKey(ledger, account, "USD", "").Bytes())
	require.NoError(t, err)
	require.Equal(t, "5", volume.GetInput().ToBigInt().String())
	require.Equal(t, "1", volume.GetOutput().ToBigInt().String())
}
