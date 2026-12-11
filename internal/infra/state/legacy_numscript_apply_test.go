package state

import (
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestFSMApplyReplaysRC6AggregateHashNumscriptOrder(t *testing.T) {
	t.Parallel()
	const ledger = "legacy-numscript"
	const script = `vars { monetary $amount = balance(@bank, USD/2) }
send $amount (source = @world destination = @bank:legacy-proof)`
	legacyHash, err := hex.DecodeString("5f32b2cf34cc4636572e6d30a5e8466388e52a055584843336b55ae0a0fb180a")
	require.NoError(t, err)

	machine, store, _ := newTestMachine(t)
	initial := makeProposal(1, createLedgerOrder(ledger), createTransactionOrder(ledger, false,
		&commonpb.Posting{Source: "world", Destination: "bank", Asset: "USD/2", Amount: commonpb.NewUint256FromUint64(100)}))
	result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, 1, initial))
	require.NoError(t, err)
	require.NoError(t, result.Results[0].Error)

	legacy := createTransactionOrder(ledger, false)
	legacy.GetLedgerScoped().GetApply().GetCreateTransaction().Script = &commonpb.Script{Plain: script}
	legacy.Technical = &raftcmdpb.OrderTechnical{InputsResolutionHash: legacyHash}
	require.Empty(t, legacy.GetTechnical().GetInputCheckpoints())
	proposal := makeProposal(2, legacy)
	for _, account := range []string{"world", "bank", "bank:legacy-proof"} {
		key := domain.NewVolumeKey(ledger, account, "USD/2", "")
		id, _ := attributes.MakeKey(key.Bytes())
		// The order retains the RC.6 hash format. The plan supplies schema 4 coverage.
		proposal.ExecutionPlan.Attributes = append(proposal.ExecutionPlan.Attributes,
			declareTestPlan(id, dal.SubAttrVolume), declareTestIncarnationPlan(ledger, account))
	}

	result, err = machine.ApplyEntries(t.Context(), store, makeEntry(t, 2, proposal))
	require.NoError(t, err)
	require.NoError(t, result.Results[0].Error)
	require.Len(t, result.Results[0].Logs, 1)
	postings := result.Results[0].Logs[0].GetCreatedLog().GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction().GetPostings()
	require.Len(t, postings, 1)
	require.Equal(t, uint64(100), postings[0].GetAmount().ToBigInt().Uint64())
	require.Equal(t, "bank:legacy-proof", postings[0].GetDestination())
}
