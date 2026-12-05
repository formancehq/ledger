package state

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// ApplyAuditRevertFixture writes two real FSM proposals for the checker parity test.
func ApplyAuditRevertFixture(t *testing.T, reverse bool) (*dal.Store, []uint32) {
	t.Helper()

	machine, store, _ := newTestMachine(t)
	const ledger = "revert-audit"
	postings := []*commonpb.Posting{
		newPosting("world", "A", "USD", 10),
		newPosting("A", "B", "USD", 10),
	}
	initial := makeProposal(1, createLedgerOrder(ledger), createTransactionOrder(ledger, false, postings...))
	result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, 1, initial))
	require.NoError(t, err)
	require.NoError(t, result.Results[0].Error)
	created := result.Results[0].Logs[1].GetCreatedLog().GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction()
	revert := revertObservedTransactionOrder(ledger, created.GetId(), created.GetPostings())
	revert.GetLedgerScoped().GetApply().GetRevertTransaction().Force = true
	proposal := makeProposal(2, revert)
	proposal.ExecutionPlan.Attributes = append(proposal.ExecutionPlan.Attributes, buildVolumePreloads([]*raftcmdpb.Order{initial.GetOrders()[1]})...)
	if reverse {
		proposal.RequiredCapabilities = []uint32{uint32(capabilities.RevertReversePostingOrder)}
	}
	result, err = machine.ApplyEntries(t.Context(), store, makeEntry(t, 2, proposal))
	require.NoError(t, err)
	require.NoError(t, result.Results[0].Error)

	return store, proposal.GetRequiredCapabilities()
}
