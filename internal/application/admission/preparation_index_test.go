package admission

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

func TestPreparationCoverageIndexInteroperatesWithSystemReads(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	checkpoint := &servicepb.Request{Type: &servicepb.Request_CreateQueryCheckpoint{
		CreateQueryCheckpoint: &servicepb.CreateQueryCheckpointRequest{},
	}}
	req := numscriptReplayBatch("mixed-reads", skipReplayCreate("", false, skipReplayPosting("world", "alice")), checkpoint)
	res, err := h.admission.Admit(ctx, req)
	require.NoError(t, err)
	require.Len(t, res.Logs, 2)
	require.NotNil(t, res.Logs[0].GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction())

	proposal := h.proposals[len(h.proposals)-1]
	orders := proposal.GetBatch().GetOrders()
	first := orders[0].GetTechnical().GetPreparationReadJournal().GetReads()
	system := orders[1].GetTechnical().GetPreparationReadJournal().GetReads()
	require.Len(t, first, 2)
	require.Len(t, system, 1)
	require.Len(t, system[0], 16)
	for _, entry := range first {
		require.Len(t, entry, 9)
	}
	require.NotEmpty(t, orders[0].GetTechnical().GetJournal().GetAdditionalAccesses(), "posting volumes still need authorization")
	require.Empty(t, orders[1].GetTechnical().GetJournal().GetAdditionalAccesses())

	before := h.machine.State.NextAuditSequenceID
	replay, err := h.admission.Admit(ctx, req)
	require.NoError(t, err)
	require.True(t, replay.Replayed)
	require.Equal(t, before, h.machine.State.NextAuditSequenceID)
}
