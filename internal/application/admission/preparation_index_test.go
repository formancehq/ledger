package admission

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/attrcode"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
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
	require.Len(t, first, 8)
	require.Len(t, system, 1)
	require.Len(t, system[0], 16)
	for _, entry := range first[:2] {
		require.Len(t, entry, 9)
	}
	calls := []raftcmdpb.AttributeCall{
		raftcmdpb.AttributeGet, raftcmdpb.AttributeGet,
		raftcmdpb.AttributePut, raftcmdpb.AttributePut,
		raftcmdpb.AttributeGet, raftcmdpb.AttributeGet,
	}
	plan := proposal.GetExecutionPlan().GetAttributes()
	for i, entry := range first[2:] {
		call, index, ok := raftcmdpb.DecodeAttributeCall(entry)
		require.True(t, ok)
		require.Equal(t, calls[i], call)
		require.Equal(t, uint32(attrcode.Volume), plan[index].GetAttrCode())
		account := [2]string{"world", "alice"}[i%2]
		key := domain.NewVolumeKey("metadata-replay", account, "USD/2", "")
		id, tag := attributes.MakeKey(key.AppendBytes(nil))
		require.Equal(t, id[:], plan[index].GetId().GetId())
		require.Equal(t, tag, plan[index].GetId().GetTag())
		residual := orders[0].GetTechnical().GetJournal().GetAdditionalAccesses()
		require.True(t, int(index/8) >= len(residual) || residual[index/8]&(1<<(index%8)) == 0)
	}
	require.Empty(t, orders[1].GetTechnical().GetJournal().GetAdditionalAccesses())

	before := h.machine.State.NextAuditSequenceID
	replay, err := h.admission.Admit(ctx, req)
	require.NoError(t, err)
	require.True(t, replay.Replayed)
	require.Equal(t, before, h.machine.State.NextAuditSequenceID)
}

func TestPostingCallJournalRejectsMissingPostCommitRead(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	request := numscriptReplayBatch("", skipReplayCreate("", false, skipReplayPosting("world", "alice")))
	_, err := h.admission.Admit(ctx, request)
	require.NoError(t, err)

	proposal := h.proposals[len(h.proposals)-1].CloneVT()
	proposal.PredictedIndex = 0
	journal := proposal.GetBatch().GetOrders()[0].GetTechnical().GetPreparationReadJournal()
	journal.Reads = journal.GetReads()[:len(journal.GetReads())-1]
	audit, sequence := h.machine.State.NextAuditSequenceID, h.machine.State.NextSequenceID
	result := h.apply(proposal)
	var invalid *domain.ErrInvalidExecutionPlan
	require.ErrorAs(t, result.Error, &invalid)
	require.Equal(t, audit, h.machine.State.NextAuditSequenceID)
	require.Equal(t, sequence, h.machine.State.NextSequenceID)

	volume, err := h.admission.attrs.Volume.Get(h.admission.store, domain.NewVolumeKey("metadata-replay", "alice", "USD/2", "").Bytes())
	require.NoError(t, err)
	require.EqualValues(t, 100, volume.GetInput().GetV0(), "the writes staged before the missing read must roll back")
}

func TestPostingCallBudgetPreservesReferenceConflict(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	const reference = "already-in-use"
	_, err := h.admission.Admit(ctx, numscriptReplayBatch("", skipReplayCreate(reference, false, skipReplayPosting("world", "alice"))))
	require.NoError(t, err)

	p := skipReplayPosting("world", "alice").GetPostings()[0]
	postings := make([]*commonpb.Posting, 4097)
	for i := range postings {
		postings[i] = p
	}
	payload := &servicepb.CreateTransactionPayload{Postings: postings}
	_, err = h.admission.Admit(ctx, numscriptReplayBatch("", skipReplayCreate(reference, false, payload)))
	var conflict *domain.ErrTransactionReferenceConflict
	require.ErrorAs(t, err, &conflict)
	journal := lastProposedOrder(t, h).GetTechnical().GetPreparationReadJournal()
	require.Equal(t, raftcmdpb.PreparationReadJournal_READ_LIMIT_EXCEEDED, journal.GetOutcome())
	require.Equal(t, domain.PreparationCallsPerOrder, journal.GetLimitExceeded().GetUnit())
	require.Len(t, journal.GetReads(), int(journal.GetLimitExceeded().GetLimit()))

	audit := h.machine.State.NextAuditSequenceID
	_, err = h.admission.Admit(ctx, numscriptReplayBatch("", skipReplayCreate("fresh", false, payload)))
	var limit *domain.ErrExecutionPlanTooLarge
	require.ErrorAs(t, err, &limit)
	require.Equal(t, domain.PreparationCallsPerOrder, limit.Unit)
	require.Equal(t, audit, h.machine.State.NextAuditSequenceID)
}
