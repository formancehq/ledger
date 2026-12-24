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

func TestLedgerPrerequisiteAndSaveReadParity(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	const ledger = "new-ledger"
	const library = "pay"
	const script = "send [USD/2 10] (source = @world destination = @alice)"
	create := &servicepb.Request{Type: &servicepb.Request_CreateLedger{CreateLedger: &servicepb.CreateLedgerRequest{Name: ledger}}}
	save := func(version string) *servicepb.Request {
		return &servicepb.Request{Type: &servicepb.Request_SaveNumscript{SaveNumscript: &servicepb.SaveNumscriptRequest{
			Ledger: ledger, Name: library, Content: script, Version: version,
		}}}
	}
	execute := stateReadInline(script)
	execute.GetApply().Ledger = ledger

	result, err := h.admission.Admit(ctx, numscriptReplayBatch("ledger-and-library", create, save("2.0.0"), save("1.0.0"), execute))
	require.NoError(t, err)
	require.Len(t, result.Logs, 4)
	proposal := h.proposals[len(h.proposals)-1]
	orders := proposal.GetBatch().GetOrders()

	var missing, live, withBoundary domain.PreparationReadJournal
	state := domain.LedgerPrerequisite{Present: true, Mode: commonpb.LedgerMode_LEDGER_MODE_NORMAL}
	require.Nil(t, (domain.LedgerPrerequisite{}).Observe(&missing, ledger))
	require.Nil(t, state.Observe(&live, ledger))
	require.Nil(t, state.Observe(&withBoundary, ledger))
	require.Nil(t, domain.ObserveBoundaryPresence(&withBoundary, ledger, true))
	key := domain.LedgerKey{Name: ledger}
	requireIndexedRead(t, proposal, attrcode.Ledger, key, missing.Reads()[0], prerequisiteReads(orders[0])[0])
	requireIndexedRead(t, proposal, attrcode.Ledger, key, live.Reads()[0], prerequisiteReads(orders[1])[0])
	requireIndexedRead(t, proposal, attrcode.Ledger, key, live.Reads()[0], prerequisiteReads(orders[2])[0])
	requireIndexedRead(t, proposal, attrcode.Ledger, key, withBoundary.Reads()[0], prerequisiteReads(orders[3])[0])
	requireIndexedRead(t, proposal, attrcode.Boundary, key, withBoundary.Reads()[1], prerequisiteReads(orders[3])[1])

	var saved domain.PreparationReadJournal
	slot, failure := saved.Begin(attrcode.NumscriptContent, domain.NumscriptEntryKey{LedgerName: ledger, Name: library, Version: "1.0.0"})
	require.Nil(t, failure)
	require.Nil(t, slot.Observe("", false))
	pointer, failure := saved.Begin(attrcode.NumscriptVersion, domain.NumscriptVersionKey{LedgerName: ledger, Name: library})
	require.Nil(t, failure)
	require.Nil(t, pointer.Observe("2.0.0", true))
	reads := handlerReads(orders[2])
	require.Len(t, reads, 2)
	requireIndexedRead(t, proposal, attrcode.NumscriptContent, domain.NumscriptEntryKey{LedgerName: ledger, Name: library, Version: "1.0.0"}, saved.Reads()[0], reads[0])
	requireIndexedRead(t, proposal, attrcode.NumscriptVersion, domain.NumscriptVersionKey{LedgerName: ledger, Name: library}, saved.Reads()[1], reads[1])

	_, err = h.admission.Admit(ctx, numscriptReplayBatch("duplicate-save", save("2.0.0")))
	var duplicate *domain.ErrNumscriptVersionAlreadyExists
	require.ErrorAs(t, err, &duplicate)
	require.Len(t, handlerReads(lastProposedOrder(t, h)), 1)
}

func TestLedgerPrerequisiteKeepsDeletedVerdict(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	const ledger = "metadata-replay"
	remove := &servicepb.Request{Type: &servicepb.Request_DeleteLedger{DeleteLedger: &servicepb.DeleteLedgerRequest{Name: ledger}}}
	_, err := h.admission.Admit(ctx, numscriptReplayBatch("delete-then-apply",
		remove, stateReadInline("send [USD/2 10] (source = @world destination = @alice)")))
	var deleted *domain.ErrLedgerDeleted
	require.ErrorAs(t, err, &deleted)
	proposal := h.proposals[len(h.proposals)-1]
	orders := proposal.GetBatch().GetOrders()
	var prerequisites domain.PreparationReadJournal
	require.Nil(t, (domain.LedgerPrerequisite{Present: true, Deleted: true}).Observe(&prerequisites, ledger))
	require.Nil(t, domain.ObserveBoundaryPresence(&prerequisites, ledger, false))
	key := domain.LedgerKey{Name: ledger}
	requireIndexedRead(t, proposal, attrcode.Ledger, key, prerequisites.Reads()[0], prerequisiteReads(orders[1])[0])
	requireIndexedRead(t, proposal, attrcode.Boundary, key, prerequisites.Reads()[1], prerequisiteReads(orders[1])[1])
}

// prerequisiteReads isolates the prefix while tests assert its exact order.
func prerequisiteReads(order *raftcmdpb.Order) [][]byte {
	reads := order.GetTechnical().GetPreparationReadJournal().GetReads()
	ledger := order.GetLedgerScoped()
	if ledger == nil || len(reads) == 0 {
		return nil
	}
	journal := domain.VerifyPreparationReadsStrictly(reads)
	key := domain.LedgerKey{Name: ledger.GetLedger()}
	_, indexed := raftcmdpb.PreparationReadIndex(reads[0])
	if !indexed && !journal.NextReadIs(attrcode.Ledger, key) {
		return nil
	}
	if ledger.GetApply() != nil {
		return reads[:2]
	}

	return reads[:1]
}

func handlerReads(order *raftcmdpb.Order) [][]byte {
	reads := order.GetTechnical().GetPreparationReadJournal().GetReads()[len(prerequisiteReads(order)):]
	if intent, ok := domain.ExecutionIntentFor(order.GetLedgerScoped().GetApply()); ok && intent.Reference != "" && len(reads) != 0 {
		if call, _, valid := raftcmdpb.DecodeAttributeCall(reads[0]); valid && call == raftcmdpb.AttributeGet {
			return reads[1:]
		}
	}

	return reads
}

func requireIndexedRead(t *testing.T, proposal *raftcmdpb.Proposal, kind byte, key domain.AttributeKey, want, got []byte) {
	t.Helper()
	position, indexed := raftcmdpb.PreparationReadIndex(got)
	require.True(t, indexed, "cache observation must reference the execution plan")
	entries := proposal.GetExecutionPlan().GetAttributes()
	require.Less(t, int(position), len(entries))
	entry := entries[position]
	id, tag := attributes.MakeKey(key.AppendBytes(nil))
	require.Equal(t, uint32(kind), entry.GetAttrCode())
	require.Equal(t, id[:], entry.GetId().GetId())
	require.Equal(t, tag, entry.GetId().GetTag())
	require.Equal(t, want[8:], got[len(got)-8:])
}

type testJournalIndex struct {
	plans []*raftcmdpb.AttributeCoverage
}

func (r testJournalIndex) MatchPreparationIndex(index uint32, code byte, key domain.AttributeKey) (bool, bool) {
	if uint64(index) >= uint64(len(r.plans)) {
		return false, false
	}
	plan := r.plans[index]
	id, tag := attributes.MakeKey(key.AppendBytes(nil))

	return plan.GetAttrCode() == uint32(code) &&
		attributes.U128FromBytes(plan.GetId().GetId()) == id && plan.GetId().GetTag() == tag, true
}

func verifyHandlerReads(proposal *raftcmdpb.Proposal, order *raftcmdpb.Order) *domain.PreparationReadJournal {
	journal := domain.VerifyPreparationReadsStrictly(handlerReads(order))
	journal.SetCoverageIndex(testJournalIndex{plans: proposal.GetExecutionPlan().GetAttributes()})

	return journal
}
