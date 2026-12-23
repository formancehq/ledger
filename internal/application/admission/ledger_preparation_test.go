package admission

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing/numscript"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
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
	orders := h.proposals[len(h.proposals)-1].GetBatch().GetOrders()

	var missing, live, withBoundary domain.PreparationReadJournal
	state := domain.LedgerPrerequisite{Present: true, Mode: commonpb.LedgerMode_LEDGER_MODE_NORMAL}
	require.Nil(t, (domain.LedgerPrerequisite{}).Observe(&missing, ledger))
	require.Nil(t, state.Observe(&live, ledger))
	require.Nil(t, state.Observe(&withBoundary, ledger))
	require.Nil(t, domain.ObserveBoundaryPresence(&withBoundary, ledger, true))
	require.Equal(t, missing.Reads(), orders[0].GetTechnical().GetLedgerPrerequisiteReads())
	require.Equal(t, live.Reads(), orders[1].GetTechnical().GetLedgerPrerequisiteReads())
	require.Equal(t, live.Reads(), orders[2].GetTechnical().GetLedgerPrerequisiteReads())
	require.Equal(t, withBoundary.Reads(), orders[3].GetTechnical().GetLedgerPrerequisiteReads())

	var saved domain.PreparationReadJournal
	_, _, failure, err := numscript.ReadSaveInputs(&saved, domain.NumscriptEntryKey{LedgerName: ledger, Name: library, Version: "1.0.0"},
		func(domain.NumscriptEntryKey) (bool, error) { return false, nil },
		func(domain.NumscriptVersionKey) (string, error) { return "2.0.0", nil })
	require.NoError(t, err)
	require.Nil(t, failure)
	require.Equal(t, saved.Reads(), orders[2].GetTechnical().GetPreparationReadJournal().GetReads())

	_, err = h.admission.Admit(ctx, numscriptReplayBatch("duplicate-save", save("2.0.0")))
	var duplicate *domain.ErrNumscriptVersionAlreadyExists
	require.ErrorAs(t, err, &duplicate)
	require.Len(t, lastProposedOrder(t, h).GetTechnical().GetPreparationReadJournal().GetReads(), 1)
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
	orders := h.proposals[len(h.proposals)-1].GetBatch().GetOrders()
	var prerequisites domain.PreparationReadJournal
	require.Nil(t, (domain.LedgerPrerequisite{Present: true, Deleted: true}).Observe(&prerequisites, ledger))
	require.Nil(t, domain.ObserveBoundaryPresence(&prerequisites, ledger, false))
	require.Equal(t, prerequisites.Reads(), orders[1].GetTechnical().GetLedgerPrerequisiteReads())
}
