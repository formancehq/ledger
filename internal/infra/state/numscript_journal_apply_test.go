package state

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing/numscript"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestFSMApplyAcceptsJournaledNumscriptOrder(t *testing.T) {
	t.Parallel()
	const ledger = "journaled-numscript"
	const script = `vars { monetary $amount = balance(@bank, USD/2) }
send $amount (source = @world destination = @bank:journal-proof)`
	var journal domain.PreparationReadJournal
	_, err := numscript.PrepareNumscriptDependencies(numscript.NewNumscriptCache(16), script, nil, ledger, journalGateSource{}, false, &journal)
	require.NoError(t, err)

	machine, store, _ := newTestMachine(t)
	initial := makeProposal(1, createLedgerOrder(ledger), createTransactionOrder(ledger, false,
		&commonpb.Posting{Source: "world", Destination: "bank", Asset: "USD/2", Amount: commonpb.NewUint256FromUint64(1000)}))
	result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, 1, initial))
	require.NoError(t, err)
	require.NoError(t, result.Results[0].Error)

	order := createTransactionOrder(ledger, false)
	order.GetLedgerScoped().GetApply().GetCreateTransaction().Script = &commonpb.Script{Plain: script}
	order.Technical = &raftcmdpb.OrderTechnical{PreparationReadJournal: &raftcmdpb.PreparationReadJournal{Reads: journal.Reads(), Outcome: raftcmdpb.PreparationReadJournal_READY}}
	require.Len(t, order.GetTechnical().GetPreparationReadJournal().GetReads(), 1)
	proposal := makeProposal(2, order)
	for _, account := range []string{"world", "bank", "bank:journal-proof"} {
		key := domain.NewVolumeKey(ledger, account, "USD/2", "")
		id, _ := attributes.MakeKey(key.Bytes())
		accountID, _ := attributes.MakeKey(key.AccountKey.Bytes())
		proposal.ExecutionPlan.Attributes = append(proposal.ExecutionPlan.Attributes,
			declareTestPlan(id, dal.SubAttrVolume), declareTestPlan(accountID, dal.SubAttrAccountIncarnation))
	}

	result, err = machine.ApplyEntries(t.Context(), store, makeEntry(t, 2, proposal))
	require.NoError(t, err)
	require.NoError(t, result.Results[0].Error)
	require.Len(t, result.Results[0].Logs, 1)
	postings := result.Results[0].Logs[0].GetCreatedLog().GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction().GetPostings()
	require.Len(t, postings, 1)
	require.Equal(t, uint64(1000), postings[0].GetAmount().ToBigInt().Uint64())
	require.Equal(t, "bank:journal-proof", postings[0].GetDestination())
}

func TestFSMApplyAllowsDirectOrdersWithOrWithoutEmptyJournal(t *testing.T) {
	t.Parallel()
	machine, store, _ := newTestMachine(t)
	const ledger = "optional-journal"

	direct := createLedgerOrder(ledger)
	result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, 1, makeProposal(1, direct)))
	require.NoError(t, err)
	require.NoError(t, result.Results[0].Error)
	require.Nil(t, direct.GetTechnical().GetPreparationReadJournal())

	order := createTransactionOrder(ledger, false, newPosting("world", "alice", "USD/2", 1))
	order.Technical = &raftcmdpb.OrderTechnical{PreparationReadJournal: &raftcmdpb.PreparationReadJournal{}}
	result, err = machine.ApplyEntries(t.Context(), store, makeEntry(t, 2, makeProposal(2, order)))
	require.NoError(t, err)
	require.NoError(t, result.Results[0].Error)
	require.True(t, result.Results[0].AuditEntryWritten)
}

func TestFSMApplyRejectsUnconsumedPreparationEvidence(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		journal *raftcmdpb.PreparationReadJournal
		reason  string
	}{
		{
			name:    "unconsumed read",
			journal: &raftcmdpb.PreparationReadJournal{Reads: [][]byte{make([]byte, 32)}},
			reason:  "preparation journal read 0: unconsumed reads",
		},
		{
			name:    "unconsumed expected output",
			journal: &raftcmdpb.PreparationReadJournal{ExpectedOutputs: [][]byte{make([]byte, 16)}},
			reason:  "expected outputs require covered execution reads",
		},
		{
			name:    "unhandled replan",
			journal: &raftcmdpb.PreparationReadJournal{Outcome: raftcmdpb.PreparationReadJournal_REPLAN},
			reason:  "preparation failure requires re-planning",
		},
		{
			name: "unhandled limit",
			journal: &raftcmdpb.PreparationReadJournal{
				Outcome:       raftcmdpb.PreparationReadJournal_READ_LIMIT_EXCEEDED,
				LimitExceeded: &raftcmdpb.ExecutionPlanLimit{Size: 2, Limit: 1},
			},
			reason: "unhandled preparation read limit",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			machine, store, _ := newTestMachine(t)
			const ledger = "unconsumed"
			order := createLedgerOrder(ledger)
			order.Technical = &raftcmdpb.OrderTechnical{PreparationReadJournal: tc.journal}
			proposal := makeProposal(1, order)
			proposal.Idempotency = &commonpb.Idempotency{Key: "create"}
			before := machine.State.NextAuditSequenceID
			result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, 1, proposal))
			require.NoError(t, err)
			var invalid *domain.ErrInvalidExecutionPlan
			require.ErrorAs(t, result.Results[0].Error, &invalid)
			require.Equal(t, tc.reason, invalid.Reason_)
			require.Empty(t, result.Results[0].Logs)
			require.False(t, result.Results[0].AuditEntryWritten)
			require.Equal(t, before, machine.State.NextAuditSequenceID)

			retry := makeProposal(2, createLedgerOrder(ledger))
			retry.Idempotency = proposal.GetIdempotency()
			result, err = machine.ApplyEntries(t.Context(), store, makeEntry(t, 2, retry))
			require.NoError(t, err)
			require.NoError(t, result.Results[0].Error)
			require.False(t, result.Results[0].Replayed)
			require.True(t, result.Results[0].AuditEntryWritten)
		})
	}
}
