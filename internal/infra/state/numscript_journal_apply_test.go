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
	order.Technical = &raftcmdpb.OrderTechnical{Journal: &raftcmdpb.OperationJournal{Preparation: &raftcmdpb.PreparationReadJournal{Reads: journal.Reads(), Outcome: raftcmdpb.PreparationReadJournal_READY}}}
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
	order.Technical = &raftcmdpb.OrderTechnical{Journal: &raftcmdpb.OperationJournal{Preparation: &raftcmdpb.PreparationReadJournal{}}}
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
			journal: &raftcmdpb.PreparationReadJournal{Reads: [][]byte{make([]byte, 16)}},
			reason:  "preparation journal read 0: unconsumed reads",
		},
		{
			name:    "unverified preparation failure",
			journal: &raftcmdpb.PreparationReadJournal{Outcome: raftcmdpb.PreparationReadJournal_VERIFY_PREPARATION_FAILURE},
			reason:  "preparation failure requires verification",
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
			order.Technical = &raftcmdpb.OrderTechnical{Journal: &raftcmdpb.OperationJournal{Preparation: tc.journal}}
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

func TestFSMApplyAuditsFailureOrSkipWithUnconsumedPreparationReads(t *testing.T) {
	t.Parallel()

	const ledger = "journal-before-audit"

	deleteMetadata := func(ledgerName string) *raftcmdpb.Order {
		return &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger: ledgerName,
			Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
				SkippableReasons: []commonpb.ErrorReason{commonpb.ErrorReason_ERROR_REASON_METADATA_NOT_FOUND},
				Data: &raftcmdpb.LedgerApplyOrder_DeleteMetadata{DeleteMetadata: &raftcmdpb.DeleteMetadataOrder{
					Target: &commonpb.Target{Target: &commonpb.Target_Account{Account: &commonpb.TargetAccount{Addr: "world"}}},
					Key:    "missing",
				}},
			}},
		}}}
	}

	for _, tc := range []struct {
		name      string
		order     func() *raftcmdpb.Order
		wantError domain.Describable
	}{
		{
			name:      "audited failure",
			order:     func() *raftcmdpb.Order { return createLedgerOrder(ledger) },
			wantError: &domain.ErrLedgerAlreadyExists{Name: ledger},
		},
		{
			name:  "skip",
			order: func() *raftcmdpb.Order { return deleteMetadata(ledger) },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			machine, store, _ := newTestMachine(t)
			setup, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, 1, makeProposal(1, createLedgerOrder(ledger))))
			require.NoError(t, err)
			require.NoError(t, setup.Results[0].Error)
			before := machine.State.NextAuditSequenceID

			order := tc.order()
			order.Technical = &raftcmdpb.OrderTechnical{Journal: &raftcmdpb.OperationJournal{Preparation: &raftcmdpb.PreparationReadJournal{
				Reads: [][]byte{make([]byte, 16)},
			}},
			}
			key := &commonpb.Idempotency{Key: "journal-retry"}
			proposal := makeProposal(2, order)
			proposal.Idempotency = key
			result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, 2, proposal))
			require.NoError(t, err)
			require.True(t, result.Results[0].AuditEntryWritten)
			require.Equal(t, before+1, machine.State.NextAuditSequenceID)
			if tc.wantError != nil {
				require.ErrorContains(t, result.Results[0].Error, tc.wantError.Error())
				require.Empty(t, result.Results[0].Logs)
			} else {
				require.NoError(t, result.Results[0].Error)
				require.Len(t, result.Results[0].Logs, 1)
				skipped := result.Results[0].Logs[0].GetCreatedLog().GetPayload().GetApply().GetLog().GetData().GetOrderSkipped()
				require.Equal(t, commonpb.ErrorReason_ERROR_REASON_METADATA_NOT_FOUND, skipped.GetReason())
			}

			retry := makeProposal(3, tc.order())
			retry.Idempotency = key
			result, err = machine.ApplyEntries(t.Context(), store, makeEntry(t, 3, retry))
			require.NoError(t, err)
			require.True(t, result.Results[0].Replayed)
			require.False(t, result.Results[0].AuditEntryWritten)
			require.Equal(t, before+1, machine.State.NextAuditSequenceID)
		})
	}
}

func TestFSMApplyLedgerPrerequisiteTakesPrecedenceOverPreparationReads(t *testing.T) {
	t.Parallel()

	const ledger = "journal-ledger-prerequisite"
	for _, tc := range []struct {
		name      string
		deleted   bool
		wantError domain.Describable
	}{
		{name: "missing ledger for direct order", wantError: &domain.ErrLedgerNotFound{Name: ledger}},
		{name: "deleted ledger for revert", deleted: true, wantError: &domain.ErrLedgerDeleted{Name: ledger}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			machine, store, _ := newTestMachine(t)
			var order *raftcmdpb.Order
			var index uint64 = 1
			if tc.deleted {
				setup := makeProposal(index, createLedgerOrder(ledger),
					createTransactionOrder(ledger, true, newPosting("world", "alice", "USD/2", 5)))
				result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, index, setup))
				require.NoError(t, err)
				require.NoError(t, result.Results[0].Error)
				tx := result.Results[0].Logs[1].GetCreatedLog().GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction()
				order = revertObservedTransactionOrder(ledger, tx.GetId())
				require.Len(t, order.GetTechnical().GetPreparationReadJournal().GetReads(), 1)

				index++
				result, err = machine.ApplyEntries(t.Context(), store, makeEntry(t, index, makeProposal(index, deleteLedgerOrder(ledger))))
				require.NoError(t, err)
				require.NoError(t, result.Results[0].Error)
				index++
			} else {
				order = createTransactionOrder(ledger, true, newPosting("world", "alice", "USD/2", 5))
				order.Technical = &raftcmdpb.OrderTechnical{Journal: &raftcmdpb.OperationJournal{Preparation: &raftcmdpb.PreparationReadJournal{
					Reads: [][]byte{make([]byte, 16)},
				}},
				}
			}

			const key = "prerequisite-journal-key"
			proposal := makeProposal(index, order)
			proposal.Idempotency = &commonpb.Idempotency{Key: key}
			before := machine.State.NextAuditSequenceID
			result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, index, proposal))
			require.NoError(t, err)
			require.ErrorContains(t, result.Results[0].Error, tc.wantError.Error())
			require.True(t, result.Results[0].AuditEntryWritten)
			require.Empty(t, result.Results[0].Logs)
			require.Equal(t, before+1, machine.State.NextAuditSequenceID)

			retry := makeProposal(index+1, order.CloneVT())
			retry.Idempotency = proposal.GetIdempotency()
			result, err = machine.ApplyEntries(t.Context(), store, makeEntry(t, index+1, retry))
			require.NoError(t, err)
			var replayed *domain.ReplayedFailure
			require.ErrorAs(t, result.Results[0].Error, &replayed)
			require.Equal(t, tc.wantError.Reason(), replayed.Reason())
			require.True(t, result.Results[0].Replayed)
			require.False(t, result.Results[0].AuditEntryWritten)
			require.Equal(t, before+1, machine.State.NextAuditSequenceID)
		})
	}
}

func TestFSMApplyRevertChecksPreparationWhenItNeedsTheTarget(t *testing.T) {
	t.Parallel()

	const ledger = "revert-preparation-precedence"
	machine, store, _ := newTestMachine(t)
	funding := createTransactionOrder(ledger, true, newPosting("world", "alice", "USD/2", 5))
	setup, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, 1, makeProposal(1, createLedgerOrder(ledger), funding)))
	require.NoError(t, err)
	require.NoError(t, setup.Results[0].Error)
	tx := setup.Results[0].Logs[1].GetCreatedLog().GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction()

	revert := revertObservedTransactionOrder(ledger, tx.GetId())
	marked := revert.CloneVT()
	marked.GetLedgerScoped().GetApply().SkippableReasons = []commonpb.ErrorReason{commonpb.ErrorReason_ERROR_REASON_TRANSACTION_ALREADY_REVERTED}
	marked.Technical.EnsureJournal().Preparation = &raftcmdpb.PreparationReadJournal{
		Outcome:       raftcmdpb.PreparationReadJournal_READ_LIMIT_EXCEEDED,
		LimitExceeded: &raftcmdpb.ExecutionPlanLimit{Size: 2, Limit: 1},
	}

	result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, 2, makeProposal(2, marked.CloneVT())))
	require.NoError(t, err)
	require.ErrorAs(t, result.Results[0].Error, new(*domain.ErrInvalidExecutionPlan))
	require.ErrorContains(t, result.Results[0].Error, "single observation verification requires a READY preparation journal")
	require.False(t, result.Results[0].AuditEntryWritten)

	prepared := makeProposal(3, revert)
	prepared.ExecutionPlan.Attributes = append(prepared.ExecutionPlan.Attributes, buildVolumePreloads([]*raftcmdpb.Order{funding})...)
	result, err = machine.ApplyEntries(t.Context(), store, makeEntry(t, 3, prepared))
	require.NoError(t, err)
	require.NoError(t, result.Results[0].Error)

	result, err = machine.ApplyEntries(t.Context(), store, makeEntry(t, 4, makeProposal(4, marked.CloneVT())))
	require.NoError(t, err)
	require.NoError(t, result.Results[0].Error)
	require.True(t, result.Results[0].AuditEntryWritten)
	require.Len(t, result.Results[0].Logs, 1)
	skipped := result.Results[0].Logs[0].GetCreatedLog().GetPayload().GetApply().GetLog().GetData().GetOrderSkipped()
	require.Equal(t, commonpb.ErrorReason_ERROR_REASON_TRANSACTION_ALREADY_REVERTED, skipped.GetReason())
}

func TestFSMApplyExplicitPostingsCheckPreparationAfterReference(t *testing.T) {
	t.Parallel()

	const ledger = "postings-preparation-precedence"
	const reference = "ref"
	machine, store, _ := newTestMachine(t)
	setup, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, 1, makeProposal(1, createLedgerOrder(ledger))))
	require.NoError(t, err)
	require.NoError(t, setup.Results[0].Error)

	postings := createTransactionOrder(ledger, true, newPosting("world", "alice", "USD/2", 5))
	postings.GetLedgerScoped().GetApply().GetCreateTransaction().Reference = reference
	marked := postings.CloneVT()
	marked.GetLedgerScoped().GetApply().SkippableReasons = []commonpb.ErrorReason{commonpb.ErrorReason_ERROR_REASON_TRANSACTION_REFERENCE_CONFLICT}
	marked.Technical = &raftcmdpb.OrderTechnical{Journal: &raftcmdpb.OperationJournal{Preparation: &raftcmdpb.PreparationReadJournal{
		Outcome:       raftcmdpb.PreparationReadJournal_READ_LIMIT_EXCEEDED,
		LimitExceeded: &raftcmdpb.ExecutionPlanLimit{Size: 2, Limit: 1},
	}},
	}

	refKey := domain.TransactionReferenceKey{LedgerName: ledger, Reference: reference}
	refID, _ := attributes.MakeKey(refKey.Bytes())
	proposal := func(index uint64, order *raftcmdpb.Order) *raftcmdpb.Proposal {
		p := makeProposal(index, order)
		p.ExecutionPlan.Attributes = append(p.ExecutionPlan.Attributes, declareTestPlan(refID, dal.SubAttrReference))

		return p
	}

	result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, 2, proposal(2, marked.CloneVT())))
	require.NoError(t, err)
	require.ErrorAs(t, result.Results[0].Error, new(*domain.ErrInvalidExecutionPlan))
	require.ErrorContains(t, result.Results[0].Error, "unhandled preparation read limit")
	require.False(t, result.Results[0].AuditEntryWritten)

	result, err = machine.ApplyEntries(t.Context(), store, makeEntry(t, 3, proposal(3, postings)))
	require.NoError(t, err)
	require.NoError(t, result.Results[0].Error)

	result, err = machine.ApplyEntries(t.Context(), store, makeEntry(t, 4, proposal(4, marked.CloneVT())))
	require.NoError(t, err)
	require.NoError(t, result.Results[0].Error)
	require.True(t, result.Results[0].AuditEntryWritten)
	require.Len(t, result.Results[0].Logs, 1)
	skipped := result.Results[0].Logs[0].GetCreatedLog().GetPayload().GetApply().GetLog().GetData().GetOrderSkipped()
	require.Equal(t, commonpb.ErrorReason_ERROR_REASON_TRANSACTION_REFERENCE_CONFLICT, skipped.GetReason())
}

func TestFSMApplyAuditsRevertTargetCreatedInBatch(t *testing.T) {
	t.Parallel()

	machine, store, _ := newTestMachine(t)
	const ledger = "same-batch-revert"
	setup, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, 1, makeProposal(1, createLedgerOrder(ledger))))
	require.NoError(t, err)
	require.NoError(t, setup.Results[0].Error)
	before := machine.State.NextAuditSequenceID

	batch := func(id uint64) *raftcmdpb.Proposal {
		create := createTransactionOrder(ledger, false, newPosting("world", "alice", "USD/2", 5))
		proposal := makeProposal(id, create, revertTransactionOrder(ledger, 1))
		proposal.Idempotency = &commonpb.Idempotency{Key: "create-and-revert"}

		return proposal
	}
	malformed := batch(2)
	journal := malformed.GetBatch().GetOrders()[1].GetTechnical().GetPreparationReadJournal()
	require.Len(t, journal.GetReads(), 1)
	journal.Reads = append(journal.Reads, journal.GetReads()[0])
	refused, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, 2, malformed))
	require.NoError(t, err)
	var invalid *domain.ErrInvalidExecutionPlan
	require.ErrorAs(t, refused.Results[0].Error, &invalid)
	require.False(t, refused.Results[0].AuditEntryWritten)
	require.False(t, refused.Results[0].Replayed)
	require.Empty(t, refused.Results[0].Logs)
	require.Equal(t, before, machine.State.NextAuditSequenceID)

	result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, 3, batch(3)))
	require.NoError(t, err)
	var sameBatch *domain.ErrRevertTargetCreatedInBatch
	require.ErrorAs(t, result.Results[0].Error, &sameBatch)
	require.EqualValues(t, 1, sameBatch.TransactionID)
	require.Empty(t, result.Results[0].Logs)
	require.True(t, result.Results[0].AuditEntryWritten)
	require.Equal(t, before+1, machine.State.NextAuditSequenceID)

	replay, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, 4, batch(4)))
	require.NoError(t, err)
	var replayed *domain.ReplayedFailure
	require.ErrorAs(t, replay.Results[0].Error, &replayed)
	require.Equal(t, domain.ErrReasonRevertTargetCreatedInBatch, replayed.Reason())
	require.True(t, replay.Results[0].Replayed)
	require.False(t, replay.Results[0].AuditEntryWritten)
}
