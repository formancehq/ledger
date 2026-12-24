package state

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func TestNumscriptMetadataFailureSameAuditOnReplicas(t *testing.T) {
	t.Parallel()
	const ledger = "metadata-order"
	order := createTransactionOrder(ledger, false)
	script := &commonpb.Script{
		Plain: `
			vars { string $poison }
			set_tx_meta("a", $poison)
			set_tx_meta("b", $poison)
			send [USD/2 100] (source = @world destination = @users:alice)
		`,
		Vars: map[string]string{"poison": "safe\x00poison"},
	}
	order.GetLedgerScoped().GetApply().GetCreateTransaction().Script = script
	order.Technical = &raftcmdpb.OrderTechnical{Journal: &raftcmdpb.OperationJournal{Preparation: &raftcmdpb.PreparationReadJournal{Outcome: raftcmdpb.PreparationReadJournal_READY}}}
	proposal := makeProposal(2, order)
	proposal.Idempotency = &commonpb.Idempotency{Key: "metadata-order-key"}
	// The script's destination volume is discovered by admission. Declare its
	// zero preload explicitly here because the state fixture builds plans only
	// from literal posting orders.
	posting := newPosting("world", "users:alice", "USD/2", 100)
	proposal.ExecutionPlan.Attributes = append(proposal.ExecutionPlan.Attributes,
		buildVolumePreloads([]*raftcmdpb.Order{createTransactionOrder(ledger, false, posting)})...)
	entry := makeEntry(t, 2, proposal)

	var firstAudit []byte
	var firstHash []byte
	for range 20 {
		machine, store, attrs := newTestMachine(t)
		ctx := context.Background()
		created, err := machine.ApplyEntries(ctx, store, makeEntry(t, 1, makeProposal(1, createLedgerOrder(ledger))))
		require.NoError(t, err)
		require.NoError(t, created.Results[0].Error)
		before := readBusinessProjections(t, store, attrs)

		result, err := machine.ApplyEntries(ctx, store, entry)
		require.NoError(t, err)
		var serializable domain.SerializableError
		require.ErrorAs(t, result.Results[0].Error, &serializable)
		require.Equal(t, "a", domain.FailureFactsOf(serializable).Facts["key"])
		require.Empty(t, result.Results[0].Logs)
		require.Equal(t, before, readBusinessProjections(t, store, attrs))
		audit := listAuditEntries(t, store, 0)
		require.Len(t, audit, 2)
		failure := audit[1].GetFailure()
		require.NotNil(t, failure)
		require.Equal(t, "a", failure.GetFacts()["key"])
		auditBytes, err := proto.MarshalOptions{Deterministic: true}.Marshal(audit[1])
		require.NoError(t, err)
		if firstAudit == nil {
			firstAudit = auditBytes
			firstHash = append([]byte(nil), machine.State.LastAuditHash...)
		} else {
			require.Equal(t, firstAudit, auditBytes)
			require.Equal(t, firstHash, machine.State.LastAuditHash)
		}
		replay := proto.Clone(proposal).(*raftcmdpb.Proposal)
		replay.Id = 3
		replay.Date = &commonpb.Timestamp{Data: 1700000003}
		replayed, err := machine.ApplyEntries(ctx, store, makeEntry(t, 3, replay))
		require.NoError(t, err)
		require.True(t, replayed.Results[0].Replayed)
		var initial domain.SerializableError
		var frozen domain.SerializableError
		require.ErrorAs(t, result.Results[0].Error, &initial)
		require.ErrorAs(t, replayed.Results[0].Error, &frozen)
		require.Equal(t, domain.FailureFactsOf(initial), domain.FailureFactsOf(frozen))
		require.Equal(t, firstHash, machine.State.LastAuditHash)
		require.Equal(t, before, readBusinessProjections(t, store, attrs))
	}
}
