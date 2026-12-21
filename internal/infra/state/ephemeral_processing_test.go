package state

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// Keep the real state adapter and log sink, without exposing a lifecycle
// callback. The processor must own the successful-order lifecycle step.
type ephemeralProcessingSink struct {
	processing.SignalSink
	processing.EphemeralState
}

func TestProcessingClosesEphemeralLifetimeBeforeNextOrder(t *testing.T) {
	t.Parallel()
	buffer, machine, _ := newTestBuffer(t)
	processor, err := processing.NewRequestProcessor(nil, 0)
	require.NoError(t, err)
	const ledger, address = "processing-lifetime", "ephemeral:one"
	fund := createTransactionOrder(ledger, true, newPosting("world", address, "USD", 10))
	fund.GetLedgerScoped().GetApply().GetCreateTransaction().AccountMetadata = map[string]*commonpb.MetadataMap{
		address: {Values: map[string]*commonpb.MetadataValue{"owner": commonpb.NewStringValue("alice")}},
	}
	proposal := makeProposal(1,
		createLedgerOrderWithAccountTypes(ledger, map[string]*commonpb.AccountType{
			"ephemeral": {Name: "ephemeral", Pattern: "ephemeral:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL},
		}),
		fund,
		createTransactionOrder(ledger, true, newPosting(address, "world", "USD", 10)),
		createTransactionOrder(ledger, true, newPosting("world", address, "USD", 3)),
	)
	sealProposal(proposal)
	result, processErr := processor.ProcessOrders(
		proposal.GetBatch().GetOrders(),
		NewScopeFactory(buffer, proposal.GetExecutionPlan(), machine.logger, machine.preloadMissCounter, 1),
		ephemeralProcessingSink{SignalSink: buffer, EphemeralState: buffer},
	)
	require.Nil(t, processErr)
	require.Equal(t, []string{address}, result.Logs[2].GetCreatedLog().GetPayload().GetApply().GetLog().GetPurgedAccounts())
	volume, err := buffer.Volumes().Get(domain.NewVolumeKey(ledger, address, "USD", ""))
	require.NoError(t, err)
	require.Equal(t, uint64(3), volume.GetInput().Mutate().ToBigInt().Uint64())
	require.Zero(t, volume.GetOutput().Mutate().ToBigInt().Sign())
	_, err = buffer.AccountMetadata().Get(domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: ledger, Account: address}, Key: "owner"})
	require.ErrorIs(t, err, domain.ErrNotFound)
}
