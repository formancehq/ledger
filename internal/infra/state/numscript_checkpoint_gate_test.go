package state

import (
	"encoding/hex"
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/domain/processing/numscript"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

const checkpointGateScript = `
vars {
  account $src = meta(@config, "payout_account")
  monetary $amt = balance($src, USD/2)
}
send $amt (source = $src destination = @merchant)
`

type checkpointGateSource struct{}

func (checkpointGateSource) Balance(_, _, _ string) (*big.Int, error)   { return big.NewInt(1000), nil }
func (checkpointGateSource) Metadata(_, _ string) (string, bool, error) { return "treasury", true, nil }

func TestNumscriptCheckpoint_MatchingPrefixHitsRealCoverageGate(t *testing.T) {
	t.Parallel()

	discovered, err := numscript.DiscoverNumscriptDependencies(
		numscript.NewNumscriptCache(16), checkpointGateScript, nil, "test", checkpointGateSource{}, false,
	)
	require.NoError(t, err)
	require.NotEmpty(t, discovered.Checkpoints)

	machine, _, _ := newTestMachine(t)
	machine.writeSet.Reset(&commonpb.Timestamp{Data: 1})
	ledgerKey := domain.LedgerKey{Name: "test"}
	metadataKey := domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: "test", Account: "config"}, Key: "payout_account"}
	boundaryKey := domain.LedgerKey{Name: "test"}
	declarations := []struct {
		key  []byte
		kind byte
	}{
		{ledgerKey.Bytes(), dal.SubAttrLedger},
		{boundaryKey.Bytes(), dal.SubAttrBoundary},
		{metadataKey.Bytes(), dal.SubAttrMetadata},
	}
	executionPlan := &raftcmdpb.ExecutionPlan{}
	for _, declaration := range declarations {
		id, _ := attributes.MakeKey(declaration.key)
		executionPlan.Attributes = append(executionPlan.Attributes, declareTestPlan(id, declaration.kind))
	}
	for _, account := range []string{"config", "treasury"} {
		accountID, _ := attributes.MakeKey((domain.AccountKey{LedgerName: "test", Account: account}).Bytes())
		executionPlan.Attributes = append(executionPlan.Attributes, declareTestPlan(accountID, dal.SubAttrAccountIncarnation))
	}
	bits := []byte{0b11111}
	scope, err := NewScopeFactory(machine.writeSet, executionPlan, machine.logger, machine.preloadMissCounter, 42).NewScope(bits)
	require.NoError(t, err)
	scope.Ledgers().Put(ledgerKey, &commonpb.LedgerInfo{Id: 1, Name: "test"})
	scope.Boundaries().Put(boundaryKey, &raftcmdpb.LedgerBoundaries{})
	scope.AccountMetadata().Put(metadataKey, commonpb.NewStringValue("treasury"))

	processor, err := processing.NewRequestProcessor(nil, 16)
	require.NoError(t, err)
	order := &raftcmdpb.Order{
		Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger: "test", Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
				Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{CreateTransaction: &raftcmdpb.CreateTransactionOrder{
					Script: &commonpb.Script{Plain: checkpointGateScript},
				}},
			}},
		}},
		Technical: &raftcmdpb.OrderTechnical{InputCheckpoints: discovered.Checkpoints},
	}
	_, err = processor.ProcessOrder(order, scope)
	var miss *ErrCoverageMiss
	require.ErrorAs(t, err, &miss)
	require.Equal(t, "volumes", miss.Attribute)
	require.Equal(t, hex.EncodeToString(domain.NewVolumeKey("test", "treasury", "USD/2", "").Bytes()), miss.CanonicalHex)
	require.Equal(t, domain.ErrReasonCoverageMiss, miss.Reason())
	require.NotErrorIs(t, err, domain.ErrStaleInputsResolution)
}
