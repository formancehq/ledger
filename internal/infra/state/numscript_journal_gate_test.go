package state

import (
	"bytes"
	"encoding/hex"
	"math/big"
	"slices"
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

const journalGateScript = `
vars {
  account $src = meta(@config, "payout_account")
  monetary $amt = balance($src, USD/2)
}
send $amt (source = $src destination = @merchant)
`

type journalGateSource struct{}

func (journalGateSource) Balance(_, _, _ string) (*big.Int, error)   { return big.NewInt(1000), nil }
func (journalGateSource) Metadata(_, _ string) (string, bool, error) { return "treasury", true, nil }

func TestPreparationExecutionJournal_MatchingCallHitsRealCoverageGate(t *testing.T) {
	t.Parallel()

	journal := &domain.PreparationReadJournal{}
	_, err := numscript.PrepareNumscriptDependencies(
		numscript.NewNumscriptCache(16), journalGateScript, nil, "test", journalGateSource{}, false, journal,
	)
	require.NoError(t, err)
	require.Len(t, journal.Reads(), 2)
	missing := domain.NewVolumeKey("test", "treasury", "USD/2", "")
	assertNumscriptReadHitsCoverageGate(t, journalGateScript, "treasury", "volumes", missing.Bytes(), &raftcmdpb.OrderTechnical{
		PreparationReadJournal: &raftcmdpb.PreparationReadJournal{
			Reads: journal.Reads(), Outcome: raftcmdpb.PreparationReadJournal_EXECUTION_READY,
		},
	})
}

func TestPreparationExecutionJournal_ExpectedUncoveredVolumeHitsGate(t *testing.T) {
	t.Parallel()

	const script = `
vars { account $dest = meta(@config, "payout_account") }
send [USD/2 1] (source = @world destination = @first)
send [USD/2 1] (source = @world destination = $dest)
`
	journal := &domain.PreparationReadJournal{}
	_, err := numscript.PrepareNumscriptDependencies(
		numscript.NewNumscriptCache(16), script, nil, "test", journalGateSource{}, false, journal,
	)
	require.NoError(t, err)
	missing := domain.NewVolumeKey("test", "first", "USD/2", "")
	for _, currentDestination := range []string{"treasury", "reserve"} {
		t.Run(currentDestination, func(t *testing.T) {
			t.Parallel()
			assertNumscriptReadHitsCoverageGate(t, script, currentDestination, "volumes", missing.Bytes(), &raftcmdpb.OrderTechnical{
				PreparationReadJournal: &raftcmdpb.PreparationReadJournal{
					Reads: journal.Reads(), Outcome: raftcmdpb.PreparationReadJournal_EXECUTION_READY,
					ExpectedOutputs: [][]byte{domain.PreparationOutputFingerprint(dal.SubAttrVolume, missing)},
				},
			})
		})
	}
}

func TestPreparationExecutionJournal_ExpectedUncoveredMetadataHitsGate(t *testing.T) {
	t.Parallel()

	const script = `
vars { account $dest = meta(@config, "payout_account") }
send [USD/2 1] (source = @world destination = @bank)
set_account_meta(@first, "note", "first")
set_account_meta($dest, "note", "second")
`
	journal := &domain.PreparationReadJournal{}
	_, err := numscript.PrepareNumscriptDependencies(
		numscript.NewNumscriptCache(16), script, nil, "test", journalGateSource{}, false, journal,
	)
	require.NoError(t, err)
	missing := domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: "test", Account: "first"}, Key: "note"}
	outputs := [][]byte{
		domain.PreparationOutputFingerprint(dal.SubAttrVolume, domain.NewVolumeKey("test", "world", "USD/2", "")),
		domain.PreparationOutputFingerprint(dal.SubAttrVolume, domain.NewVolumeKey("test", "bank", "USD/2", "")),
		domain.PreparationOutputFingerprint(dal.SubAttrMetadata, missing),
	}
	slices.SortFunc(outputs, bytes.Compare)
	for _, currentDestination := range []string{"treasury", "reserve"} {
		t.Run(currentDestination, func(t *testing.T) {
			t.Parallel()
			assertNumscriptReadHitsCoverageGate(t, script, currentDestination, "account_metadata", missing.Bytes(), &raftcmdpb.OrderTechnical{
				PreparationReadJournal: &raftcmdpb.PreparationReadJournal{
					Reads: journal.Reads(), Outcome: raftcmdpb.PreparationReadJournal_EXECUTION_READY, ExpectedOutputs: outputs,
				},
			})
		})
	}
}

func assertNumscriptReadHitsCoverageGate(
	t *testing.T, script, currentMeta, missedAttribute string, missedKey []byte, technical *raftcmdpb.OrderTechnical,
) {
	t.Helper()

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
		{domain.NewVolumeKey("test", "world", "USD/2", "").Bytes(), dal.SubAttrVolume},
		{domain.NewVolumeKey("test", "bank", "USD/2", "").Bytes(), dal.SubAttrVolume},
		{(domain.AccountKey{LedgerName: "test", Account: "world"}).Bytes(), dal.SubAttrAccountIncarnation},
		{(domain.AccountKey{LedgerName: "test", Account: "bank"}).Bytes(), dal.SubAttrAccountIncarnation},
		{(domain.AccountKey{LedgerName: "test", Account: "config"}).Bytes(), dal.SubAttrAccountIncarnation},
		{(domain.AccountKey{LedgerName: "test", Account: "treasury"}).Bytes(), dal.SubAttrAccountIncarnation},
	}
	executionPlan := &raftcmdpb.ExecutionPlan{}
	for _, declaration := range declarations {
		id, _ := attributes.MakeKey(declaration.key)
		executionPlan.Attributes = append(executionPlan.Attributes, declareTestPlan(id, declaration.kind))
	}
	bits := []byte{0xff, 0x01}
	factory := NewScopeFactory(machine.writeSet, executionPlan, machine.logger, machine.preloadMissCounter, 42)
	scope, err := factory.NewScope(bits)
	require.NoError(t, err)
	scope.Ledgers().Put(ledgerKey, &commonpb.LedgerInfo{Id: 1, Name: "test"})
	scope.Boundaries().Put(boundaryKey, &raftcmdpb.LedgerBoundaries{})
	scope.AccountMetadata().Put(metadataKey, commonpb.NewStringValue(currentMeta))

	processor, err := processing.NewRequestProcessor(nil, 16)
	require.NoError(t, err)
	order := &raftcmdpb.Order{
		Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger: "test", Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
				Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{CreateTransaction: &raftcmdpb.CreateTransactionOrder{
					Script: &commonpb.Script{Plain: script},
				}},
			}},
		}},
		Technical: technical,
	}
	order.Technical.CoverageBits = bits
	_, err = processor.ProcessOrders([]*raftcmdpb.Order{order}, factory, machine.writeSet, nil)
	var miss *ErrCoverageMiss
	require.ErrorAs(t, err, &miss)
	require.Equal(t, missedAttribute, miss.Attribute)
	require.Equal(t, hex.EncodeToString(missedKey), miss.CanonicalHex)
	require.Equal(t, domain.ErrReasonCoverageMiss, miss.Reason())
	require.NotErrorIs(t, err, domain.ErrStaleInputsResolution)
}
