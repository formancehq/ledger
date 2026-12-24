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
	failure := executeJournalGateScript(t, journalGateScript, "treasury", journal.Reads())
	assertNumscriptCoverageMiss(t, failure, "volumes", missing.Bytes())
}

func TestPreparationExecutionJournal_UncoveredPostingUsesInputChange(t *testing.T) {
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
	assertNumscriptOutputCoverage(t, script, journal.Reads(), "volumes", missing.Bytes())
}

func TestPreparationExecutionJournal_UncoveredMetadataUsesInputChange(t *testing.T) {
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
	assertNumscriptOutputCoverage(t, script, journal.Reads(), "account_metadata", missing.Bytes())
}

type redirectedJournalGateSource struct{ journalGateSource }

func (redirectedJournalGateSource) Metadata(_, _ string) (string, bool, error) {
	return "reserve", true, nil
}

func assertNumscriptOutputCoverage(t *testing.T, script string, reads [][]byte, missingAttribute string, missingKey []byte) {
	t.Helper()

	failure := executeJournalGateScript(t, script, "treasury", reads)
	assertNumscriptCoverageMiss(t, failure, missingAttribute, missingKey)

	failure = executeJournalGateScript(t, script, "reserve", reads)
	require.ErrorIs(t, failure, domain.ErrStaleInputsResolution)

	// If coverage is still incomplete after observing the new input, the
	// same omitted output reaches the gate rather than requesting another retry.
	var retry domain.PreparationReadJournal
	_, err := numscript.PrepareNumscriptDependencies(
		numscript.NewNumscriptCache(16), script, nil, "test", redirectedJournalGateSource{}, false, &retry,
	)
	require.NoError(t, err)
	failure = executeJournalGateScript(t, script, "reserve", retry.Reads())
	assertNumscriptCoverageMiss(t, failure, missingAttribute, missingKey)
}

func executeJournalGateScript(t *testing.T, script, currentMeta string, reads [][]byte) domain.Describable {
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
	scope, err := factory.NewScope(&raftcmdpb.OperationJournal{AdditionalAccesses: bits})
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
		Technical: &raftcmdpb.OrderTechnical{Journal: &raftcmdpb.OperationJournal{AdditionalAccesses: bits, Preparation: &raftcmdpb.PreparationReadJournal{
			Reads: reads, Outcome: raftcmdpb.PreparationReadJournal_READY,
		}},
		},
	}
	_, failure := processor.ProcessOrders([]*raftcmdpb.Order{order}, factory, machine.writeSet)

	return failure
}

func assertNumscriptCoverageMiss(t *testing.T, failure domain.Describable, missedAttribute string, missedKey []byte) {
	t.Helper()

	var miss *ErrCoverageMiss
	require.ErrorAs(t, failure, &miss)
	require.Equal(t, missedAttribute, miss.Attribute)
	require.Equal(t, hex.EncodeToString(missedKey), miss.CanonicalHex)
	require.Equal(t, domain.ErrReasonCoverageMiss, miss.Reason())
	require.NotErrorIs(t, failure, domain.ErrStaleInputsResolution)
}
