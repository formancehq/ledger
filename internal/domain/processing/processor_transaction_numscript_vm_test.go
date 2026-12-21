package processing

import (
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing/numscript"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

const vmScript = `vars {
  monetary $amt
}

send $amt (
  source = @wallet
  destination = @out
)

set_tx_meta("kind", "vm-test")`

var vmScriptVars = map[string]string{"amt": "USD/2 100"}

func vmTestScope(t *testing.T) *MockScope {
	t.Helper()

	ctrl := gomock.NewController(t)
	mockStore := NewMockScope(ctrl)
	volumes := setupVolumesStub(mockStore)
	walletVol := &raftcmdpb.VolumePair{
		Input:  commonpb.NewUint256FromUint64(1000),
		Output: commonpb.NewUint256FromUint64(0),
	}
	volumes.expectGet(domain.NewVolumeKey("test", "wallet", "USD/2", ""), walletVol.AsReader(), nil)

	return mockStore
}

func produceTextScript(t *testing.T, cache *numscript.NumscriptCache, vars map[string]string) (*produceResult, domain.Describable) {
	t.Helper()
	producer := &numscriptPostingProducer{
		cache:      cache,
		ledgerName: "test",
	}

	return producer.produceExecution(vmTestScope(t), "test", false, &commonpb.Script{Plain: vmScript, Vars: vars})
}

func TestProduce_TextScriptColdAndWarmAgree(t *testing.T) {
	t.Parallel()
	cache := numscript.NewNumscriptCache(16)
	cold, err := produceTextScript(t, cache, vmScriptVars)
	require.Nil(t, err)
	warm, err := produceTextScript(t, cache, vmScriptVars)
	require.Nil(t, err)
	require.Equal(t, cold, warm)
	require.Len(t, warm.Postings, 1)
	require.Equal(t, "wallet", warm.Postings[0].GetSource())
	require.Equal(t, "out", warm.Postings[0].GetDestination())
	require.Equal(t, "USD/2", warm.Postings[0].GetAsset())
	require.Equal(t, uint64(100), warm.Postings[0].GetAmount().ToBigInt().Uint64())
	require.Equal(t, "vm-test", commonpb.MetadataValueToString(warm.TransactionMetadata["kind"]))
}

func TestProduce_TextScriptUsesEachOrdersVars(t *testing.T) {
	t.Parallel()
	cache := numscript.NewNumscriptCache(16)
	_, err := produceTextScript(t, cache, vmScriptVars)
	require.Nil(t, err)
	result, err := produceTextScript(t, cache, map[string]string{"amt": "USD/2 200"})
	require.Nil(t, err)
	require.Equal(t, uint64(200), result.Postings[0].GetAmount().ToBigInt().Uint64())
}

func TestProduce_VMMissingFundsIsInsufficientFunds(t *testing.T) {
	t.Parallel()
	_, err := produceTextScript(t, numscript.NewNumscriptCache(16), map[string]string{"amt": "USD/2 5000"})
	require.NotNil(t, err)
	var insufficientFunds *domain.ErrInsufficientFunds
	require.ErrorAs(t, err, &insufficientFunds)
	require.Equal(t, "USD/2", insufficientFunds.Asset)
}

// TestProduce_ForcedPostingWiderThan256BitsIsExecutionError: under force every
// balance() reads 2^256, so sending it produces a posting no uint256 volume can
// hold. The script caused it, so it is a client error, not NUMSCRIPT_RUNTIME.
func TestProduce_ForcedPostingWiderThan256BitsIsExecutionError(t *testing.T) {
	t.Parallel()

	const script = `vars {
  monetary $all = balance(@wallet, USD/2)
}

send $all (
  source = @wallet
  destination = @out
)`

	producer := &numscriptPostingProducer{
		cache:      numscript.NewNumscriptCache(16),
		ledgerName: "test",
	}

	_, err := producer.produceExecution(vmTestScope(t), "test",
		true,
		&commonpb.Script{Plain: script})
	require.NotNil(t, err)

	var execErr *domain.ErrNumscriptExecution
	require.ErrorAs(t, err, &execErr)
	require.Contains(t, execErr.Detail, "exceeds 256 bits")
	require.Equal(t, domain.KindPrecondition, err.Kind())
}

func TestProduce_NumscriptPostingAppliesBeforeConvertingNext(t *testing.T) {
	t.Parallel()

	const script = `vars { monetary $too_large = balance(@wallet, USD/2) }
send [USD/2 1] (source = @world destination = @first)
send $too_large (source = @world destination = @second)`

	store := NewMockScope(gomock.NewController(t))
	maximum := &commonpb.Uint256{V0: math.MaxUint64, V1: math.MaxUint64, V2: math.MaxUint64, V3: math.MaxUint64}
	setupVolumesStub(store).expectGet(domain.NewVolumeKey("test", "world", "USD/2", ""), (&raftcmdpb.VolumePair{
		Input:  commonpb.NewUint256FromUint64(0),
		Output: maximum,
	}).AsReader(), nil)

	producer := &numscriptPostingProducer{cache: numscript.NewNumscriptCache(16), ledgerName: "test"}
	_, err := producer.produceExecution(store, "test", true, &commonpb.Script{Plain: script})

	var overflow *domain.ErrVolumeOverflow
	require.ErrorAs(t, err, &overflow)
	require.Equal(t, "world", overflow.Account)
	require.Equal(t, "output", overflow.Side)
}

func TestProduce_NumscriptPostingCoverageBeforeLaterConversion(t *testing.T) {
	t.Parallel()

	const script = `vars { monetary $too_large = balance(@wallet, USD/2) }
send [USD/2 1] (source = @world destination = @first)
send $too_large (source = @world destination = @second)`

	for _, covered := range []bool{false, true} {
		t.Run(fmt.Sprintf("covered=%t", covered), func(t *testing.T) {
			t.Parallel()

			store := NewMockScope(gomock.NewController(t))
			volumes := setupVolumesStub(store)
			if covered {
				zero := (&raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(0), Output: commonpb.NewUint256FromUint64(0)}).AsReader()
				debit := domain.NewVolumeKey("test", "world", "USD/2", "")
				credit := domain.NewVolumeKey("test", "first", "USD/2", "")
				volumes.expectGet(debit, zero, nil)
				volumes.expectGet(credit, zero, nil)
				volumes.expectPut(t, debit, nil)
				volumes.expectPut(t, credit, nil)
			} else {
				volumes.expectGet(domain.NewVolumeKey("test", "world", "USD/2", ""), nil, coverageMissDescribable{})
			}

			producer := newNumscriptProducer()
			_, err := producer.produceExecution(store, "test", true, &commonpb.Script{Plain: script})
			if covered {
				var conversion *domain.ErrNumscriptExecution
				require.ErrorAs(t, err, &conversion)
				require.Contains(t, conversion.Detail, "posting 1")
			} else {
				var failure domain.UncommittedFailure
				require.ErrorAs(t, err, &failure)
				require.Equal(t, domain.ErrReasonCoverageMiss, failure.Reason())
			}
		})
	}
}
