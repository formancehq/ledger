package processing

import (
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing/numscript"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

const redirectedScript = `
vars {
  account $src = meta(@config, "payout_account")
  monetary $amt = balance($src, USD/2)
}
send $amt (source = $src destination = @merchant)
`

type redirectedSource struct{ account string }

func (s redirectedSource) Balance(_, _, _ string) (*big.Int, error) {
	return big.NewInt(1000), nil
}

func (s redirectedSource) Metadata(account, key string) (string, bool, error) {
	if account == "config" && key == "payout_account" {
		return s.account, true, nil
	}

	return "", false, nil
}

func discoverRedirected(t *testing.T, account string) *numscript.DiscoveryResult {
	t.Helper()
	discovered, err := numscript.DiscoverNumscriptDependencies(
		numscript.NewNumscriptCache(16), redirectedScript, nil, "test", redirectedSource{account}, false,
	)
	require.NoError(t, err)

	return discovered
}

func TestNumscriptObservation_MetadataRedirectRetriesAndReadmits(t *testing.T) {
	t.Parallel()
	first := discoverRedirected(t, "treasury")
	require.NotEmpty(t, first.Observations)
	require.Contains(t, first.ReadVolumes, domain.NewVolumeKey("test", "treasury", "USD/2", ""))

	ctrl := gomock.NewController(t)
	store := NewMockScope(ctrl)
	metadata, _ := stubsFor(store).accountMetadataStubFor(store)
	metadata.onGet(func(k domain.MetadataKey) (commonpb.MetadataValueReader, error) {
		require.Equal(t, "config", k.Account)

		return commonpb.NewStringValue("reserve").AsReader(), nil
	})
	volumes := setupVolumesStub(store)
	volumes.onGet(func(k domain.VolumeKey) (raftcmdpb.VolumePairReader, error) {
		if k == domain.NewVolumeKey("test", "treasury", "USD/2", "") {
			return (&raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(1000), Output: commonpb.NewUint256FromUint64(0)}).AsReader(), nil
		}
		require.Equal(t, domain.NewVolumeKey("test", "reserve", "USD/2", ""), k)

		return nil, coverageMissDescribable{}
	})
	setupLedgersStub(store).expectGet(domain.LedgerKey{Name: "test"}, (&commonpb.LedgerInfo{}).AsReader(), nil)
	setupBoundariesStub(store).expectGet(domain.LedgerKey{Name: "test"}, (&raftcmdpb.LedgerBoundaries{}).AsReader(), nil)
	processor, err := NewRequestProcessor(nil, 16)
	require.NoError(t, err)
	order := &raftcmdpb.Order{
		Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger: "test", Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
				Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{CreateTransaction: &raftcmdpb.CreateTransactionOrder{
					Script: &commonpb.Script{Plain: redirectedScript},
				}},
			}},
		}},
		Technical: &raftcmdpb.OrderTechnical{InputsResolutionHash: first.InputsHash, InputObservations: first.Observations},
	}
	_, err = processor.ProcessOrder(order, store)
	require.ErrorIs(t, err, domain.ErrStaleInputsResolution)

	second := discoverRedirected(t, "reserve")
	require.Contains(t, second.ReadVolumes, domain.NewVolumeKey("test", "reserve", "USD/2", ""))
	require.NotEqual(t, first.InputsHash, second.InputsHash)
}

func TestNumscriptObservation_UnchangedInputKeepsCoverageMissFatal(t *testing.T) {
	t.Parallel()
	first := discoverRedirected(t, "treasury")
	ctrl := gomock.NewController(t)
	store := NewMockScope(ctrl)
	metadata, _ := stubsFor(store).accountMetadataStubFor(store)
	metadata.onGet(func(domain.MetadataKey) (commonpb.MetadataValueReader, error) {
		return commonpb.NewStringValue("treasury").AsReader(), nil
	})
	volumes := setupVolumesStub(store)
	reads := 0
	volumes.onGet(func(domain.VolumeKey) (raftcmdpb.VolumePairReader, error) {
		reads++
		if reads == 1 {
			return (&raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(1000), Output: commonpb.NewUint256FromUint64(0)}).AsReader(), nil
		}

		return nil, coverageMissDescribable{}
	})

	producer := newNumscriptProducer()
	producer.inputsResolutionHash = first.InputsHash
	producer.inputObservations = first.Observations
	_, err := producer.produceExecution(store, "test", false, &commonpb.Script{Plain: redirectedScript})
	require.Equal(t, 2, reads, "the observation must succeed before re-resolution reaches the coverage miss")
	require.NotErrorIs(t, err, domain.ErrStaleInputsResolution)
	var describable domain.UncommittedFailure
	require.ErrorAs(t, err, &describable)
	require.Equal(t, domain.ErrReasonCoverageMiss, describable.Reason())
}
