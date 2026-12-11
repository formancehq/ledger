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
	"github.com/formancehq/ledger/v3/internal/storage/dal"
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

func discoverRedirected(t *testing.T, account string) [][]byte {
	t.Helper()
	var journal domain.PreparationReadJournal
	_, err := numscript.PrepareNumscriptDependencies(
		numscript.NewNumscriptCache(16), redirectedScript, nil, "test", redirectedSource{account}, false, &journal,
	)
	require.NoError(t, err)

	return journal.Reads()
}

func TestNumscriptJournal_MetadataRedirectStopsBeforeUndeclaredBalance(t *testing.T) {
	t.Parallel()
	first := discoverRedirected(t, "treasury")
	require.NotEmpty(t, first)
	ctrl := gomock.NewController(t)
	store := NewMockScope(ctrl)
	metadata, _ := stubsFor(store).accountMetadataStubFor(store)
	metadata.onGet(func(domain.MetadataKey) (commonpb.MetadataValueReader, error) {
		return commonpb.NewStringValue("reserve").AsReader(), nil
	})
	store.EXPECT().IsCovered(dal.SubAttrVolume, domain.NewVolumeKey("test", "reserve", "USD/2", "")).Return(false)
	volumes := setupVolumesStub(store)
	volumes.onGet(func(domain.VolumeKey) (raftcmdpb.VolumePairReader, error) {
		t.Fatal("changed metadata must stop resolution before a balance read")

		return nil, nil
	})
	producer := newNumscriptProducer()
	producer.preparation = orderPreparation{
		outcome: raftcmdpb.PreparationReadJournal_EXECUTION_READY,
		reads:   domain.VerifyPreparationReadsStrictly(first),
	}
	_, err := producer.produceExecution(store, "test", false, &commonpb.Script{Plain: redirectedScript})
	require.ErrorIs(t, err, domain.ErrStaleInputsResolution)
}

func TestNumscriptJournal_MatchingPrefixKeepsCoverageMissFatal(t *testing.T) {
	t.Parallel()
	first := discoverRedirected(t, "treasury")
	ctrl := gomock.NewController(t)
	store := NewMockScope(ctrl)
	metadata, _ := stubsFor(store).accountMetadataStubFor(store)
	metadata.onGet(func(domain.MetadataKey) (commonpb.MetadataValueReader, error) {
		return commonpb.NewStringValue("treasury").AsReader(), nil
	})
	volumes := setupVolumesStub(store)
	volumes.onGet(func(domain.VolumeKey) (raftcmdpb.VolumePairReader, error) {
		return nil, coverageMissDescribable{}
	})
	producer := newNumscriptProducer()
	producer.preparation = orderPreparation{
		outcome: raftcmdpb.PreparationReadJournal_EXECUTION_READY,
		reads:   domain.VerifyPreparationReadsStrictly(first),
	}
	_, err := producer.produceExecution(store, "test", false, &commonpb.Script{Plain: redirectedScript})
	require.NotErrorIs(t, err, domain.ErrStaleInputsResolution)
	var describable domain.UncommittedFailure
	require.ErrorAs(t, err, &describable)
	require.Equal(t, domain.ErrReasonCoverageMiss, describable.Reason())
}
