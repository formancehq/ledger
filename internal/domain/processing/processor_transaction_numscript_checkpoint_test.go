package processing

import (
	"context"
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

type redirectedDiscoveryResult struct {
	*numscript.DiscoveryResult

	InputsHash []byte
}

func discoverRedirected(t *testing.T, account string) *redirectedDiscoveryResult {
	t.Helper()
	discovered, err := numscript.DiscoverNumscriptDependencies(
		numscript.NewNumscriptCache(16), redirectedScript, nil, "test", redirectedSource{account}, false,
	)
	require.NoError(t, err)

	cache := numscript.NewNumscriptCache(16)
	parsed, parseErr := cache.GetOrParse(redirectedScript)
	require.NoError(t, parseErr)
	recording := numscript.NewRecordingStore(numscript.NewStore(redirectedSource{account}, false), false)
	_, resolveErr := numscript.SafeResolveDependencies(parsed, context.Background(), nil, recording)
	require.NoError(t, resolveErr)

	return &redirectedDiscoveryResult{
		DiscoveryResult: discovered,
		InputsHash:      recording.Hash(),
	}
}

func TestNumscriptCheckpoint_MetadataRedirectStopsBeforeUndeclaredBalance(t *testing.T) {
	t.Parallel()
	first := discoverRedirected(t, "treasury")
	require.NotEmpty(t, first.Checkpoints)
	ctrl := gomock.NewController(t)
	store := NewMockScope(ctrl)
	metadata, _ := stubsFor(store).accountMetadataStubFor(store)
	metadata.onGet(func(domain.MetadataKey) (commonpb.MetadataValueReader, error) {
		return commonpb.NewStringValue("reserve").AsReader(), nil
	})
	volumes := setupVolumesStub(store)
	volumes.onGet(func(domain.VolumeKey) (raftcmdpb.VolumePairReader, error) {
		t.Fatal("changed metadata must stop resolution before a balance read")

		return nil, nil
	})
	producer := newNumscriptProducer()
	producer.inputCheckpoints = first.Checkpoints
	_, err := producer.produceExecution(store, "test", false, &commonpb.Script{Plain: redirectedScript})
	require.ErrorIs(t, err, domain.ErrStaleInputsResolution)
}

func TestNumscriptCheckpoint_MatchingPrefixKeepsCoverageMissFatal(t *testing.T) {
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
	producer.inputCheckpoints = first.Checkpoints
	_, err := producer.produceExecution(store, "test", false, &commonpb.Script{Plain: redirectedScript})
	require.NotErrorIs(t, err, domain.ErrStaleInputsResolution)
	var describable domain.UncommittedFailure
	require.ErrorAs(t, err, &describable)
	require.Equal(t, domain.ErrReasonCoverageMiss, describable.Reason())
}
