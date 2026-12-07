package commonpb

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestClusterPolicyTechnicalConfigRoundTrip(t *testing.T) {
	t.Parallel()
	bloom := func(n uint64) *BloomTypeConfig { return &BloomTypeConfig{ExpectedKeys: n, FpRate: 0.01} }
	legacy := &ClusterConfig{
		RotationThreshold: 100,
		BloomVolumes:      bloom(1), BloomMetadata: bloom(2), BloomReferences: bloom(3),
		BloomLedgers: bloom(4), BloomBoundaries: bloom(5), BloomTransactions: bloom(6),
		BloomSinkConfigs: bloom(7), BloomNumscriptVersions: bloom(8), BloomNumscriptContents: bloom(9),
		HashAlgorithm:       HashAlgorithm_HASH_ALGORITHM_XXH3,
		BloomLedgerMetadata: bloom(10), BloomPreparedQueries: bloom(11), BloomIndexes: bloom(12),
	}
	policy := &ClusterPolicy{Revision: 2}
	require.Nil(t, policy.TechnicalConfig())
	policy.SetTechnicalConfig(legacy)
	require.True(t, policy.GetTechnicalConfigPresent())
	require.True(t, legacy.EqualVT(policy.TechnicalConfig()))
	legacy.BloomVolumes.ExpectedKeys = 999
	require.Equal(t, uint64(1), policy.GetBloomVolumes().GetExpectedKeys(), "policy must not alias legacy input")
	policy.SetTechnicalConfig(nil)
	require.Nil(t, policy.TechnicalConfig())
	require.Zero(t, policy.GetRotationThreshold())
	require.Nil(t, policy.GetBloomVolumes())
}
