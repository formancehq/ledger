//go:build integration

package controller

import (
	"testing"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

// TestClusterPolicyRevisionAdmission covers the transition rules on
// ClusterSpec: the leader ignores a cluster-policy change whose revision does
// not exceed the applied one, so the API server must refuse it up front.
func TestClusterPolicyRevisionAdmission(t *testing.T) {
	t.Parallel()

	const bumpMessage = "requires increasing clusterPolicyRevision"
	const decreaseMessage = "clusterPolicyRevision must not decrease"

	for _, tc := range []struct {
		name    string
		initial func(*ledgerv1alpha1.ClusterSpec)
		mutate  func(*ledgerv1alpha1.ClusterSpec)
		reject  string // expected message fragment; empty means the update is accepted
	}{
		{
			name:   "ttl change without bump",
			mutate: func(s *ledgerv1alpha1.ClusterSpec) { s.IdempotencyTTL = "48h" },
			reject: bumpMessage,
		},
		{
			name: "ttl change with bump from default revision",
			mutate: func(s *ledgerv1alpha1.ClusterSpec) {
				s.IdempotencyTTL = "48h"
				s.ClusterPolicyRevision = ptr.To[int64](2)
			},
		},
		{
			name: "ttl change with same explicit revision",
			initial: func(s *ledgerv1alpha1.ClusterSpec) {
				s.IdempotencyTTL = "24h"
				s.ClusterPolicyRevision = ptr.To[int64](3)
			},
			mutate: func(s *ledgerv1alpha1.ClusterSpec) { s.IdempotencyTTL = "0" },
			reject: bumpMessage,
		},
		{
			name:    "ttl removed without bump",
			initial: func(s *ledgerv1alpha1.ClusterSpec) { s.IdempotencyTTL = "1h" },
			mutate:  func(s *ledgerv1alpha1.ClusterSpec) { s.IdempotencyTTL = "" },
			reject:  bumpMessage,
		},
		{
			name:   "metadata limit change without bump",
			mutate: func(s *ledgerv1alpha1.ClusterSpec) { s.MetadataMaxEntries = ptr.To[int64](64) },
			reject: bumpMessage,
		},
		{
			name:   "hash algorithm change without bump",
			mutate: func(s *ledgerv1alpha1.ClusterSpec) { s.HashAlgorithm = "xxh3" },
			reject: "requires increasing clusterPolicyRevision",
		},
		{
			name: "bloom change without bump",
			mutate: func(s *ledgerv1alpha1.ClusterSpec) {
				s.Bloom = &ledgerv1alpha1.BloomConfig{Volumes: &ledgerv1alpha1.BloomFilterConfig{ExpectedKeys: ptr.To[int64](100)}}
			},
			reject: "requires increasing clusterPolicyRevision",
		},
		{
			name: "bloom opt-in without bump",
			mutate: func(s *ledgerv1alpha1.ClusterSpec) {
				s.Experimental = []ledgerv1alpha1.ExperimentalFeature{ledgerv1alpha1.ExperimentalBloom}
			},
			reject: "adding or removing bloom in experimental requires increasing clusterPolicyRevision",
		},
		{
			name: "bloom opt-in with bump",
			mutate: func(s *ledgerv1alpha1.ClusterSpec) {
				s.Experimental = []ledgerv1alpha1.ExperimentalFeature{ledgerv1alpha1.ExperimentalBloom}
				s.ClusterPolicyRevision = ptr.To[int64](2)
			},
		},
		{
			name: "bloom opt-out without bump",
			initial: func(s *ledgerv1alpha1.ClusterSpec) {
				s.Experimental = []ledgerv1alpha1.ExperimentalFeature{ledgerv1alpha1.ExperimentalBloom}
			},
			mutate: func(s *ledgerv1alpha1.ClusterSpec) { s.Experimental = nil },
			reject: "adding or removing bloom in experimental requires increasing clusterPolicyRevision",
		},
		{
			name: "bloom opt-out with bump",
			initial: func(s *ledgerv1alpha1.ClusterSpec) {
				s.Experimental = []ledgerv1alpha1.ExperimentalFeature{ledgerv1alpha1.ExperimentalBloom}
			},
			mutate: func(s *ledgerv1alpha1.ClusterSpec) {
				s.Experimental = nil
				s.ClusterPolicyRevision = ptr.To[int64](2)
			},
		},
		{
			name: "store check opt-in without bump",
			mutate: func(s *ledgerv1alpha1.ClusterSpec) {
				s.Experimental = []ledgerv1alpha1.ExperimentalFeature{ledgerv1alpha1.ExperimentalStoreCheck}
			},
		},
		{
			name: "experimental list rejects unknown features",
			mutate: func(s *ledgerv1alpha1.ClusterSpec) {
				s.Experimental = []ledgerv1alpha1.ExperimentalFeature{"unknown"}
			},
			reject: "Unsupported value",
		},
		{
			name: "experimental list rejects duplicate features",
			mutate: func(s *ledgerv1alpha1.ClusterSpec) {
				s.Experimental = []ledgerv1alpha1.ExperimentalFeature{
					ledgerv1alpha1.ExperimentalStoreCheck, ledgerv1alpha1.ExperimentalStoreCheck,
				}
			},
			reject: "Duplicate value",
		},
		{
			name: "cache rotation change without bump",
			mutate: func(s *ledgerv1alpha1.ClusterSpec) {
				s.Cache = &ledgerv1alpha1.CacheConfig{RotationThreshold: ptr.To[int32](500)}
			},
			reject: "requires increasing clusterPolicyRevision",
		},
		{
			name: "cache rotation change with bump",
			mutate: func(s *ledgerv1alpha1.ClusterSpec) {
				s.Cache = &ledgerv1alpha1.CacheConfig{RotationThreshold: ptr.To[int32](500)}
				s.ClusterPolicyRevision = ptr.To[int64](2)
			},
		},
		{
			name:   "backup history limit change without bump",
			mutate: func(s *ledgerv1alpha1.ClusterSpec) { s.BackupHistoryLimit = ptr.To[int64](200) },
			reject: "changing backupHistoryLimit requires increasing clusterPolicyRevision",
		},
		{
			name: "backup history limit change with bump",
			mutate: func(s *ledgerv1alpha1.ClusterSpec) {
				s.BackupHistoryLimit = ptr.To[int64](200)
				s.ClusterPolicyRevision = ptr.To[int64](2)
			},
		},
		{
			name:   "query checkpoint limit change without bump",
			mutate: func(s *ledgerv1alpha1.ClusterSpec) { s.QueryCheckpointLimit = ptr.To[int64](20) },
			reject: "changing queryCheckpointLimit requires increasing clusterPolicyRevision",
		},
		{
			name:    "query checkpoint limit removed without bump",
			initial: func(s *ledgerv1alpha1.ClusterSpec) { s.QueryCheckpointLimit = ptr.To[int64](20) },
			mutate:  func(s *ledgerv1alpha1.ClusterSpec) { s.QueryCheckpointLimit = nil },
			reject:  "changing queryCheckpointLimit requires increasing clusterPolicyRevision",
		},
		{
			name: "query checkpoint limit change with bump",
			mutate: func(s *ledgerv1alpha1.ClusterSpec) {
				s.QueryCheckpointLimit = ptr.To[int64](20)
				s.ClusterPolicyRevision = ptr.To[int64](2)
			},
		},
		{
			name: "bloom indexes change without bump",
			initial: func(s *ledgerv1alpha1.ClusterSpec) {
				s.Bloom = &ledgerv1alpha1.BloomConfig{Volumes: &ledgerv1alpha1.BloomFilterConfig{ExpectedKeys: ptr.To[int64](100)}}
			},
			mutate: func(s *ledgerv1alpha1.ClusterSpec) {
				s.Bloom.Indexes = &ledgerv1alpha1.BloomFilterConfig{ExpectedKeys: ptr.To[int64](100)}
			},
			reject: "changing hashAlgorithm, bloom, or cache.rotationThreshold requires increasing clusterPolicyRevision",
		},
		{
			name:    "metadata limit change with bump",
			initial: func(s *ledgerv1alpha1.ClusterSpec) { s.MetadataMaxKeyBytes = ptr.To[int64](256) },
			mutate: func(s *ledgerv1alpha1.ClusterSpec) {
				s.MetadataMaxKeyBytes = ptr.To[int64](512)
				s.ClusterPolicyRevision = ptr.To[int64](2)
			},
		},
		{
			name:    "revision decrease",
			initial: func(s *ledgerv1alpha1.ClusterSpec) { s.ClusterPolicyRevision = ptr.To[int64](5) },
			mutate:  func(s *ledgerv1alpha1.ClusterSpec) { s.ClusterPolicyRevision = ptr.To[int64](4) },
			reject:  decreaseMessage,
		},
		{
			name:    "revision removed below explicit value",
			initial: func(s *ledgerv1alpha1.ClusterSpec) { s.ClusterPolicyRevision = ptr.To[int64](2) },
			mutate:  func(s *ledgerv1alpha1.ClusterSpec) { s.ClusterPolicyRevision = nil },
			reject:  decreaseMessage,
		},
		{
			name:   "revision bump alone",
			mutate: func(s *ledgerv1alpha1.ClusterSpec) { s.ClusterPolicyRevision = ptr.To[int64](2) },
		},
		{
			name:   "non-policy change without bump",
			mutate: func(s *ledgerv1alpha1.ClusterSpec) { s.NumscriptCacheSize = ptr.To[int32](512) },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cluster := newCluster("policy-revision", createTestNamespace(t))
			if tc.initial != nil {
				tc.initial(&cluster.Spec)
			}
			require.NoError(t, k8sClient.Create(ctx, cluster))

			key := client.ObjectKeyFromObject(cluster)
			err := updateCluster(key, func(current *ledgerv1alpha1.Cluster) {
				tc.mutate(&current.Spec)
			})

			if tc.reject == "" {
				require.NoError(t, err)

				return
			}
			require.True(t, apierrors.IsInvalid(err), "update must fail API admission: %v", err)
			require.Contains(t, err.Error(), tc.reject)
		})
	}
}
