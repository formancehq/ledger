package controller

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

func TestCheckerAuditReplayEnv(t *testing.T) {
	t.Parallel()

	cluster := newMinimalCluster()
	cluster.Spec.Bloom = &ledgerv1alpha1.BloomConfig{
		Volumes: &ledgerv1alpha1.BloomFilterConfig{ExpectedKeys: new(int64(1234))},
	}
	cluster.Spec.CheckerAuditReplay = &ledgerv1alpha1.CheckerAuditReplayConfig{
		BlockCacheBytes:           new(int64(32 << 20)),
		MemTableBytes:             new(int64(8 << 20)),
		RotationInterval:          new(int64(123)),
		VolumeBloomBytes:          new(int64(0)),
		AccountMetadataBloomBytes: new(int64(512 << 10)),
		ReferenceBloomBytes:       new(int64(2 << 20)),
		TransactionBloomBytes:     new(int64(64)),
		OtherBloomBytes:           new(int64(128)),
	}
	podHash := computeSpecHash(&cluster.Spec)
	clusterWithoutReplay := cluster.DeepCopy()
	clusterWithoutReplay.Spec.CheckerAuditReplay = nil
	require.NotEqual(t, computeSpecHash(&clusterWithoutReplay.Spec), podHash, "checker settings must change the pod template hash")

	for _, mode := range []struct {
		name    string
		restore bool
	}{
		{"normal", false},
		{"restore", true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()
			cluster := cluster.DeepCopy()
			cluster.Spec.Restore = mode.restore
			require.NoError(t, validateClusterConfig(&cluster.Spec))
			template := buildPodTemplate(cluster, computeSpecHash(&cluster.Spec), nil, tlsModeDisabled)
			require.Len(t, template.Spec.Containers, 1)
			container := template.Spec.Containers[0]
			require.Equal(t, mode.restore, strings.Contains(strings.Join(container.Command, "\n"), "--restore"))
			envs := container.Env
			assertEnv(t, envs, "CHECKER_AUDIT_REPLAY_BLOCK_CACHE_SIZE", "33554432")
			assertEnv(t, envs, "CHECKER_AUDIT_REPLAY_MEMTABLE_SIZE", "8388608")
			assertEnv(t, envs, "CHECKER_AUDIT_REPLAY_ROTATION_INTERVAL", "123")
			assertEnv(t, envs, "CHECKER_AUDIT_REPLAY_VOLUME_BLOOM_SIZE", "0")
			assertEnv(t, envs, "CHECKER_AUDIT_REPLAY_ACCOUNT_METADATA_BLOOM_SIZE", "524288")
			assertEnv(t, envs, "CHECKER_AUDIT_REPLAY_REFERENCE_BLOOM_SIZE", "2097152")
			assertEnv(t, envs, "CHECKER_AUDIT_REPLAY_TRANSACTION_BLOOM_SIZE", "64")
			assertEnv(t, envs, "CHECKER_AUDIT_REPLAY_OTHER_BLOOM_SIZE", "128")
			assertEnv(t, envs, "BLOOM_VOLUMES_EXPECTED_KEYS", "1234")
		})
	}
}

func TestCheckerAuditReplayOmissionAndExtraEnv(t *testing.T) {
	t.Parallel()

	const envName = "CHECKER_AUDIT_REPLAY_REFERENCE_BLOOM_SIZE"
	cluster := newMinimalCluster()
	for _, cfg := range []*ledgerv1alpha1.CheckerAuditReplayConfig{nil, {}} {
		cluster.Spec.CheckerAuditReplay = cfg
		require.NoError(t, validateClusterConfig(&cluster.Spec))
		for _, env := range buildEnvVars(cluster, tlsModeDisabled, nil) {
			require.False(t, strings.HasPrefix(env.Name, "CHECKER_AUDIT_REPLAY_"), "omit unset fields so the server keeps its defaults")
		}
	}

	cluster.Spec.ExtraEnv = []corev1.EnvVar{{Name: envName, Value: "2Mi"}}
	cluster.Spec.CheckerAuditReplay = &ledgerv1alpha1.CheckerAuditReplayConfig{VolumeBloomBytes: new(int64(0))}
	require.NoError(t, validateClusterConfig(&cluster.Spec))
	envs := buildEnvVars(cluster, tlsModeDisabled, nil)
	assertEnv(t, envs, envName, "2Mi")
	assertEnv(t, envs, "CHECKER_AUDIT_REPLAY_VOLUME_BLOOM_SIZE", "0")
	cluster.Spec.CheckerAuditReplay.ReferenceBloomBytes = new(int64(0))
	require.ErrorContains(t, validateClusterConfig(&cluster.Spec), `spec.extraEnv name "CHECKER_AUDIT_REPLAY_REFERENCE_BLOOM_SIZE" conflicts`)
	cluster.Spec.ExtraEnv = nil
	cluster.Spec.CheckerAuditReplay.ReferenceBloomBytes = nil
	require.NoError(t, validateClusterConfig(&cluster.Spec))
	require.NotEqual(t, computeSpecHash(&newMinimalCluster().Spec), computeSpecHash(&cluster.Spec), "an explicit zero must roll the pod template")
}

func TestCheckerAuditReplayValidation(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		field  string
		set    func(*ledgerv1alpha1.CheckerAuditReplayConfig, int64)
		valid  []int64
		reject []int64
	}{
		{"blockCacheBytes", func(c *ledgerv1alpha1.CheckerAuditReplayConfig, v int64) { c.BlockCacheBytes = &v }, []int64{1 << 20, 1 << 30}, []int64{-1, 0, (1 << 20) - 1, (1 << 30) + 1}},
		{"memTableBytes", func(c *ledgerv1alpha1.CheckerAuditReplayConfig, v int64) { c.MemTableBytes = &v }, []int64{1 << 20, 1 << 30}, []int64{-1, 0, (1 << 20) - 1, (1 << 30) + 1}},
		{"rotationInterval", func(c *ledgerv1alpha1.CheckerAuditReplayConfig, v int64) { c.RotationInterval = &v }, []int64{1, 1_000_000_000}, []int64{-1, 0, 1_000_000_001}},
		{"volumeBloomBytes", func(c *ledgerv1alpha1.CheckerAuditReplayConfig, v int64) { c.VolumeBloomBytes = &v }, []int64{0, 64, 64 << 20}, []int64{-64, 1, 65, (64 << 20) + 64}},
		{"accountMetadataBloomBytes", func(c *ledgerv1alpha1.CheckerAuditReplayConfig, v int64) { c.AccountMetadataBloomBytes = &v }, []int64{0, 64, 64 << 20}, []int64{-64, 1, 65, (64 << 20) + 64}},
		{"referenceBloomBytes", func(c *ledgerv1alpha1.CheckerAuditReplayConfig, v int64) { c.ReferenceBloomBytes = &v }, []int64{0, 64, 64 << 20}, []int64{-64, 1, 65, (64 << 20) + 64}},
		{"transactionBloomBytes", func(c *ledgerv1alpha1.CheckerAuditReplayConfig, v int64) { c.TransactionBloomBytes = &v }, []int64{0, 64, 64 << 20}, []int64{-64, 1, 65, (64 << 20) + 64}},
		{"otherBloomBytes", func(c *ledgerv1alpha1.CheckerAuditReplayConfig, v int64) { c.OtherBloomBytes = &v }, []int64{0, 64, 64 << 20}, []int64{-64, 1, 65, (64 << 20) + 64}},
	} {
		t.Run(tc.field, func(t *testing.T) {
			t.Parallel()
			spec := ledgerv1alpha1.ClusterSpec{CheckerAuditReplay: &ledgerv1alpha1.CheckerAuditReplayConfig{}}
			for _, value := range tc.valid {
				tc.set(spec.CheckerAuditReplay, value)
				require.NoError(t, validateClusterConfig(&spec), "value %d", value)
			}
			for _, value := range tc.reject {
				tc.set(spec.CheckerAuditReplay, value)
				require.ErrorContains(t, validateClusterConfig(&spec), "spec.checkerAuditReplay."+tc.field)
			}
		})
	}
}
