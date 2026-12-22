package controller

import (
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

func TestValidateExtraEnv(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		env   []corev1.EnvVar
		setup func(*testing.T, *ledgerv1alpha1.Cluster)
		want  string
	}{
		{name: "core", env: []corev1.EnvVar{{Name: "DEBUG"}}, want: "DEBUG"},
		{name: "policy", env: []corev1.EnvVar{{Name: "IDEMPOTENCY_TTL"}}, setup: func(t *testing.T, c *ledgerv1alpha1.Cluster) { c.Spec.IdempotencyTTL = "1h" }, want: "IDEMPOTENCY_TTL"},
		{name: "revision", env: []corev1.EnvVar{{Name: "CLUSTER_POLICY_REVISION"}}, setup: func(t *testing.T, c *ledgerv1alpha1.Cluster) { v := int64(2); c.Spec.ClusterPolicyRevision = &v }, want: "CLUSTER_POLICY_REVISION"},
		{name: "backup history limit", env: []corev1.EnvVar{{Name: "BACKUP_HISTORY_LIMIT"}}, setup: func(t *testing.T, c *ledgerv1alpha1.Cluster) { v := int64(200); c.Spec.BackupHistoryLimit = &v }, want: "BACKUP_HISTORY_LIMIT"},
		{name: "query checkpoint limit", env: []corev1.EnvVar{{Name: "QUERY_CHECKPOINT_LIMIT"}}, setup: func(t *testing.T, c *ledgerv1alpha1.Cluster) { v := int64(20); c.Spec.QueryCheckpointLimit = &v }, want: "QUERY_CHECKPOINT_LIMIT"},
		{
			name: "bloom indexes",
			env:  []corev1.EnvVar{{Name: "BLOOM_INDEXES_EXPECTED_KEYS"}},
			setup: func(t *testing.T, c *ledgerv1alpha1.Cluster) {
				keys := int64(100)
				c.Spec.Experimental = []ledgerv1alpha1.ExperimentalFeature{ledgerv1alpha1.ExperimentalBloom}
				c.Spec.Bloom = &ledgerv1alpha1.BloomConfig{Indexes: &ledgerv1alpha1.BloomFilterConfig{ExpectedKeys: &keys}}
			},
			want: "BLOOM_INDEXES_EXPECTED_KEYS",
		},
		{name: "optional absent", env: []corev1.EnvVar{{Name: "CLUSTER_POLICY_REVISION"}}},
		{name: "monitoring", env: []corev1.EnvVar{{Name: "OTEL_RESOURCE_ATTRIBUTES"}}, want: "OTEL_RESOURCE_ATTRIBUTES"},
		{name: "tls transition", env: []corev1.EnvVar{{Name: "LEDGERCTL_INSECURE"}}, want: "LEDGERCTL_INSECURE"},
		{
			name: "tls certificate in optional phase",
			env:  []corev1.EnvVar{{Name: "TLS_CERT_FILE"}},
			setup: func(t *testing.T, c *ledgerv1alpha1.Cluster) {
				require.Nil(t, findEnv(buildEnvVars(c, tlsModeDisabled, nil), "TLS_CERT_FILE"))
				require.NotNil(t, findEnv(buildEnvVars(c, tlsModeOptional, nil), "TLS_CERT_FILE"))
			},
			want: "TLS_CERT_FILE",
		},
		{
			name: "typed auth in required phase",
			env:  []corev1.EnvVar{{Name: "AUTH_ENABLED"}},
			setup: func(t *testing.T, c *ledgerv1alpha1.Cluster) {
				enabled := true
				c.Spec.TLS = &ledgerv1alpha1.TLSConfig{Enabled: true}
				c.Spec.Auth = &ledgerv1alpha1.AuthorizationConfig{Enabled: &enabled}
				require.Nil(t, findEnv(buildEnvVars(c, tlsModeDisabled, nil), "AUTH_ENABLED"))
				require.Nil(t, findEnv(buildEnvVars(c, tlsModeOptional, nil), "AUTH_ENABLED"))
				require.NotNil(t, findEnv(buildEnvVars(c, tlsModeRequired, nil), "AUTH_ENABLED"))
			},
			want: "AUTH_ENABLED",
		},
		{name: "future credentials", env: []corev1.EnvVar{{Name: "AUTH_ED25519_KEYS"}}, want: "AUTH_ED25519_KEYS"},
		{name: "cluster secret injected outside builder", env: []corev1.EnvVar{{Name: "CLUSTER_SECRET", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "custom"}, Key: "secret"}}}}, want: "CLUSTER_SECRET"},
		{name: "experimental store checker", env: []corev1.EnvVar{{Name: "EXPERIMENTAL_STORE_CHECK", Value: "true"}}, want: "EXPERIMENTAL_STORE_CHECK"},
		{name: "duplicate custom", env: []corev1.EnvVar{{Name: "CUSTOM"}, {Name: "CUSTOM"}}, want: "duplicate name"},
		{name: "custom", env: []corev1.EnvVar{{Name: "CUSTOM"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cluster := newMinimalCluster()
			if tc.setup != nil {
				tc.setup(t, cluster)
			}
			cluster.Spec.ExtraEnv = tc.env
			err := validateSpec(cluster)
			if tc.want == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.want)
			}
		})
	}
}
