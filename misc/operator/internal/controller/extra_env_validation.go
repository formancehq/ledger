package controller

import (
	"fmt"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

// validateExtraEnv rejects duplicate names and collisions with variables the
// operator emits for this spec. Check every TLS phase: a name that is free
// during a transition can become operator-owned after the next rollout.
func validateExtraEnv(spec *ledgerv1alpha1.ClusterSpec) error {
	cluster := &ledgerv1alpha1.Cluster{Spec: *spec}
	cluster.Spec.ExtraEnv = nil
	generated := make(map[string]struct{})
	for _, mode := range []string{tlsModeDisabled, tlsModeOptional, tlsModeRequired} {
		for _, env := range buildEnvVars(cluster, mode, nil) {
			generated[env.Name] = struct{}{}
		}
	}
	// Credentials can be registered after this validation pass. CLUSTER_SECRET
	// is appended outside buildEnvVars when TLS is active; both names must
	// remain available for a later rollout into the required TLS phase.
	generated["AUTH_ED25519_KEYS"] = struct{}{}
	generated["CLUSTER_SECRET"] = struct{}{}
	generated["BACKUP_CREDENTIALS_KEY"] = struct{}{}
	// The checker is controlled by spec.experimental.storeCheck even when disabled.
	generated["EXPERIMENTAL_STORE_CHECK"] = struct{}{}
	seen := make(map[string]struct{}, len(spec.ExtraEnv))
	for _, env := range spec.ExtraEnv {
		if _, exists := seen[env.Name]; exists {
			return fmt.Errorf("spec.extraEnv contains duplicate name %q: keep only one entry", env.Name)
		}
		seen[env.Name] = struct{}{}
		if _, exists := generated[env.Name]; exists {
			return fmt.Errorf("spec.extraEnv name %q conflicts with an operator-generated environment variable: remove it and use the typed Cluster field when available", env.Name)
		}
	}

	return nil
}
