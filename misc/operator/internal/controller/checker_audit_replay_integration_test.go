//go:build integration

package controller

import (
	"testing"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

func TestLedgerAdmissionCheckerAuditReplay(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name         string
		config       *ledgerv1alpha1.CheckerAuditReplayConfig
		invalidField string
	}{
		{name: "default"},
		{name: "disabled", config: &ledgerv1alpha1.CheckerAuditReplayConfig{VolumeBloomBytes: new(int64(0))}},
		{name: "alignment", config: &ledgerv1alpha1.CheckerAuditReplayConfig{OtherBloomBytes: new(int64(65))}, invalidField: "otherBloomBytes"},
		{name: "rotation", config: &ledgerv1alpha1.CheckerAuditReplayConfig{RotationInterval: new(int64(0))}, invalidField: "rotationInterval"},
		{name: "block-cache", config: &ledgerv1alpha1.CheckerAuditReplayConfig{BlockCacheBytes: new(int64((1 << 30) + 1))}, invalidField: "blockCacheBytes"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cluster := newCluster("audit-replay-"+tc.name, createTestNamespace(t))
			cluster.Spec.CheckerAuditReplay = tc.config
			err := k8sClient.Create(t.Context(), cluster)
			if tc.invalidField != "" {
				require.True(t, apierrors.IsInvalid(err), "invalid checker settings must fail API admission: %v", err)
				require.ErrorContains(t, err, "spec.checkerAuditReplay."+tc.invalidField)

				return
			}
			require.NoError(t, err)
			var stored ledgerv1alpha1.Cluster
			require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKeyFromObject(cluster), &stored))
			require.Equal(t, tc.config, stored.Spec.CheckerAuditReplay)
		})
	}
}
