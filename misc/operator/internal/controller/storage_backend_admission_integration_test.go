//go:build integration

package controller

import (
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/controller-runtime/pkg/client"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

func TestClusterAdmissionKeepsStorageBackendAcrossUpdates(t *testing.T) {
	for _, volume := range []string{"wal", "data"} {
		for _, fromPVC := range []bool{true, false} {
			t.Run(volume+map[bool]string{true: "-PVC-to-hostPath", false: "-hostPath-to-PVC"}[fromPVC], func(t *testing.T) {
				cluster := newCluster("backend-guard", createTestNamespace(t))
				if !fromPVC {
					setHostPathVolume(cluster, volume, true)
				}
				require.NoError(t, k8sClient.Create(ctx, cluster))
				key := client.ObjectKeyFromObject(cluster)
				updated := &ledgerv1alpha1.Cluster{}
				require.NoError(t, k8sClient.Get(ctx, key, updated))
				setHostPathVolume(updated, volume, fromPVC)
				updated.Spec.Image.Tag = "v3.0.0-rc.2"
				updated.Annotations = map[string]string{"ledger.formance.com/drain": "true"}
				require.ErrorContains(t, k8sClient.Update(ctx, updated), "storage backend is immutable")

				// A normal update, including a PVC capacity floor increase, remains valid.
				require.NoError(t, k8sClient.Get(ctx, key, updated))
				updated.Spec.Image.Tag = "v3.0.0-rc.2"
				if fromPVC {
					if volume == "wal" {
						updated.Spec.Persistence.WAL.Size = resource.MustParse("20Gi")
					} else {
						updated.Spec.Persistence.Data.Size = resource.MustParse("20Gi")
					}
				}
				require.NoError(t, k8sClient.Update(ctx, updated))
			})
		}
	}
}
