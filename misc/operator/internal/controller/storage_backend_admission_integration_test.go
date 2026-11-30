//go:build integration

package controller

import (
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/client-go/util/retry"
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
				err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
					updated := &ledgerv1alpha1.Cluster{}
					if err := k8sClient.Get(ctx, key, updated); err != nil {
						return err
					}
					setHostPathVolume(updated, volume, fromPVC)
					updated.Spec.Image.Tag = "v3.0.0-rc.2"
					updated.Annotations = map[string]string{"ledger.formance.com/drain": "true"}
					return k8sClient.Update(ctx, updated)
				})
				require.ErrorContains(t, err, "storage backend is immutable")

				// A normal update, including a PVC capacity floor increase, remains valid.
				require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
					updated := &ledgerv1alpha1.Cluster{}
					if err := k8sClient.Get(ctx, key, updated); err != nil {
						return err
					}
					updated.Spec.Image.Tag = "v3.0.0-rc.2"
					if fromPVC {
						if volume == "wal" {
							updated.Spec.Persistence.WAL.Size = resource.MustParse("20Gi")
						} else {
							updated.Spec.Persistence.Data.Size = resource.MustParse("20Gi")
						}
					}
					return k8sClient.Update(ctx, updated)
				}))
			})
		}
	}
}
