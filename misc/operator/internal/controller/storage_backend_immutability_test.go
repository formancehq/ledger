package controller

import (
	"testing"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

func TestStorageBackendChangeRejectedBeforeStatefulSetMutation(t *testing.T) {
	t.Parallel()
	for _, volume := range []string{"wal", "data"} {
		for _, fromPVC := range []bool{true, false} {
			t.Run(volume+map[bool]string{true: "-PVC-to-hostPath", false: "-hostPath-to-PVC"}[fromPVC], func(t *testing.T) {
				t.Parallel()
				scheme := runtime.NewScheme()
				require.NoError(t, appsv1.AddToScheme(scheme))
				require.NoError(t, ledgerv1alpha1.AddToScheme(scheme))
				cluster := newMinimalCluster()
				cluster.UID = "cluster"
				old := cluster.DeepCopy()
				if !fromPVC {
					setHostPathVolume(old, volume, true)
				}
				sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: resourceName(old.Name), Namespace: old.Namespace, UID: "sts"}, Spec: buildStatefulSetSpec(old, "original", nil, "disabled")}
				require.NoError(t, controllerutil.SetControllerReference(old, sts, scheme))
				store := fake.NewClientBuilder().WithScheme(scheme).WithObjects(sts).Build()
				r := &ClusterReconciler{Client: store, Scheme: scheme}
				setHostPathVolume(cluster, volume, fromPVC)
				_, err := r.reconcileStatefulSetWithExec(t.Context(), cluster, "changed", nil, nil)
				require.ErrorContains(t, err, volume+" storage backend is immutable")
				got := &appsv1.StatefulSet{}
				require.NoError(t, store.Get(t.Context(), client.ObjectKeyFromObject(sts), got))
				require.Equal(t, sts.Spec, got.Spec)
			})
		}
	}
}

func TestHostPathChangeRejectedBeforeStatefulSetMutation(t *testing.T) {
	t.Parallel()
	for _, volume := range []string{"wal", "data"} {
		t.Run(volume, func(t *testing.T) {
			t.Parallel()
			scheme := runtime.NewScheme()
			require.NoError(t, appsv1.AddToScheme(scheme))
			require.NoError(t, ledgerv1alpha1.AddToScheme(scheme))
			cluster := newMinimalCluster()
			cluster.UID = "cluster"
			setHostPathVolume(cluster, volume, true)
			sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: resourceName(cluster.Name), Namespace: cluster.Namespace, UID: "sts"}, Spec: buildStatefulSetSpec(cluster, "original", nil, "disabled")}
			require.NoError(t, controllerutil.SetControllerReference(cluster, sts, scheme))
			store := fake.NewClientBuilder().WithScheme(scheme).WithObjects(sts).Build()
			r := &ClusterReconciler{Client: store, Scheme: scheme}
			if volume == "wal" {
				cluster.Spec.Persistence.WAL.HostPath.Path = "/mnt/new-wal"
			} else {
				cluster.Spec.Persistence.Data.HostPath.Path = "/mnt/new-data"
			}
			_, err := r.reconcileStatefulSetWithExec(t.Context(), cluster, "changed", nil, nil)
			require.ErrorContains(t, err, volume+" hostPath path is immutable")
			got := &appsv1.StatefulSet{}
			require.NoError(t, store.Get(t.Context(), client.ObjectKeyFromObject(sts), got))
			require.Equal(t, sts.Spec, got.Spec)
		})
	}
}

func setHostPathVolume(cluster *ledgerv1alpha1.Cluster, volume string, enabled bool) {
	var target *ledgerv1alpha1.VolumeSpec
	if volume == "wal" {
		target = &cluster.Spec.Persistence.WAL
	} else {
		target = &cluster.Spec.Persistence.Data
	}
	if enabled {
		target.HostPath = &ledgerv1alpha1.HostPathVolumeSpec{Path: "/mnt/" + volume}
	} else {
		target.HostPath = nil
	}
}
