package controller

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

func TestValidateFreshStorageCutover(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name, source, target, wantError string
	}{
		{"published rc.6 to rc.7", "v3.0.0-rc.6", "v3.0.0-rc.7", "crosses a fresh-storage cutover"},
		{"rc.6 development build to rc.7", "v3.0.0-rc.6.dev.4.gabcdef0", "v3.0.0-rc.7", "crosses a fresh-storage cutover"},
		{"rc.6 to rc.7 development build", "v3.0.0-rc.6", "v3.0.0-rc.7.dev.1.gabcdef0", "crosses a fresh-storage cutover"},
		{"rc.6 to stable", "v3.0.0-rc.6", "v3.0.0", "crosses a fresh-storage cutover"},
		{"rc.6 to moving tag", "v3.0.0-rc.6", "latest", "pin a canonical version tag"},
		{"unidentified source to rc.7", "latest", "v3.0.0-rc.7", "run a canonical version tag first"},
		{"rc.5 to rc.6", "v3.0.0-rc.5", "v3.0.0-rc.6", ""},
		{"rc.6 rollout", "v3.0.0-rc.6", "v3.0.0-rc.6", ""},
		{"rc.7 to rc.8", "v3.0.0-rc.7", "v3.0.0-rc.8", ""},
		{"rc.7 development build to rc.7", "v3.0.0-rc.7.dev.1.gabcdef0", "v3.0.0-rc.7", ""},
		{"rc.7 to moving tag", "v3.0.0-rc.7", "latest", ""},
		{"unidentified source to older target", "latest", "v3.0.0-rc.6", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := validateFreshStorageCutover(tt.target, rcStatefulSet("ghcr.io/formancehq/ledger:"+tt.source, true))
			if tt.wantError == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tt.wantError)
			}
		})
	}

	require.NoError(t, validateFreshStorageCutover("v3.0.0-rc.7", nil), "a new cluster starts on new volumes")
	require.ErrorContains(t,
		validateFreshStorageCutover("v3.0.0-rc.7", rcStatefulSet("ghcr.io/formancehq/ledger@sha256:abc", true)),
		"cannot verify that v3.0.0-rc.7 can open the existing volumes")
}

func TestReconcileRefusesFreshStorageCutoverBeforeChangingStatefulSet(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	cluster := newMinimalCluster()
	replicas := int32(3)
	cluster.Spec.Replicas = &replicas
	cluster.Spec.Image.Tag = "v3.0.0-rc.7"
	sts := controlledByCluster(rcStatefulSet("ghcr.io/formancehq/ledger:v3.0.0-rc.6", true), cluster)
	sts.Name = resourceName(cluster.Name)
	sts.Namespace = cluster.Namespace
	sts.CreationTimestamp = metav1.Now()
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, ledgerv1alpha1.AddToScheme(scheme))
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&ledgerv1alpha1.Cluster{}).
		WithObjects(cluster, sts).Build()
	r := &ClusterReconciler{Client: c, Scheme: scheme, OperatorVersion: "v3.0.0-rc.7"}
	key := types.NamespacedName{Name: cluster.Name, Namespace: cluster.Namespace}
	stsKey := types.NamespacedName{Name: sts.Name, Namespace: sts.Namespace}

	result, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
	require.NoError(t, err)
	require.Zero(t, result)
	require.NoError(t, c.Get(ctx, key, cluster))
	condition := meta.FindStatusCondition(cluster.Status.Conditions, "ConfigValid")
	require.NotNil(t, condition)
	require.Equal(t, metav1.ConditionFalse, condition.Status)
	require.Contains(t, condition.Message, "crosses a fresh-storage cutover")
	require.Equal(t, "Error", cluster.Status.Phase)
	require.Nil(t, cluster.Status.Upgrade, "no stopped upgrade starts")
	actual := &appsv1.StatefulSet{}
	require.NoError(t, c.Get(ctx, stsKey, actual))
	require.Equal(t, sts.Spec, actual.Spec)
	require.Equal(t, sts.ResourceVersion, actual.ResourceVersion)
}
