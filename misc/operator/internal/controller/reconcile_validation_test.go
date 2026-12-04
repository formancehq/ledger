//go:build integration

package controller

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

func TestReconcile_EvenReplicas(t *testing.T) {
	ns := createTestNamespace(t)
	replicas := int32(4)
	ls := newCluster("even", ns)
	ls.Spec.Replicas = &replicas
	require.NoError(t, k8sClient.Create(ctx, ls))

	// Wait for ConfigValid=False
	updated := &ledgerv1alpha1.Cluster{}
	requireEventually(t, func() bool {
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "even", Namespace: ns}, updated); err != nil {
			return false
		}
		cond := meta.FindStatusCondition(updated.Status.Conditions, "ConfigValid")
		return cond != nil && cond.Status == metav1.ConditionFalse
	}, "ConfigValid should be False for even replicas")

	assert.Equal(t, "Error", updated.Status.Phase)
	condition := meta.FindStatusCondition(updated.Status.Conditions, "ConfigValid")
	require.NotNil(t, condition)
	assert.Equal(t, "ValidationFailed", condition.Reason)
	assert.Equal(t, "replicas must be odd for Raft consensus, got 4", condition.Message)
	assert.Equal(t, updated.Generation, condition.ObservedGeneration)

	// StatefulSet should NOT be created
	sts := &appsv1.StatefulSet{}
	err := k8sClient.Get(ctx, types.NamespacedName{Name: "ledger-even", Namespace: ns}, sts)
	assert.True(t, apierrors.IsNotFound(err), "StatefulSet should not be created with even replicas: %v", err)
}

func TestReconcile_ExplicitAuthDisableWithGlobalCredentials(t *testing.T) {
	ns := createTestNamespace(t)
	credentials := matchingCredentials("global-auth-disable-"+ns, map[string]string{}, false, "", "")
	require.NoError(t, k8sClient.Create(ctx, credentials))
	t.Cleanup(func() { require.NoError(t, k8sClient.Delete(ctx, credentials)) })
	cluster := newCluster("auth-disabled-global-credentials", ns)
	disabled := false
	cluster.Spec.Auth = &ledgerv1alpha1.AuthorizationConfig{Enabled: &disabled}
	require.NoError(t, k8sClient.Create(ctx, cluster))

	requireEventually(t, func() bool {
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: cluster.Name, Namespace: ns}, cluster); err != nil {
			return false
		}
		condition := meta.FindStatusCondition(cluster.Status.Conditions, "ConfigValid")
		return condition != nil && condition.Status == metav1.ConditionTrue
	}, "explicitly disabled auth should remain valid with globally matching Credentials")
	requireEventually(t, func() bool {
		return k8sClient.Get(ctx, types.NamespacedName{Name: "ledger-" + cluster.Name, Namespace: ns}, &appsv1.StatefulSet{}) == nil
	}, "auth-disabled Cluster should provision its StatefulSet")
}

func TestReconcile_InitiallyDisabledRequiresRunningCluster(t *testing.T) {
	ns := createTestNamespace(t)
	cluster := newCluster("initial-disabled", ns)
	cluster.Spec.Disabled = true
	require.NoError(t, k8sClient.Create(ctx, cluster))

	updated := &ledgerv1alpha1.Cluster{}
	requireEventually(t, func() bool {
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: cluster.Name, Namespace: ns}, updated); err != nil {
			return false
		}
		condition := meta.FindStatusCondition(updated.Status.Conditions, "ConfigValid")
		return condition != nil && condition.Status == metav1.ConditionFalse && updated.Status.Phase == "Error"
	}, "initially disabled Cluster should report a validation error")
	condition := meta.FindStatusCondition(updated.Status.Conditions, "ConfigValid")
	require.Equal(t, "ValidationFailed", condition.Reason)
	require.Contains(t, condition.Message, "create it enabled, then disable it")
	require.True(t, apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: "ledger-" + cluster.Name, Namespace: ns}, &appsv1.StatefulSet{})))

	require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: cluster.Name, Namespace: ns}, updated); err != nil {
			return err
		}
		updated.Spec.Disabled = false
		return k8sClient.Update(ctx, updated)
	}))
	requireEventually(t, func() bool {
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: cluster.Name, Namespace: ns}, updated); err != nil {
			return false
		}
		condition := meta.FindStatusCondition(updated.Status.Conditions, "ConfigValid")
		return condition != nil && condition.Status == metav1.ConditionTrue
	}, "enabling the Cluster should clear the validation error")
	requireEventually(t, func() bool {
		return k8sClient.Get(ctx, types.NamespacedName{Name: "ledger-" + cluster.Name, Namespace: ns}, &appsv1.StatefulSet{}) == nil
	}, "enabling the Cluster should provision its StatefulSet")
}

func TestReconcile_IngressEnabledNoHosts(t *testing.T) {
	ns := createTestNamespace(t)
	ls := newCluster("ing-nohosts", ns)
	ls.Spec.Ingress = &ledgerv1alpha1.IngressSpec{
		Enabled: true,
		// No hosts → validation error
	}
	err := k8sClient.Create(ctx, ls)
	require.True(t, apierrors.IsInvalid(err), "missing ingress hosts must fail API admission: %v", err)
	require.Contains(t, err.Error(), "spec.ingress: Invalid value:")
	require.Contains(t, err.Error(), "hosts are required when ingress is enabled")
	require.True(t, apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: ls.Name, Namespace: ns}, &ledgerv1alpha1.Cluster{})))
	require.True(t, apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: "ledger-" + ls.Name, Namespace: ns}, &appsv1.StatefulSet{})))
}

func TestReconcile_IngressGrpcEnabledNoHosts(t *testing.T) {
	ns := createTestNamespace(t)
	ls := newCluster("grpc-nohosts", ns)
	ls.Spec.IngressGrpc = &ledgerv1alpha1.IngressGrpcSpec{
		Enabled: true,
		// No hosts → validation error
	}
	err := k8sClient.Create(ctx, ls)
	require.True(t, apierrors.IsInvalid(err), "missing gRPC ingress hosts must fail API admission: %v", err)
	require.Contains(t, err.Error(), "spec.ingressGrpc: Invalid value:")
	require.Contains(t, err.Error(), "hosts are required when gRPC ingress is enabled")
	require.True(t, apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: ls.Name, Namespace: ns}, &ledgerv1alpha1.Cluster{})))
	require.True(t, apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: "ledger-" + ls.Name, Namespace: ns}, &appsv1.StatefulSet{})))
}

func TestReconcile_ValidationFixed(t *testing.T) {
	ns := createTestNamespace(t)
	replicas := int32(4)
	ls := newCluster("fix-val", ns)
	ls.Spec.Replicas = &replicas
	require.NoError(t, k8sClient.Create(ctx, ls))

	// Wait for ConfigValid=False
	updated := &ledgerv1alpha1.Cluster{}
	requireEventually(t, func() bool {
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "fix-val", Namespace: ns}, updated); err != nil {
			return false
		}
		cond := meta.FindStatusCondition(updated.Status.Conditions, "ConfigValid")
		return cond != nil && cond.Status == metav1.ConditionFalse
	}, "ConfigValid should be False initially")

	// Fix the spec
	require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "fix-val", Namespace: ns}, updated); err != nil {
			return err
		}
		fixed := int32(3)
		updated.Spec.Replicas = &fixed
		return k8sClient.Update(ctx, updated)
	}))

	// Wait for ConfigValid=True and StatefulSet
	requireEventually(t, func() bool {
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "fix-val", Namespace: ns}, updated); err != nil {
			return false
		}
		cond := meta.FindStatusCondition(updated.Status.Conditions, "ConfigValid")
		return cond != nil && cond.Status == metav1.ConditionTrue
	}, "ConfigValid should become True after fix")

	sts := &appsv1.StatefulSet{}
	requireEventually(t, func() bool {
		return k8sClient.Get(ctx, types.NamespacedName{Name: "ledger-fix-val", Namespace: ns}, sts) == nil
	}, "StatefulSet should appear after validation fix")
}
