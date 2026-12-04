//go:build integration

package controller

import (
	"testing"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestExtraEnvConflictCreateAndUpdate(t *testing.T) {
	t.Parallel()
	cluster := newCluster("extra-env-conflict", createTestNamespace(t))
	cluster.Spec.ExtraEnv = []corev1.EnvVar{{Name: "IDEMPOTENCY_TTL", Value: "1h"}}
	require.NoError(t, k8sClient.Create(ctx, cluster))
	key := client.ObjectKeyFromObject(cluster)
	workloadKey := client.ObjectKey{Namespace: cluster.Namespace, Name: "ledger-" + cluster.Name}
	requireEventually(t, func() bool {
		if err := k8sClient.Get(ctx, key, cluster); err != nil {
			return false
		}
		condition := meta.FindStatusCondition(cluster.Status.Conditions, "ConfigValid")
		return condition != nil && condition.Status == metav1.ConditionTrue
	})
	// An unset optional typed field leaves the raw name available.
	var initial appsv1.StatefulSet
	requireEventually(t, func() bool { return k8sClient.Get(ctx, workloadKey, &initial) == nil })
	require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := k8sClient.Get(ctx, key, cluster); err != nil {
			return err
		}
		cluster.Spec.IdempotencyTTL = "2h"
		revision := int64(2)
		cluster.Spec.ClusterPolicyRevision = &revision
		return k8sClient.Update(ctx, cluster)
	}))
	requireEventually(t, func() bool {
		if err := k8sClient.Get(ctx, key, cluster); err != nil {
			return false
		}
		condition := meta.FindStatusCondition(cluster.Status.Conditions, "ConfigValid")
		return condition != nil && condition.Status == metav1.ConditionFalse && condition.ObservedGeneration == cluster.Generation
	})
	condition := meta.FindStatusCondition(cluster.Status.Conditions, "ConfigValid")
	require.Equal(t, "ValidationFailed", condition.Reason)
	require.Contains(t, condition.Message, "IDEMPOTENCY_TTL")
	require.Equal(t, "Error", cluster.Status.Phase)
	var unchanged appsv1.StatefulSet
	require.NoError(t, k8sClient.Get(ctx, workloadKey, &unchanged))
	require.Equal(t, initial.Spec.Template, unchanged.Spec.Template)
	require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := k8sClient.Get(ctx, key, cluster); err != nil {
			return err
		}
		cluster.Spec.ExtraEnv = nil
		return k8sClient.Update(ctx, cluster)
	}))
	requireEventually(t, func() bool {
		if err := k8sClient.Get(ctx, key, cluster); err != nil {
			return false
		}
		condition := meta.FindStatusCondition(cluster.Status.Conditions, "ConfigValid")
		return condition != nil && condition.Status == metav1.ConditionTrue && condition.ObservedGeneration == cluster.Generation
	})
	var sts appsv1.StatefulSet
	require.NoError(t, k8sClient.Get(ctx, workloadKey, &sts))
	assertEnv(t, sts.Spec.Template.Spec.Containers[0].Env, "IDEMPOTENCY_TTL", "2h")
}
