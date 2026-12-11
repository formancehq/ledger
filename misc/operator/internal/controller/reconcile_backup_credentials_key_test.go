package controller

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

func fixtureBackupKeySecret(cluster *ledgerv1alpha1.Cluster) *corev1.Secret {
	return controlledByCluster(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{
		Name: backupCredentialsKeySecretName(cluster.Name), Namespace: cluster.Namespace,
	}, Data: map[string][]byte{backupCredentialsKeySecretDataKey: []byte(strings.Repeat("a", 64))}}, cluster)
}

func TestBackupCredentialsKeySecretStableAndInjected(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	scheme := authKeysScheme(t)
	require.NoError(t, appsv1.AddToScheme(scheme))
	cluster := &ledgerv1alpha1.Cluster{ObjectMeta: metav1.ObjectMeta{Name: "test", Namespace: "default", UID: types.UID("cluster-uid")}}
	client := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster).Build()
	r := &ClusterReconciler{Client: client, Scheme: scheme}
	require.NoError(t, r.reconcileBackupCredentialsKey(ctx, cluster))
	secret := &corev1.Secret{}
	name := types.NamespacedName{Name: backupCredentialsKeySecretName(cluster.Name), Namespace: cluster.Namespace}
	require.NoError(t, client.Get(ctx, name, secret))
	first := string(secret.Data[backupCredentialsKeySecretDataKey])
	require.Len(t, first, 64)
	require.NoError(t, r.reconcileBackupCredentialsKey(ctx, cluster))
	require.NoError(t, client.Get(ctx, name, secret))
	require.Equal(t, first, string(secret.Data[backupCredentialsKeySecretDataKey]))

	for _, mode := range []string{tlsModeDisabled, tlsModeRequired} {
		spec := buildStatefulSetSpec(cluster, "spec-hash", nil, mode)
		var found bool
		for _, env := range spec.Template.Spec.Containers[0].Env {
			if env.Name == "BACKUP_CREDENTIALS_KEY" {
				found = true
				require.Equal(t, name.Name, env.ValueFrom.SecretKeyRef.Name)
				require.Equal(t, backupCredentialsKeySecretDataKey, env.ValueFrom.SecretKeyRef.Key)
			}
		}
		require.True(t, found, "backup key must be injected regardless of TLS mode")
	}
	// An absent key referenced by existing pods must never be replaced with
	// random bytes: that would make an in-flight Raft job unreadable.
	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: resourceName(cluster.Name), Namespace: cluster.Namespace}}
	sts.Spec = buildStatefulSetSpec(cluster, "spec-hash", nil, tlsModeDisabled)
	require.NoError(t, client.Create(ctx, sts))
	require.NoError(t, client.Delete(ctx, secret))
	err := r.reconcileBackupCredentialsKey(ctx, cluster)
	require.ErrorContains(t, err, "restore the original Secret")
}

func TestBackupCredentialsKeyMissingWithRetainedStatefulSetResources(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		resource client.Object
	}{
		{name: "data PVC", resource: &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data-ledger-test-0", Namespace: "default"}}},
		{name: "WAL PVC", resource: &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "wal-ledger-test-0", Namespace: "default"}}},
		{name: "orphan Pod", resource: &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "ledger-test-0", Namespace: "default"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			scheme := authKeysScheme(t)
			require.NoError(t, appsv1.AddToScheme(scheme))
			cluster := &ledgerv1alpha1.Cluster{ObjectMeta: metav1.ObjectMeta{Name: "test", Namespace: "default", UID: types.UID("cluster-uid")}}
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster, tc.resource).Build()
			r := &ClusterReconciler{Client: c, Scheme: scheme}
			err := r.reconcileBackupCredentialsKey(ctx, cluster)
			require.ErrorContains(t, err, "restore the original Secret")
		})
	}
}

func TestHostPathBackupCredentialsKeySurvivesWorkloadLoss(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	scheme := authKeysScheme(t)
	require.NoError(t, appsv1.AddToScheme(scheme))
	cluster := newMinimalCluster()
	cluster.UID = types.UID("hostpath-cluster")
	cluster.Spec.Persistence.WAL.HostPath = &ledgerv1alpha1.HostPathVolumeSpec{Path: "/var/lib/ledger/wal"}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster).Build()
	r := &ClusterReconciler{Client: c, Scheme: scheme}

	require.NoError(t, r.reconcileBackupCredentialsKey(ctx, cluster))
	secretName := types.NamespacedName{Name: backupCredentialsKeySecretName(cluster.Name), Namespace: cluster.Namespace}
	original := &corev1.Secret{}
	require.NoError(t, c.Get(ctx, secretName, original))
	reloaded := &ledgerv1alpha1.Cluster{}
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(cluster), reloaded))
	require.Equal(t, backupCredentialsKeyFingerprint(original), reloaded.Annotations[backupCredentialsKeyFingerprintAnnotation])

	require.NoError(t, c.Delete(ctx, original))
	require.ErrorContains(t, r.reconcileBackupCredentialsKey(ctx, reloaded), "restore the original Secret")
	require.True(t, apierrors.IsNotFound(c.Get(ctx, secretName, &corev1.Secret{})))

	replacement := fixtureBackupKeySecret(reloaded)
	require.NoError(t, c.Create(ctx, replacement))
	require.ErrorContains(t, r.reconcileBackupCredentialsKey(ctx, reloaded), "differs from the recorded key")
	require.NoError(t, c.Get(ctx, secretName, replacement))
	replacement.Data = original.DeepCopy().Data
	require.NoError(t, c.Update(ctx, replacement))
	require.NoError(t, r.reconcileBackupCredentialsKey(ctx, reloaded))
}

func TestPVCBackupCredentialsKeyAdoptsAndRejectsReplacement(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	scheme := authKeysScheme(t)
	require.NoError(t, appsv1.AddToScheme(scheme))
	cluster := newMinimalCluster()
	cluster.UID = types.UID("pvc-cluster")
	original := fixtureBackupKeySecret(cluster)
	claim := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data-" + resourceName(cluster.Name) + "-0", Namespace: cluster.Namespace}}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster, original, claim).Build()
	r := &ClusterReconciler{Client: c, Scheme: scheme}

	// An existing PVC-backed Cluster may have a Secret but no recorded
	// fingerprint yet. Adopt that Secret before reconciling its workload.
	require.NoError(t, r.reconcileBackupCredentialsKey(ctx, cluster))
	reloaded := &ledgerv1alpha1.Cluster{}
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(cluster), reloaded))
	require.Equal(t, backupCredentialsKeyFingerprint(original), reloaded.Annotations[backupCredentialsKeyFingerprintAnnotation])

	secretName := types.NamespacedName{Name: backupCredentialsKeySecretName(cluster.Name), Namespace: cluster.Namespace}
	replacement := &corev1.Secret{}
	require.NoError(t, c.Get(ctx, secretName, replacement))
	replacement.Data[backupCredentialsKeySecretDataKey] = []byte(strings.Repeat("b", 64))
	require.NoError(t, c.Update(ctx, replacement))
	require.ErrorContains(t, r.reconcileBackupCredentialsKey(ctx, reloaded), "differs from the recorded key")
	require.NoError(t, c.Get(ctx, secretName, replacement))
	require.Equal(t, strings.Repeat("b", 64), string(replacement.Data[backupCredentialsKeySecretDataKey]))

	replacement.Data[backupCredentialsKeySecretDataKey] = original.Data[backupCredentialsKeySecretDataKey]
	require.NoError(t, c.Update(ctx, replacement))
	require.NoError(t, r.reconcileBackupCredentialsKey(ctx, reloaded))
}
