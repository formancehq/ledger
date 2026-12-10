package controller

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

func rcStatefulSet(image string, converged bool) *appsv1.StatefulSet {
	replicas := int32(3)
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Generation: 2},
		Spec: appsv1.StatefulSetSpec{
			Replicas: &replicas,
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{
				{Name: "ledger", Image: image},
			}}},
		},
		Status: appsv1.StatefulSetStatus{ObservedGeneration: 2, UpdatedReplicas: replicas, ReadyReplicas: replicas},
	}
	if !converged {
		sts.Status.ReadyReplicas--
	}

	return sts
}

func TestValidateRCUpgrade(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		source    string
		target    string
		converged bool
		wantError string
	}{
		{"adjacent", "v3.0.0-rc.1", "v3.0.0-rc.2", true, ""},
		{"rolling rc.3", "v3.0.0-rc.2", "v3.0.0-rc.3", true, ""},
		{"stopped rc.4 remains adjacent", "v3.0.0-rc.3", "v3.0.0-rc.4", true, ""},
		{"generic release line", "v4.12.7-rc.9", "v4.12.7-rc.10", true, ""},
		{"development build within rc", "v3.0.0-rc.5.dev.35.g0b3cb38", "v3.0.0-rc.5.dev.36.g311dcf2d", true, ""},
		{"development build to published rc", "v3.0.0-rc.5.dev.35.g0b3cb38", "v3.0.0-rc.5", true, ""},
		{"published rc to development build", "v3.0.0-rc.5", "v3.0.0-rc.5.dev.36.g311dcf2d", true, ""},
		{"development build to next rc", "v3.0.0-rc.5.dev.35.g0b3cb38", "v3.0.0-rc.6.dev.1.g311dcf2d", true, ""},
		{"published rc to next development rc", "v3.0.0-rc.5", "v3.0.0-rc.6.dev.1.g311dcf2d", true, ""},
		{"published rc.5 to published rc.6", "v3.0.0-rc.5", "v3.0.0-rc.6", true, ""},
		{"signing schema break", "v3.0.0-rc.6", "v3.0.0-rc.7", true, "signing schema 4 requires a fresh cluster"},
		{"signing schema break development", "v3.0.0-rc.6", "v3.0.0-rc.7.dev.1.g311dcf2d", true, "signing schema 4 requires a fresh cluster"},
		{"development rc.6 to rc.7", "v3.0.0-rc.6.dev.35.g0b3cb38", "v3.0.0-rc.7.dev.1.g311dcf2d", true, "signing schema 4 requires a fresh cluster"},
		{"RC.6 to mutable alias", "v3.0.0-rc.6", "latest", true, "fresh-storage cutover"},
		{"RC.6 development build to stable tag", "v3.0.0-rc.6.dev.35.g0b3cb38", "v3.0.0", true, "fresh-storage cutover"},
		{"RC.7 to stable tag", "v3.0.0-rc.7", "v3.0.0", true, ""},
		{"development build skips rc", "v3.0.0-rc.3.dev.1.gabcdef0", "v3.0.0-rc.5.dev.1.gabcdef0", true, "immediately next RC"},
		{"development build rollback", "v3.0.0-rc.5.dev.1.gabcdef0", "v3.0.0-rc.4.dev.1.gabcdef0", true, "immediately next RC"},
		{"development build rollout unfinished", "v3.0.0-rc.5.dev.35.g0b3cb38", "v3.0.0-rc.5.dev.36.g311dcf2d", false, "rollout is complete"},
		{"malformed development suffix", "v3.0.0-rc.5", "v3.0.0-rc.5.dev.bad.gabcdef0", true, "invalid target RC"},
		{"skip", "v3.0.0-rc.1", "v3.0.0-rc.3", true, "immediately next RC"},
		{"downgrade", "v3.0.0-rc.2", "v3.0.0-rc.1", true, "immediately next RC"},
		{"different release line", "v3.0.0-rc.2", "v3.1.0-rc.1", true, "same release line"},
		{"source unknown", "latest", "v3.0.0-rc.2", true, "cannot verify source RC"},
		{"malformed target", "v3.0.0-rc.1", "v3.0.0-rc.02", true, "invalid target RC"},
		{"malformed RC suffix", "v3.0.0-rc.1", "v3.0.0-rc2", true, "invalid target RC"},
		{"unfinished rollout", "v3.0.0-rc.1", "v3.0.0-rc.2", false, "rollout is complete"},
		{"accepted target", "v3.0.0-rc.2", "v3.0.0-rc.2", false, ""},
		{"older RC to unverified stable tag", "v3.0.0-rc.2", "v3.0.0", true, "fresh-storage cutover"},
		{"non-RC change", "latest", "latest-new", true, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			sts := rcStatefulSet("ghcr.io/formancehq/ledger:"+tt.source, tt.converged)
			err := validateRCUpgrade(tt.target, sts)
			if tt.wantError == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tt.wantError)
			}
		})
	}
}

func TestValidateRCUpgradeUnknownImage(t *testing.T) {
	t.Parallel()

	require.NoError(t, validateRCUpgrade("v3.0.0-rc.2", nil))
	require.NoError(t, validateRCUpgrade("v3.0.0-rc.7", nil), "fresh clusters may start at schema 4")
	require.ErrorContains(t,
		validateRCUpgrade("v3.0.0-rc.2", rcStatefulSet("ghcr.io/formancehq/ledger@sha256:abc", true)),
		"cannot determine the running RC",
	)
	require.NoError(t,
		validateRCUpgrade("latest", rcStatefulSet("ghcr.io/formancehq/ledger@sha256:abc", true)),
	)
}

func TestReconcileRejectsSkippedRCBeforeChangingStatefulSet(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	cluster := newMinimalCluster()
	replicas := int32(3)
	cluster.Spec.Replicas = &replicas
	cluster.Spec.Image.Tag = "v3.0.0-rc.3"
	sts := controlledByCluster(rcStatefulSet("ghcr.io/formancehq/ledger:v3.0.0-rc.1", true), cluster)
	sts.Name = resourceName(cluster.Name)
	sts.Namespace = cluster.Namespace
	sts.CreationTimestamp = metav1.Now()
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, ledgerv1alpha1.AddToScheme(scheme))
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&ledgerv1alpha1.Cluster{}).
		WithObjects(cluster, sts).Build()
	r := &ClusterReconciler{Client: c, Scheme: scheme, OperatorVersion: "v3.0.0-rc.4"}
	key := types.NamespacedName{Name: cluster.Name, Namespace: cluster.Namespace}
	stsKey := types.NamespacedName{Name: sts.Name, Namespace: sts.Namespace}

	result, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
	require.NoError(t, err)
	require.Zero(t, result)
	require.NoError(t, c.Get(ctx, key, cluster))
	condition := meta.FindStatusCondition(cluster.Status.Conditions, "ConfigValid")
	require.NotNil(t, condition)
	require.Equal(t, metav1.ConditionFalse, condition.Status)
	require.Contains(t, condition.Message, "immediately next RC")
	require.Equal(t, "Error", cluster.Status.Phase)
	actual := &appsv1.StatefulSet{}
	require.NoError(t, c.Get(ctx, stsKey, actual))
	require.Equal(t, sts.Spec, actual.Spec)
	require.Equal(t, sts.ResourceVersion, actual.ResourceVersion)
}

func TestReconcileRejectsSigningSchemaUpgradeBeforeChangingStatefulSet(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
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
	require.Contains(t, condition.Message, "signing schema 4 requires a fresh cluster")
	actual := &appsv1.StatefulSet{}
	require.NoError(t, c.Get(ctx, stsKey, actual))
	require.Equal(t, sts.Spec, actual.Spec)
	require.Equal(t, sts.ResourceVersion, actual.ResourceVersion)
}

func TestReconcileCreatesRC7OnFreshStorageAfterRC6Stops(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	source := newMinimalCluster()
	source.Spec.Image.Tag = "v3.0.0-rc.6"
	source.Spec.Disabled = true
	sourceSTS := controlledByCluster(rcStatefulSet("ghcr.io/formancehq/ledger:v3.0.0-rc.6", true), source)
	sourceSTS.Name, sourceSTS.Namespace = resourceName(source.Name), source.Namespace
	sourceSTS.Spec.Replicas = new(int32(0))
	target := newMinimalCluster()
	target.Namespace = "rc7"
	target.Spec.ClusterID = "rc7"
	target.Spec.Image.Tag = "v3.0.0-rc.7"

	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, ledgerv1alpha1.AddToScheme(scheme))
	data := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name: "data-" + sourceSTS.Name + "-0", Namespace: source.Namespace,
	}}
	wal := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name: "wal-" + sourceSTS.Name + "-0", Namespace: source.Namespace,
	}}
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&ledgerv1alpha1.Cluster{}).
		WithObjects(source, sourceSTS, data, wal, target).Build()
	r := &ClusterReconciler{Client: c, Scheme: scheme, OperatorVersion: "v3.0.0-rc.7"}
	_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: target.Name, Namespace: target.Namespace}})
	require.NoError(t, err)

	actual := &appsv1.StatefulSet{}
	require.NoError(t, c.Get(ctx, types.NamespacedName{Name: sourceSTS.Name, Namespace: target.Namespace}, actual))
	imageTag, err := ledgerImageTag(actual)
	require.NoError(t, err)
	require.Equal(t, "v3.0.0-rc.7", imageTag)
	require.Len(t, actual.Spec.VolumeClaimTemplates, 2)
	require.NoError(t, c.Get(ctx, types.NamespacedName{Name: sourceSTS.Name, Namespace: source.Namespace}, actual))
	require.Zero(t, *actual.Spec.Replicas)
	for _, claim := range []*corev1.PersistentVolumeClaim{data, wal} {
		require.NoError(t, c.Get(ctx, types.NamespacedName{Name: claim.Name, Namespace: source.Namespace}, &corev1.PersistentVolumeClaim{}))
		require.True(t, apierrors.IsNotFound(c.Get(ctx, types.NamespacedName{Name: claim.Name, Namespace: target.Namespace}, &corev1.PersistentVolumeClaim{})))
	}
}

func TestReconcileRejectsSkippedRCWhenStatefulSetIsBeingRecreated(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	cluster := newMinimalCluster()
	replicas := int32(3)
	cluster.Spec.Replicas = &replicas
	cluster.Spec.Image.Tag = "v3.0.0-rc.3"
	orphan := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      resourceName(cluster.Name) + "-0",
			Namespace: cluster.Namespace,
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name: "ledger", Image: "ghcr.io/formancehq/ledger:v3.0.0-rc.1",
		}}},
	}
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, ledgerv1alpha1.AddToScheme(scheme))
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&ledgerv1alpha1.Cluster{}).
		WithObjects(cluster, orphan).Build()
	r := &ClusterReconciler{Client: c, Scheme: scheme, OperatorVersion: "v3.0.0-rc.4"} // New reconciler after orphan deletion.
	key := types.NamespacedName{Name: cluster.Name, Namespace: cluster.Namespace}
	stsKey := types.NamespacedName{Name: resourceName(cluster.Name), Namespace: cluster.Namespace}

	result, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
	require.NoError(t, err)
	require.Zero(t, result)
	require.NoError(t, c.Get(ctx, key, cluster))
	condition := meta.FindStatusCondition(cluster.Status.Conditions, "ConfigValid")
	require.NotNil(t, condition)
	require.Equal(t, metav1.ConditionFalse, condition.Status)
	require.Contains(t, condition.Message, "restore the source image tag first")
	require.Equal(t, "Error", cluster.Status.Phase)
	sts := &appsv1.StatefulSet{}
	require.Error(t, c.Get(ctx, stsKey, sts))

	cluster.Spec.Image.Tag = "v3.0.0-rc.1"
	require.NoError(t, c.Update(ctx, cluster))
	// An orphan Pod proves persisted cluster state may remain. Supply the
	// original backup key before recreating its StatefulSet.
	require.NoError(t, c.Create(ctx, fixtureBackupKeySecret(cluster)))
	_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
	require.NoError(t, err)
	require.NoError(t, c.Get(ctx, stsKey, sts))
	require.Equal(t, "ghcr.io/formancehq/ledger:v3.0.0-rc.1", sts.Spec.Template.Spec.Containers[0].Image)
}

func TestMissingStatefulSetWithPVCKeepsRCSourceUnknown(t *testing.T) {
	t.Parallel()

	cluster := newMinimalCluster()
	cluster.Spec.Image.Tag = "v3.0.0-rc.3"
	claim := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name: "wal-" + resourceName(cluster.Name) + "-0", Namespace: cluster.Namespace,
	}}
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, ledgerv1alpha1.AddToScheme(scheme))
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(claim).Build()
	r := &ClusterReconciler{Client: c, Scheme: scheme}

	require.ErrorContains(t, r.validateRCUpgradeWithoutStatefulSet(context.Background(), cluster), "cannot verify RC source")
}

func TestMissingStatefulSetWithPVCRejectsUnverifiableAlias(t *testing.T) {
	t.Parallel()
	cluster := newMinimalCluster()
	cluster.Spec.Image.Tag = "latest"
	claim := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name: "wal-" + resourceName(cluster.Name) + "-0", Namespace: cluster.Namespace,
	}}
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, ledgerv1alpha1.AddToScheme(scheme))
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(claim).Build()
	r := &ClusterReconciler{Client: c, Scheme: scheme}
	require.ErrorContains(t, r.validateRCUpgradeWithoutStatefulSet(t.Context(), cluster), "cannot verify RC source")
}

func TestMissingStatefulSetWithOrphanRC6PodRejectsAlias(t *testing.T) {
	t.Parallel()
	cluster := newMinimalCluster()
	cluster.Spec.Image.Tag = "latest"
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: resourceName(cluster.Name) + "-0", Namespace: cluster.Namespace,
	}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "ledger", Image: "ghcr.io/formancehq/ledger:v3.0.0-rc.6"}}}}
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, ledgerv1alpha1.AddToScheme(scheme))
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod).Build()
	r := &ClusterReconciler{Client: c, Scheme: scheme}
	require.ErrorContains(t, r.validateRCUpgradeWithoutStatefulSet(t.Context(), cluster), "retains another or unknown image")
}

func TestMissingStatefulSetWithMatchingAliasPodStillRejectsAlias(t *testing.T) {
	t.Parallel()
	cluster := newMinimalCluster()
	cluster.Spec.Image.Tag = "latest"
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: resourceName(cluster.Name) + "-0", Namespace: cluster.Namespace,
	}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "ledger", Image: "ghcr.io/formancehq/ledger:latest"}}}}
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, ledgerv1alpha1.AddToScheme(scheme))
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod).Build()
	r := &ClusterReconciler{Client: c, Scheme: scheme}
	require.ErrorContains(t, r.validateRCUpgradeWithoutStatefulSet(t.Context(), cluster), "cannot verify image identity")
}

func TestMissingStatefulSetWithHostPathRejectsUnverifiableAlias(t *testing.T) {
	t.Parallel()
	cluster := newMinimalCluster()
	cluster.Spec.Image.Tag = "latest"
	cluster.Spec.Persistence.WAL.HostPath = &ledgerv1alpha1.HostPathVolumeSpec{Path: "/var/lib/ledger/wal"}
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, ledgerv1alpha1.AddToScheme(scheme))
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	r := &ClusterReconciler{Client: c, Scheme: scheme}
	require.ErrorContains(t, r.validateRCUpgradeWithoutStatefulSet(t.Context(), cluster), "unverifiable image")
}

func TestReconcileRejectsUnknownHostPathSourceForRC7(t *testing.T) {
	t.Parallel()
	for _, target := range []string{"v3.0.0-rc.7", "v3.0.0-rc.7.dev.1.g311dcf2d"} {
		t.Run(target, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			cluster := newMinimalCluster()
			cluster.Spec.Image.Tag = target
			cluster.Spec.Persistence.WAL.HostPath = &ledgerv1alpha1.HostPathVolumeSpec{Path: "/var/lib/ledger/wal"}
			scheme := runtime.NewScheme()
			require.NoError(t, clientgoscheme.AddToScheme(scheme))
			require.NoError(t, ledgerv1alpha1.AddToScheme(scheme))
			c := fake.NewClientBuilder().WithScheme(scheme).
				WithStatusSubresource(&ledgerv1alpha1.Cluster{}).
				WithObjects(cluster).Build()
			r := &ClusterReconciler{Client: c, Scheme: scheme, OperatorVersion: "v3.0.0-rc.7"}
			key := types.NamespacedName{Name: cluster.Name, Namespace: cluster.Namespace}
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			require.NoError(t, err)
			require.NoError(t, c.Get(ctx, key, cluster))
			condition := meta.FindStatusCondition(cluster.Status.Conditions, "ConfigValid")
			require.NotNil(t, condition)
			require.Equal(t, metav1.ConditionFalse, condition.Status)
			require.Contains(t, condition.Message, "cannot establish fresh hostPath storage")
			stsKey := types.NamespacedName{Name: resourceName(cluster.Name), Namespace: cluster.Namespace}
			require.True(t, apierrors.IsNotFound(c.Get(ctx, stsKey, &appsv1.StatefulSet{})))
		})
	}
}

func TestRCVolumeClaimRecreationWaitsForRollout(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	cluster := newMinimalCluster()
	cluster.Spec.Image.Repository = "ghcr.io/formancehq/ledger"
	cluster.Spec.Image.Tag = "v3.0.0-rc.2"
	applyDefaults(cluster)
	old := cluster.DeepCopy()
	old.Spec.Image.Tag = "v3.0.0-rc.1"
	sts := rcStatefulSet("ghcr.io/formancehq/ledger:v3.0.0-rc.1", true)
	sts.Spec = buildStatefulSetSpec(old, "old", nil, "disabled")
	// An extra legacy template is the remaining name-drift case after
	// WAL/data backend changes became immutable.
	sts.Spec.VolumeClaimTemplates = append(sts.Spec.VolumeClaimTemplates, corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "legacy"}})
	sts.Name = resourceName(cluster.Name)
	sts.Namespace = cluster.Namespace
	sts.CreationTimestamp = metav1.Now()
	controlledByCluster(sts, cluster)
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, ledgerv1alpha1.AddToScheme(scheme))
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&appsv1.StatefulSet{}).
		WithObjects(sts).Build()
	r := &ClusterReconciler{Client: c, Scheme: scheme}
	key := types.NamespacedName{Name: sts.Name, Namespace: sts.Namespace}

	// The volume templates differ, but the first pass must publish rc.2
	// without orphaning the rc.1 Pods.
	_, err := r.reconcileStatefulSetWithExec(ctx, cluster, "hash", nil, nil)
	require.NoError(t, err)
	require.NoError(t, c.Get(ctx, key, sts))
	require.Equal(t, "ghcr.io/formancehq/ledger:v3.0.0-rc.2", sts.Spec.Template.Spec.Containers[0].Image)
	require.Len(t, sts.Spec.VolumeClaimTemplates, 3)
	require.Equal(t, "wal", sts.Spec.VolumeClaimTemplates[0].Name)
	require.Equal(t, "data", sts.Spec.VolumeClaimTemplates[1].Name)

	// An interrupted mixed-image rollout must not delete the StatefulSet.
	sts.Status.ObservedGeneration = sts.Generation
	sts.Status.UpdatedReplicas = 2
	sts.Status.ReadyReplicas = 2
	require.NoError(t, c.Status().Update(ctx, sts))
	r = &ClusterReconciler{Client: c, Scheme: scheme} // Restart the controller.
	_, err = r.reconcileStatefulSetWithExec(ctx, cluster, "hash", nil, nil)
	require.NoError(t, err)
	require.NoError(t, c.Get(ctx, key, sts))
	require.Equal(t, "ghcr.io/formancehq/ledger:v3.0.0-rc.2", sts.Spec.Template.Spec.Containers[0].Image)

	// Only after all Pods use rc.2 may the volume-template path orphan them.
	sts.Status.ObservedGeneration = sts.Generation
	sts.Status.UpdatedReplicas = 3
	sts.Status.ReadyReplicas = 3
	require.NoError(t, c.Status().Update(ctx, sts))
	_, err = r.reconcileStatefulSetWithExec(ctx, cluster, "hash", nil, nil)
	require.NoError(t, err)
	require.True(t, apierrors.IsNotFound(c.Get(ctx, key, sts)))
}
