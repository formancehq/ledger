package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	kubernetesfake "k8s.io/client-go/kubernetes/fake"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	clientgotesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

var testStopVersions = []string{"v3.0.0-rc.4", "v3.0.0-rc.5", "v3.0.0-rc.6", "v3.0.0-rc.7"}

func TestCrossesFreshStorageBoundary(t *testing.T) {
	t.Parallel()
	require.True(t, crossesFreshStorageBoundary("v3.0.0-rc.6", "v3.0.0-rc.7"))
	require.True(t, crossesFreshStorageBoundary("v3.0.0-rc.6", "v3.0.0-rc.7.dev.1.gabcdef0"))
	require.True(t, crossesFreshStorageBoundary("v3.0.0-rc.4", "v3.0.0-rc.7"))
	require.False(t, crossesFreshStorageBoundary("v3.0.0-rc.7", "v3.0.0-rc.8"))
	require.False(t, crossesFreshStorageBoundary("v3.0.0-rc.5", "v3.0.0-rc.6"))
	require.False(t, crossesFreshStorageBoundary("v3.0.0-rc.5", "latest"))
}

func TestPersistedUpgradeCannotResumeAcrossFreshStorageBoundary(t *testing.T) {
	t.Parallel()
	for _, target := range []string{"v3.0.0-rc.7", "v3.0.0-rc.7.dev.1.gabcdef0"} {
		t.Run(target, func(t *testing.T) {
			t.Parallel()
			cluster := newMinimalCluster()
			cluster.Spec.Image.Tag = target
			cluster.Status.Upgrade = &ledgerv1alpha1.ClusterUpgradeStatus{
				Source: "v3.0.0-rc.6", Target: target, Phase: "Adopting",
			}
			proceed, _, err := (&stoppedUpgradeReconciler{}).reconcile(t.Context(), cluster, nil, stoppedUpgradeClaimLifecycle{})
			require.False(t, proceed)
			require.ErrorContains(t, err, "requires new WAL and data volumes")
		})
	}
}

func TestFirstReconciliationRejectsRC7DevelopmentImageOnExistingVolumes(t *testing.T) {
	t.Parallel()
	cluster := newMinimalCluster()
	cluster.Spec.Image.Tag = "v3.0.0-rc.7.dev.1.gabcdef0"
	sts := rcStatefulSet("ledger:v3.0.0-rc.6", true)
	proceed, _, err := (&ClusterReconciler{stopVersions: testStopVersions}).reconcileRequiredUpgrade(t.Context(), cluster, sts)
	require.False(t, proceed)
	require.ErrorContains(t, err, "requires new WAL and data volumes")
	require.Nil(t, cluster.Status.Upgrade)
}

func TestMandatoryStopVersionBoundary(t *testing.T) {
	t.Parallel()
	require.False(t, requiresStoppedUpgrade("v3.0.0-rc.2", "v3.0.0-rc.3", mandatoryStopVersions), "rc.3 must remain rolling")
	require.True(t, requiresStoppedUpgrade("v3.0.0-rc.3", "v3.0.0-rc.4", mandatoryStopVersions), "rc.4 must stop rc.3 voters before native payloads and KV orders")
	require.True(t, requiresStoppedUpgrade("v3.0.0-rc.4", "v3.0.0-rc.5", mandatoryStopVersions), "rc.5 must stop rc.4 voters before peer port, schema, controls, aggregate and forwarded-order apply changes")
	require.True(t, requiresStoppedUpgrade("v3.0.0-rc.5", "v3.0.0-rc.6", mandatoryStopVersions), "rc.6 must stop older restore-mode servers before removing ValidateRestore")
	require.True(t, requiresStoppedUpgrade("v3.0.0-rc.6", "v3.0.0-rc.7", mandatoryStopVersions), "rc.7 requires fresh storage before checkpoint orders or index controller identities are proposed")
	require.True(t, requiresPinnedUpgradeTarget("v3.0.0-rc.2", "latest", mandatoryStopVersions), "a moving tag could cross the rc.4 boundary")
	require.True(t, requiresPinnedUpgradeTarget("v3.0.0-rc.3", "latest", mandatoryStopVersions), "an opaque target cannot prove whether it crosses the rc.4 boundary")
	require.True(t, requiresStoppedUpgrade("v3.0.0-rc.4", "v3.0.0-rc.5", mandatoryStopVersions), "rc.5 must stop rc.4 voters before changing the peer port and aggregate totals")
	require.True(t, requiresPinnedUpgradeTarget("v3.0.0-rc.4", "latest", mandatoryStopVersions), "a moving tag could cross the rc.5 boundary")
	require.True(t, requiresPinnedUpgradeTarget("v3.0.0-rc.5", "latest", mandatoryStopVersions), "a moving tag could cross the rc.6 boundary")
	require.True(t, requiresPinnedUpgradeTarget("v3.0.0-rc.6", "latest", mandatoryStopVersions), "a moving tag could cross the rc.7 boundary")
	for _, tt := range []struct {
		source, target string
		stop           bool
	}{
		{"v3.0.0-rc.1", "v3.0.0-rc.2", false},
		{"v3.0.0-rc.2", "v3.0.0-rc.3", false},
		{"v3.0.0-rc.1", "v3.0.0-rc.3", false}, // Admission still rejects the RC jump.
		{"v3.0.0-rc.3", "v3.0.0-rc.4", true},
		{"v3.0.0-rc.4", "v3.0.0-rc.5", true},
		{"v3.0.0-rc.4.dev.1.gabcdef0", "v3.0.0-rc.5.dev.1.gabcdef0", true},
		{"v3.0.0-rc.5.dev.35.g0b3cb38", "v3.0.0-rc.5.dev.36.g311dcf2d", false},
		{"v3.0.0-rc.5.dev.35.g0b3cb38", "v3.0.0-rc.5", false},
		{"v3.0.0-rc.4", "v3.0.0-rc.4.dev.1.gabcdef0", false},
		{"v3.0.0-rc.5", "v3.0.0-rc.6", true},
		{"v3.0.0-rc.6", "v3.0.0-rc.7", true},
		{"v3.0.0-rc.2", "v3.0.0-rc.4", true}, // Selection crosses the boundary; admission still rejects the RC jump.
		{"v3.0.0-rc.3", "v3.0.0-rc.3", false},
		{"v3.0.0-rc.4", "v3.0.0-rc.3", false},
		{"latest", "v3.0.0-rc.4", false},
		{"latest", "v3.0.0-rc.5", false},
		{"latest", "v3.0.0-rc.6", false},
	} {
		require.Equal(t, tt.stop, requiresStoppedUpgrade(tt.source, tt.target, testStopVersions), "%s -> %s", tt.source, tt.target)
	}
	require.True(t, requiresPinnedUpgradeTarget("v3.0.0-rc.3", "latest", testStopVersions))
	require.True(t, requiresPinnedUpgradeTarget("v3.0.0-rc.3", "3.0.0-rc.4", testStopVersions))
	require.True(t, requiresPinnedUpgradeTarget("v3.0.0-rc.4", "latest", testStopVersions))
	require.True(t, requiresPinnedUpgradeTarget("v3.0.0-rc.5", "latest", testStopVersions))
	require.True(t, requiresPinnedUpgradeTarget("v3.0.0-rc.6", "latest", testStopVersions))
	require.False(t, requiresPinnedUpgradeTarget("v3.0.0-rc.7", "latest", testStopVersions))
	for _, tt := range []struct {
		source, target string
		block          bool
	}{
		{"latest", "v3.0.0", true},
		{"", "v3.0.0", true}, // Digest or unreadable source image.
		{"latest", "v3.0.0-rc.4", true},
		{"latest", "v3.0.0-rc.5", true},
		{"latest", "v3.0.0-rc.3", false},
		{"latest", "latest", false},
		{"latest", "main", false},
		{"v3.0.0-rc.3", "v3.0.0", false},
	} {
		require.Equal(t, tt.block, requiresIdentifiedUpgradeSource(tt.source, tt.target, testStopVersions), "%q -> %q", tt.source, tt.target)
	}
}

func TestStoppedUpgradeRepairsDependenciesBeforeWorkloadGate(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cluster := newMinimalCluster()
	cluster.UID = types.UID("cluster-uid")
	cluster.Spec.Image.Tag = "v3.0.0-rc.4"
	cluster.Spec.TLS = &ledgerv1alpha1.TLSConfig{Enabled: true}
	cluster.Spec.Auth = &ledgerv1alpha1.AuthorizationConfig{Enabled: new(bool)}
	*cluster.Spec.Auth.Enabled = true
	cluster.Labels = map[string]string{"tier": "gold"}
	cluster.Spec.Replicas = new(int32(1))
	applyDefaults(cluster)
	cluster.Status.Upgrade = &ledgerv1alpha1.ClusterUpgradeStatus{
		Source: "v3.0.0-rc.3", Target: cluster.Spec.Image.Tag,
		StatefulSetUID: "old-sts", TargetSpecHash: computePodSpecHash(&cluster.Spec, false),
		ExpectedReplicas: 1, DrainEpoch: "upgrade-epoch", Phase: "Preflighting",
	}
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, ledgerv1alpha1.AddToScheme(scheme))
	cred := matchingCredentials("test-cred", cluster.Labels, true, cluster.Namespace, "test-cred-secret")
	keySecret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "test-cred-secret", Namespace: cluster.Namespace}, Data: map[string][]byte{"pubkey.hex": []byte("deadbeef"), "key-id": []byte("kid-123")}}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(cluster).WithObjects(cluster, cred, keySecret).Build()
	r := &ClusterReconciler{Client: c, Scheme: scheme, OperatorVersion: "v3.0.0-rc.4"}
	key := types.NamespacedName{Name: cluster.Name, Namespace: cluster.Namespace}

	for attempt := range 2 {
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
		require.ErrorContains(t, err, "source StatefulSet disappeared before drain preflight")

		svc := &corev1.Service{}
		require.NoError(t, c.Get(ctx, types.NamespacedName{Name: headlessServiceName(cluster.Name), Namespace: cluster.Namespace}, svc))
		require.Equal(t, corev1.ClusterIPNone, svc.Spec.ClusterIP)
		secret := &corev1.Secret{}
		require.NoError(t, c.Get(ctx, types.NamespacedName{Name: clusterSecretName(cluster.Name), Namespace: cluster.Namespace}, secret))
		require.NotEmpty(t, secret.Data[clusterSecretKey])
		sa := &corev1.ServiceAccount{}
		require.NoError(t, c.Get(ctx, types.NamespacedName{Name: serviceAccountName(cluster), Namespace: cluster.Namespace}, sa))
		cm := &corev1.ConfigMap{}
		require.NoError(t, c.Get(ctx, types.NamespacedName{Name: authKeysConfigMapName(cluster.Name), Namespace: cluster.Namespace}, cm))
		require.Contains(t, cm.Data["auth-keys.json"], "kid-123")
		sts := &appsv1.StatefulSet{}
		require.True(t, apierrors.IsNotFound(c.Get(ctx, types.NamespacedName{Name: resourceName(cluster.Name), Namespace: cluster.Namespace}, sts)))

		if attempt == 0 {
			require.NoError(t, c.Delete(ctx, svc))
			require.NoError(t, c.Delete(ctx, secret))
			require.NoError(t, c.Delete(ctx, sa))
			require.NoError(t, c.Delete(ctx, cm))
		}
	}

	// A stopped upgrade repairs the headless DNS dependency even after it is
	// deleted externally.
	_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
	require.ErrorContains(t, err, "source StatefulSet disappeared before drain preflight")
	require.NoError(t, c.Get(ctx, types.NamespacedName{Name: headlessServiceName(cluster.Name), Namespace: cluster.Namespace}, &corev1.Service{}))

	// An existing Pod may still mount the ConfigMap after Credentials stop
	// matching. The stopped-upgrade repair pass must not delete it.
	require.NoError(t, c.Get(ctx, types.NamespacedName{Name: cred.Name}, cred))
	cred.Spec.Selector.MatchLabels = map[string]string{"tier": "silver"}
	require.NoError(t, c.Update(ctx, cred))
	_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
	require.ErrorContains(t, err, "source StatefulSet disappeared before drain preflight")
	require.NoError(t, c.Get(ctx, types.NamespacedName{Name: authKeysConfigMapName(cluster.Name), Namespace: cluster.Namespace}, &corev1.ConfigMap{}))
}

// rc5OperatorCredentialScopes is the operator Credentials scope list that
// ledger-operator v3.0.0-rc.5 wrote. An rc.5 server rejects any token that
// claims a scope outside this allowlist for the operator key, including the
// ledger:ReadIndexes and ledger:WriteIndexes scopes added later.
var rc5OperatorCredentialScopes = []string{
	"ledger:ReadLedger",
	"ledger:ReadAudit",
	"ledger:ReadAccount",
	"ledger:WriteLedger",
	"ledger:WriteMetadata",
	"ledger:ReadOps",
	"ledger:WriteOps",
	"ledger:ReadCluster",
	"ledger:WriteCluster",
}

// A Cluster held by the stop gate must still converge its operator
// Credentials. Before this ordering, the gate returned first and the
// Credentials kept the source release's scopes for the whole upgrade.
func TestStoppedUpgradeConvergesOperatorCredentialsBeforeWorkloadGate(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cluster := newMinimalCluster()
	cluster.UID = types.UID("cluster-uid")
	cluster.Spec.Image.Tag = "v3.0.0-rc.6"
	cluster.Spec.TLS = &ledgerv1alpha1.TLSConfig{Enabled: true}
	cluster.Spec.Auth = &ledgerv1alpha1.AuthorizationConfig{Enabled: new(true)}
	cluster.Spec.Replicas = new(int32(1))
	applyDefaults(cluster)
	cluster.Labels = map[string]string{labelOperatorCredential: operatorCredentialsSelectorValue(cluster)}
	cluster.Status.Upgrade = &ledgerv1alpha1.ClusterUpgradeStatus{
		Source: "v3.0.0-rc.5", Target: cluster.Spec.Image.Tag,
		StatefulSetUID: "old-sts", TargetSpecHash: computePodSpecHash(&cluster.Spec, false),
		ExpectedReplicas: 1, DrainEpoch: "upgrade-epoch", Phase: "Preflighting",
	}
	rc5Credentials := &ledgerv1alpha1.Credentials{
		ObjectMeta: metav1.ObjectMeta{
			Name:        operatorCredentialsName(cluster),
			Labels:      map[string]string{labelManagedBy: "ledger-operator", labelOperatorCredential: operatorCredentialsSelectorValue(cluster)},
			Annotations: map[string]string{annotationOperatorCluster: cluster.Namespace + "/" + cluster.Name},
		},
		Spec: ledgerv1alpha1.CredentialsSpec{
			Scopes:   slices.Clone(rc5OperatorCredentialScopes),
			Selector: metav1.LabelSelector{MatchLabels: map[string]string{labelOperatorCredential: operatorCredentialsSelectorValue(cluster)}},
		},
	}
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, ledgerv1alpha1.AddToScheme(scheme))
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(cluster).WithObjects(cluster, rc5Credentials).Build()
	r := &ClusterReconciler{Client: c, Scheme: scheme, OperatorVersion: "v3.0.0-rc.6"}

	_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: cluster.Name, Namespace: cluster.Namespace}})
	require.ErrorContains(t, err, "source StatefulSet disappeared before drain preflight", "the stop gate must still hold the workload")

	credentials := &ledgerv1alpha1.Credentials{}
	require.NoError(t, c.Get(ctx, types.NamespacedName{Name: operatorCredentialsName(cluster)}, credentials))
	require.Equal(t, operatorCredentialScopes, credentials.Spec.Scopes)
	require.True(t, apierrors.IsNotFound(c.Get(ctx, types.NamespacedName{Name: resourceName(cluster.Name), Namespace: cluster.Namespace}, &appsv1.StatefulSet{})))
}

// A Credentials refresh failure before the stop gate must not stall an
// in-progress upgrade: the gate still runs and the Credentials stay untouched.
func TestStoppedUpgradeGateRunsWhenOperatorCredentialsRefreshFails(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cluster := newMinimalCluster()
	cluster.UID = types.UID("cluster-uid")
	cluster.Spec.Image.Tag = "v3.0.0-rc.6"
	cluster.Spec.TLS = &ledgerv1alpha1.TLSConfig{Enabled: true}
	cluster.Spec.Auth = &ledgerv1alpha1.AuthorizationConfig{Enabled: new(true)}
	cluster.Spec.Replicas = new(int32(1))
	applyDefaults(cluster)
	cluster.Labels = map[string]string{labelOperatorCredential: operatorCredentialsSelectorValue(cluster)}
	cluster.Status.Upgrade = &ledgerv1alpha1.ClusterUpgradeStatus{
		Source: "v3.0.0-rc.5", Target: cluster.Spec.Image.Tag,
		StatefulSetUID: "old-sts", TargetSpecHash: computePodSpecHash(&cluster.Spec, false),
		ExpectedReplicas: 1, DrainEpoch: "upgrade-epoch", Phase: "Preflighting",
	}
	// Same name, but not owned by this Cluster: the refresh fails every time.
	foreignCredentials := &ledgerv1alpha1.Credentials{
		ObjectMeta: metav1.ObjectMeta{Name: operatorCredentialsName(cluster)},
		Spec: ledgerv1alpha1.CredentialsSpec{
			Scopes:   slices.Clone(rc5OperatorCredentialScopes),
			Selector: metav1.LabelSelector{MatchLabels: map[string]string{"app": "other"}},
		},
	}
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, ledgerv1alpha1.AddToScheme(scheme))
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(cluster).WithObjects(cluster, foreignCredentials).Build()
	recorder := record.NewFakeRecorder(8)
	r := &ClusterReconciler{Client: c, Scheme: scheme, OperatorVersion: "v3.0.0-rc.6", Recorder: recorder}

	_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: cluster.Name, Namespace: cluster.Namespace}})
	require.ErrorContains(t, err, "source StatefulSet disappeared before drain preflight", "the stop gate must run despite the Credentials error")
	require.NotContains(t, err.Error(), "not owned by Cluster")
	select {
	case event := <-recorder.Events:
		require.Contains(t, event, "OperatorCredentialsRefreshFailed")
	default:
		t.Fatal("the Credentials refresh failure emitted no event")
	}

	credentials := &ledgerv1alpha1.Credentials{}
	require.NoError(t, c.Get(ctx, types.NamespacedName{Name: operatorCredentialsName(cluster)}, credentials))
	require.Equal(t, rc5OperatorCredentialScopes, credentials.Spec.Scopes, "a foreign Credentials must not be rewritten")
}

func TestStoppedUpgradeRejectsUnidentifiedSource(t *testing.T) {
	t.Parallel()
	for _, image := range []string{
		"ghcr.io/formancehq/ledger:latest",
		"ghcr.io/formancehq/ledger@sha256:abc",
	} {
		cluster := newMinimalCluster()
		cluster.Spec.Image.Tag = "v3.0.0"
		sts := rcStatefulSet(image, true)
		r := &ClusterReconciler{stopVersions: testStopVersions}
		proceed, _, err := r.reconcileRequiredUpgrade(t.Context(), cluster, sts)
		require.False(t, proceed, image)
		require.ErrorContains(t, err, "run a canonical version tag first", image)
		require.Nil(t, cluster.Status.Upgrade, image)
	}
}

func TestStoppedUpgradeWaitsForAnnotatedDrain(t *testing.T) {
	t.Parallel()
	cluster := newMinimalCluster()
	cluster.Spec.Image.Tag = "v3.0.0-rc.4"
	cluster.Annotations = map[string]string{ClusterDrainAnnotation: "true"}
	sts := rcStatefulSet("ghcr.io/formancehq/ledger:v3.0.0-rc.3", true)
	r := &ClusterReconciler{stopVersions: testStopVersions}
	proceed, _, err := r.reconcileRequiredUpgrade(t.Context(), cluster, sts)
	require.False(t, proceed)
	require.ErrorContains(t, err, "finish the annotated drain")
	require.Nil(t, cluster.Status.Upgrade)
}

func TestStoppedUpgradeDrainsPendingScaleDownCleanup(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cluster := newMinimalCluster()
	cluster.UID = types.UID("cluster-uid")
	cluster.Spec.Image.Tag = "v3.0.0-rc.4"
	cluster.Spec.Replicas = new(int32(1))
	cluster.Spec.Persistence.RetentionPolicy = &ledgerv1alpha1.RetentionPolicySpec{WhenScaled: "Delete"}
	applyDefaults(cluster)
	sts := rcStatefulSet("ledger:v3.0.0-rc.3", true)
	sts.Name, sts.Namespace, sts.UID = resourceName(cluster.Name), cluster.Namespace, types.UID("source-sts")
	sts.Spec.Replicas = new(int32(1))
	sts.Status.UpdatedReplicas, sts.Status.ReadyReplicas = 1, 1
	sts.Spec.Selector = &metav1.LabelSelector{MatchLabels: map[string]string{"app.kubernetes.io/instance": cluster.Name, "app.kubernetes.io/name": "ledger"}}
	sts.Spec.VolumeClaimTemplates = []corev1.PersistentVolumeClaim{{ObjectMeta: metav1.ObjectMeta{Name: "wal"}}, {ObjectMeta: metav1.ObjectMeta{Name: "data"}}}
	claim := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name: "wal-" + sts.Name + "-2", Namespace: cluster.Namespace,
		UID: "removed-claim", ResourceVersion: "1",
		OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "StatefulSet", Name: sts.Name, UID: sts.UID}},
	}}
	plan := scaleDownPVCPlan{Version: 1, ClusterUID: cluster.UID, StatefulSetUID: sts.UID, From: 3, To: 1,
		Claims: []scaleDownPVCClaim{{Name: claim.Name, Ordinal: 2, Volume: "wal", UID: claim.UID, InitialResourceVersion: claim.ResourceVersion}},
	}
	encoded, err := json.Marshal(plan)
	require.NoError(t, err)
	sts.Annotations = map[string]string{annotationScaleDownPVCFrom: "3", annotationScaleDownPVCPlan: string(encoded)}
	sts.Spec.PersistentVolumeClaimRetentionPolicy = &appsv1.StatefulSetPersistentVolumeClaimRetentionPolicy{WhenDeleted: appsv1.RetainPersistentVolumeClaimRetentionPolicyType, WhenScaled: appsv1.DeletePersistentVolumeClaimRetentionPolicyType}
	sts.OwnerReferences = []metav1.OwnerReference{{APIVersion: "ledger.formance.com/v1alpha1", Kind: "Cluster", Name: cluster.Name, UID: cluster.UID, Controller: new(true)}}
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, ledgerv1alpha1.AddToScheme(scheme))
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(cluster, sts).WithObjects(cluster, sts).Build()
	clientset := kubernetesfake.NewSimpleClientset(claim)
	failCleanup := true
	clientset.PrependReactor("delete", "persistentvolumeclaims", func(clientgotesting.Action) (bool, runtime.Object, error) {
		if failCleanup {
			return true, nil, errors.New("injected scale-down PVC deletion failure")
		}

		return false, nil, nil
	})
	r := &ClusterReconciler{Client: c, Scheme: scheme, Clientset: clientset, stopVersions: testStopVersions, OperatorVersion: "v3.0.0-rc.4"}
	_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: cluster.Name, Namespace: cluster.Namespace}})
	require.ErrorContains(t, err, "injected scale-down PVC deletion failure")
	require.NoError(t, c.Get(ctx, types.NamespacedName{Name: sts.Name, Namespace: sts.Namespace}, sts))
	require.Equal(t, "3", sts.Annotations[annotationScaleDownPVCFrom])
	require.Equal(t, string(encoded), sts.Annotations[annotationScaleDownPVCPlan])
	require.Nil(t, cluster.Status.Upgrade)
	failCleanup = false
	_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: cluster.Name, Namespace: cluster.Namespace}})
	require.ErrorContains(t, err, "required upgrade PVC")
	require.NoError(t, c.Get(ctx, types.NamespacedName{Name: sts.Name, Namespace: sts.Namespace}, sts))
	require.NotContains(t, sts.Annotations, annotationScaleDownPVCFrom)
	require.NotContains(t, sts.Annotations, annotationScaleDownPVCPlan)
	_, err = clientset.CoreV1().PersistentVolumeClaims(cluster.Namespace).Get(ctx, claim.Name, metav1.GetOptions{})
	require.True(t, apierrors.IsNotFound(err))
}

func TestStoppedUpgradePreservesAuthKeysWithUnresolvedCredentials(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cluster := authEnabledCluster("test", "default", map[string]string{"tier": "gold"})
	*cluster.Spec.Auth.Enabled = false
	cred := matchingCredentials("test-cred", cluster.Labels, false, "", "")
	cm := existingAuthKeysConfigMap(cluster.Name, cluster.Namespace)
	c := fake.NewClientBuilder().WithScheme(authKeysScheme(t)).WithObjects(cred, cm).Build()
	r := &ClusterReconciler{Client: c}

	_, pending, err := r.reconcileAuthKeysWithDeletion(ctx, cluster, false)
	require.NoError(t, err)
	require.False(t, pending.pending())
	key := types.NamespacedName{Name: cm.Name, Namespace: cm.Namespace}
	require.NoError(t, c.Get(ctx, key, &corev1.ConfigMap{}), "active upgrade must keep a ConfigMap still mounted by source Pods")

	_, pending, err = r.reconcileAuthKeysWithDeletion(ctx, cluster, true)
	require.NoError(t, err)
	require.False(t, pending.pending())
	require.True(t, apierrors.IsNotFound(c.Get(ctx, key, &corev1.ConfigMap{})), "ordinary reconciliation may remove the stale ConfigMap")
}

func TestStoppedUpgradeWaitsForOldPodsAndRetainsClaim(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cluster := newMinimalCluster()
	cluster.UID = types.UID("cluster-uid")
	cluster.Spec.Image.Tag = "v3.0.0-rc.4"
	cluster.Spec.Replicas = new(int32(1))
	cluster.Spec.Persistence.WAL.Size = resource.MustParse("4Gi")
	cluster.Spec.Persistence.RetentionPolicy = &ledgerv1alpha1.RetentionPolicySpec{WhenDeleted: "Delete", WhenScaled: "Delete"}
	sts := rcStatefulSet("ghcr.io/formancehq/ledger:v3.0.0-rc.3", true)
	sts.Name, sts.Namespace, sts.UID = resourceName(cluster.Name), cluster.Namespace, types.UID("old-sts")
	sts.Generation = 1
	sts.OwnerReferences = []metav1.OwnerReference{{APIVersion: "ledger.formance.com/v1alpha1", Kind: "Cluster", Name: cluster.Name, UID: cluster.UID, Controller: new(true)}}
	sts.Spec.Replicas = new(int32(1))
	sts.Spec.Template.Spec.Containers[0].Ports = []corev1.ContainerPort{{Name: "grpc", ContainerPort: 8888, Protocol: corev1.ProtocolTCP}}
	sts.Spec.VolumeClaimTemplates = []corev1.PersistentVolumeClaim{{ObjectMeta: metav1.ObjectMeta{Name: "wal"}}, {ObjectMeta: metav1.ObjectMeta{Name: "data"}}}
	sts.Spec.PersistentVolumeClaimRetentionPolicy = &appsv1.StatefulSetPersistentVolumeClaimRetentionPolicy{WhenDeleted: appsv1.DeletePersistentVolumeClaimRetentionPolicyType, WhenScaled: appsv1.DeletePersistentVolumeClaimRetentionPolicyType}
	sts.Status.ObservedGeneration = 0
	claimName := "wal-" + sts.Name + "-0"
	claim := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: claimName, Namespace: cluster.Namespace, UID: types.UID("claim-uid"), OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "StatefulSet", Name: sts.Name, UID: sts.UID}}}, Spec: corev1.PersistentVolumeClaimSpec{VolumeName: "pv-1"}, Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound}}
	pv := &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pv-1", UID: types.UID("pv-uid")}, Spec: corev1.PersistentVolumeSpec{ClaimRef: &corev1.ObjectReference{Name: claimName, Namespace: cluster.Namespace, UID: claim.UID}}, Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeBound}}
	dataClaimName := "data-" + sts.Name + "-0"
	dataClaim := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: dataClaimName, Namespace: cluster.Namespace, UID: types.UID("data-claim-uid")}, Spec: corev1.PersistentVolumeClaimSpec{VolumeName: "pv-2"}, Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound}}
	dataPV := &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pv-2", UID: types.UID("data-pv-uid")}, Spec: corev1.PersistentVolumeSpec{ClaimRef: &corev1.ObjectReference{Name: dataClaimName, Namespace: cluster.Namespace, UID: dataClaim.UID}}, Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeBound}}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: sts.Name + "-0", Namespace: cluster.Namespace, UID: types.UID("old-pod")}}
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, ledgerv1alpha1.AddToScheme(scheme))
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(cluster, sts).WithObjects(cluster, sts, claim, pv, dataClaim, dataPV, pod).Build()
	clientset := kubernetesfake.NewSimpleClientset()
	activeSts := sts
	clientset.PrependReactor("get", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
		get := action.(clientgotesting.GetAction)

		return true, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name: get.GetName(), Namespace: action.GetNamespace(),
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "StatefulSet", Name: activeSts.Name, UID: activeSts.UID, Controller: new(true)}},
		}}, nil
	})
	r := &ClusterReconciler{Client: c, Scheme: scheme, Config: &rest.Config{}, Clientset: clientset, stopVersions: testStopVersions}
	drained := false
	released := false
	durable := false
	var commands []string
	exec := func(_ context.Context, config *rest.Config, clients kubernetes.Interface, _, pod, _ string, command []string) (*execResult, error) {
		require.Same(t, r.Config, config)
		require.Same(t, r.Clientset, clients)
		cmd := command[len(command)-1]
		commands = append(commands, cmd)
		// Source Pods loaded their key allowlist at startup, possibly from
		// the rc.5 operator Credentials. A token that claims any later scope
		// fails the drain preflight and deadlocks the upgrade.
		requireTokenScopesWithin(t, cmd, rc5OperatorCredentialScopes)
		switch {
		case strings.Contains(cmd, "'begin-drain'"):
			require.Equal(t, []string{"ledger:WriteCluster"}, tokenScopes(t, cmd))
			drained = true

			return &execResult{Stdout: `{"cutoffIndex":"12","members":["1"]}`}, nil
		case strings.Contains(cmd, "'end-drain'"):
			require.Equal(t, []string{"ledger:WriteCluster"}, tokenScopes(t, cmd))
			if !drained && !released {
				return nil, errors.New("drain was not active")
			}
			drained, released = false, true

			return &execResult{Stdout: `{"releaseIndex":"13","members":["1"]}`}, nil
		case strings.Contains(cmd, "'drain-status'"):
			require.Equal(t, []string{"ledger:ReadCluster"}, tokenScopes(t, cmd))
			epoch, index, releaseIndex, persisted := "", "0", "0", "11"
			if drained {
				epoch, index = cluster.Status.Upgrade.DrainEpoch, "12"
			}
			if released {
				releaseIndex = "13"
			}
			if durable {
				persisted = "13"
			}

			return &execResult{Stdout: fmt.Sprintf(`{"localNode":"1","drainEpoch":%q,"drainIndex":%q,"releaseIndex":%q,"lastPersistedIndex":%q,"syncStatus":"normal"}`, epoch, index, releaseIndex, persisted)}, nil
		case strings.Contains(cmd, "'cluster' 'status'"):
			require.Equal(t, []string{"ledger:ReadCluster"}, tokenScopes(t, cmd))
			epoch, index := "", "0"
			if drained {
				epoch, index = cluster.Status.Upgrade.DrainEpoch, "12"
			}

			return &execResult{Stdout: fmt.Sprintf(`{"state":"Leader","localNode":"1","drainEpoch":%q,"drainIndex":%q,"nodes":[{"id":"1"}]}`, epoch, index)}, nil
		default:
			return nil, fmt.Errorf("unexpected command on %s: %s", pod, cmd)
		}
	}
	key := types.NamespacedName{Name: sts.Name, Namespace: sts.Namespace}
	// The epoch is durable before the drain marker and Retain mutations.
	proceed, _, err := r.reconcileRequiredUpgradeWithExec(ctx, cluster, sts, exec)
	require.NoError(t, err)
	require.False(t, proceed)
	require.Equal(t, "Draining", cluster.Status.Upgrade.Phase)
	require.Equal(t, computePodSpecHash(&cluster.Spec, false), cluster.Status.Upgrade.TargetSpecHash, "new intents retain the released full-storage hash")
	require.NotEqual(t, computeSpecHash(&cluster.Spec), cluster.Status.Upgrade.TargetSpecHash)
	require.NotEmpty(t, cluster.Status.Upgrade.DrainEpoch)
	require.False(t, drained)
	persisted := &ledgerv1alpha1.Cluster{}
	require.NoError(t, c.Get(ctx, types.NamespacedName{Name: cluster.Name, Namespace: cluster.Namespace}, persisted))
	require.Contains(t, persisted.Finalizers, upgradeClaimsFinalizer, "claims are detached only after the finalizer is durable")
	proceed, _, err = r.reconcileRequiredUpgradeWithExec(ctx, cluster, sts, exec)
	require.NoError(t, err)
	require.False(t, proceed)
	require.True(t, drained)
	require.Contains(t, strings.Join(commands, " "), "'begin-drain'")
	require.Equal(t, "Draining", cluster.Status.Upgrade.Phase, "a committed cutoff alone is insufficient")
	durable = true
	proceed, _, err = r.reconcileRequiredUpgradeWithExec(ctx, cluster, sts, exec)
	require.NoError(t, err)
	require.False(t, proceed)
	require.Equal(t, "Retaining", cluster.Status.Upgrade.Phase)
	// A direct StatefulSet scale-down must not shrink the set of voters whose
	// durable cursor the stopped upgrade checks.
	sts.Spec.Replicas = new(int32(0))
	proceed, _, err = r.reconcileRequiredUpgradeWithExec(ctx, cluster, sts, exec)
	require.False(t, proceed)
	require.ErrorContains(t, err, "source StatefulSet replica count differs from the pinned upgrade count")
	require.Equal(t, "Retaining", cluster.Status.Upgrade.Phase)
	sts.Spec.Replicas = new(int32(1))
	proceed, _, err = r.reconcileRequiredUpgradeWithExec(ctx, cluster, sts, exec)
	require.NoError(t, err)
	require.False(t, proceed)
	require.Equal(t, "Retaining", cluster.Status.Upgrade.Phase)
	require.NoError(t, c.Get(ctx, key, sts))
	require.Equal(t, appsv1.RetainPersistentVolumeClaimRetentionPolicyType, sts.Spec.PersistentVolumeClaimRetentionPolicy.WhenDeleted)
	require.NoError(t, c.Get(ctx, types.NamespacedName{Name: claimName, Namespace: cluster.Namespace}, claim))
	require.NotEmpty(t, claim.OwnerReferences)
	// The StatefulSet controller must observe Retain before owner refs are detached.
	proceed, _, err = r.reconcileRequiredUpgradeWithExec(ctx, cluster, sts, exec)
	require.NoError(t, err)
	require.False(t, proceed)
	require.Equal(t, "Retaining", cluster.Status.Upgrade.Phase)
	sts.Status.ObservedGeneration = sts.Generation
	require.NoError(t, c.Status().Update(ctx, sts))
	proceed, _, err = r.reconcileRequiredUpgradeWithExec(ctx, cluster, sts, exec)
	require.NoError(t, err)
	require.False(t, proceed)
	require.Equal(t, "Deleting", cluster.Status.Upgrade.Phase)
	require.NoError(t, c.Get(ctx, types.NamespacedName{Name: claimName, Namespace: cluster.Namespace}, claim))
	require.Empty(t, claim.OwnerReferences)
	// Restart the reconciler. Deletion cannot cause immediate recreation.
	r = &ClusterReconciler{Client: c, Scheme: scheme, Config: &rest.Config{}, Clientset: clientset, stopVersions: testStopVersions}
	require.NoError(t, c.Get(ctx, types.NamespacedName{Name: cluster.Name, Namespace: cluster.Namespace}, cluster))
	r.Client = failingStatefulSetDelete{Client: c}
	proceed, _, err = r.reconcileRequiredUpgradeWithExec(ctx, cluster, sts, exec)
	require.False(t, proceed)
	require.ErrorContains(t, err, "API delete unavailable")
	require.NoError(t, c.Get(ctx, key, sts))
	r.Client = c
	proceed, _, err = r.reconcileRequiredUpgradeWithExec(ctx, cluster, sts, exec)
	require.NoError(t, err)
	require.False(t, proceed)
	_, err = r.fetchExistingStatefulSet(ctx, cluster)
	require.NoError(t, err)
	proceed, _, err = r.reconcileRequiredUpgradeWithExec(ctx, cluster, nil, exec)
	require.NoError(t, err)
	require.False(t, proceed) // old pod still exists
	require.NoError(t, c.Delete(ctx, pod))
	proceed, _, err = r.reconcileRequiredUpgradeWithExec(ctx, cluster, nil, exec)
	require.NoError(t, err)
	require.True(t, proceed)
	require.Equal(t, "Recreating", cluster.Status.Upgrade.Phase)
	require.NoError(t, c.Get(ctx, types.NamespacedName{Name: claimName, Namespace: cluster.Namespace}, claim))
	require.Equal(t, types.UID("claim-uid"), claim.UID)
	require.NoError(t, c.Get(ctx, types.NamespacedName{Name: "pv-1"}, pv))
	require.Equal(t, types.UID("pv-uid"), pv.UID)
	require.Equal(t, appsv1.RetainPersistentVolumeClaimRetentionPolicyType, buildRetentionPolicy(cluster).WhenDeleted)
	// A replacement with the target image converges without deleting it again.
	replacement := rcStatefulSet("ledger:v3.0.0-rc.4", true)
	replacement.Name, replacement.Namespace, replacement.UID = sts.Name, sts.Namespace, types.UID("new-sts")
	activeSts = replacement
	replacement.OwnerReferences = sts.OwnerReferences
	replacement.Spec.Replicas = new(int32(1))
	replacement.Spec.Template.Spec.Containers[0].Ports = []corev1.ContainerPort{{Name: "grpc", ContainerPort: 8888, Protocol: corev1.ProtocolTCP}}
	replacement.Generation = 1
	replacement.Status.ObservedGeneration = 1
	replacement.Status.UpdatedReplicas = 1
	replacement.Status.ReadyReplicas = 1
	// Simulate a replacement created with the requested Delete policy by an
	// older controller. Repair it before progressing to verification.
	replacement.Spec.PersistentVolumeClaimRetentionPolicy = &appsv1.StatefulSetPersistentVolumeClaimRetentionPolicy{
		WhenDeleted: appsv1.DeletePersistentVolumeClaimRetentionPolicyType,
		WhenScaled:  appsv1.DeletePersistentVolumeClaimRetentionPolicyType,
	}
	require.NoError(t, c.Create(ctx, replacement))
	require.NoError(t, c.Status().Update(ctx, replacement))
	proceed, _, err = r.reconcileRequiredUpgradeWithExec(ctx, cluster, replacement, exec)
	require.NoError(t, err)
	require.False(t, proceed)
	require.Equal(t, "Recreating", cluster.Status.Upgrade.Phase)
	require.NoError(t, c.Get(ctx, key, replacement))
	require.Equal(t, appsv1.RetainPersistentVolumeClaimRetentionPolicyType, replacement.Spec.PersistentVolumeClaimRetentionPolicy.WhenDeleted)
	require.Equal(t, appsv1.RetainPersistentVolumeClaimRetentionPolicyType, replacement.Spec.PersistentVolumeClaimRetentionPolicy.WhenScaled)
	proceed, _, err = r.reconcileRequiredUpgradeWithExec(ctx, cluster, replacement, exec)
	require.NoError(t, err)
	require.False(t, proceed)
	require.Equal(t, "Verifying", cluster.Status.Upgrade.Phase)
	// A converged replacement at the wrong replica count cannot release writes.
	replacement.Spec.Replicas = new(int32(2))
	replacement.Status.ReadyReplicas, replacement.Status.UpdatedReplicas = 2, 2
	proceed, _, err = r.reconcileRequiredUpgradeWithExec(ctx, cluster, replacement, exec)
	require.ErrorContains(t, err, "restore the expected count")
	require.False(t, proceed)
	require.Equal(t, "Verifying", cluster.Status.Upgrade.Phase)
	require.True(t, drained)
	meta.SetStatusCondition(&cluster.Status.Conditions, metav1.Condition{Type: "Upgrade", Status: metav1.ConditionFalse, Reason: "Blocked", Message: "replica count differs"})
	require.NoError(t, c.Status().Update(ctx, cluster))
	replacement.Spec.Replicas = new(int32(1))
	replacement.Status.ReadyReplicas, replacement.Status.UpdatedReplicas = 0, 0
	proceed, _, err = r.reconcileRequiredUpgradeWithExec(ctx, cluster, replacement, exec)
	require.NoError(t, err)
	require.False(t, proceed)
	require.Equal(t, "Verifying", cluster.Status.Upgrade.Phase)
	require.Equal(t, metav1.ConditionTrue, meta.FindStatusCondition(cluster.Status.Conditions, "Upgrade").Status)
	replacement.Status.ReadyReplicas, replacement.Status.UpdatedReplicas = 1, 1
	proceed, _, err = r.reconcileRequiredUpgradeWithExec(ctx, cluster, replacement, exec)
	require.NoError(t, err)
	require.False(t, proceed)
	require.Equal(t, "Unblocking", cluster.Status.Upgrade.Phase)
	replacement.Spec.Template.Spec.Containers[0].Image = "ledger:unexpected"
	replacement.Status.ReadyReplicas = 0
	meta.SetStatusCondition(&cluster.Status.Conditions, metav1.Condition{Type: "Upgrade", Status: metav1.ConditionFalse, Reason: "Blocked", Message: "replacement image changed"})
	require.NoError(t, c.Status().Update(ctx, cluster))
	proceed, _, err = r.reconcileRequiredUpgradeWithExec(ctx, cluster, replacement, exec)
	require.False(t, proceed)
	require.ErrorContains(t, err, "replacement StatefulSet identity changed")
	require.Equal(t, metav1.ConditionFalse, meta.FindStatusCondition(cluster.Status.Conditions, "Upgrade").Status)
	require.True(t, drained)
	replacement.Spec.Template.Spec.Containers[0].Image = "ledger:v3.0.0-rc.4"
	replacement.Status.ReadyReplicas = 1
	// A replacement can itself disappear. Wait for its old Pods, then recreate
	// while keeping the drain fence and original volume identities.
	require.NoError(t, c.Delete(ctx, replacement))
	replacementPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: sts.Name + "-0", Namespace: cluster.Namespace}}
	require.NoError(t, c.Create(ctx, replacementPod))
	proceed, _, err = r.reconcileRequiredUpgradeWithExec(ctx, cluster, nil, exec)
	require.NoError(t, err)
	require.False(t, proceed)
	require.Equal(t, "Unblocking", cluster.Status.Upgrade.Phase)
	require.True(t, drained)
	require.NoError(t, c.Delete(ctx, replacementPod))
	proceed, _, err = r.reconcileRequiredUpgradeWithExec(ctx, cluster, nil, exec)
	require.NoError(t, err)
	require.True(t, proceed)
	require.Equal(t, "Recreating", cluster.Status.Upgrade.Phase)
	require.True(t, drained)
	// A replacement Pod can outlive its StatefulSet after the phase was
	// persisted. A restart in Recreating must not create over that Pod.
	leftoverPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: sts.Name + "-0", Namespace: cluster.Namespace}}
	require.NoError(t, c.Create(ctx, leftoverPod))
	proceed, _, err = r.reconcileRequiredUpgradeWithExec(ctx, cluster, nil, exec)
	require.NoError(t, err)
	require.False(t, proceed)
	require.Equal(t, "Recreating", cluster.Status.Upgrade.Phase)
	require.NoError(t, c.Delete(ctx, leftoverPod))
	proceed, _, err = r.reconcileRequiredUpgradeWithExec(ctx, cluster, nil, exec)
	require.NoError(t, err)
	require.True(t, proceed)
	replacement.ResourceVersion = ""
	replacement.UID = types.UID("newer-sts")
	require.NoError(t, c.Create(ctx, replacement))
	require.NoError(t, c.Status().Update(ctx, replacement))
	for _, phase := range []string{"Verifying", "Unblocking", "Adopting"} {
		proceed, _, err = r.reconcileRequiredUpgradeWithExec(ctx, cluster, replacement, exec)
		require.NoError(t, err)
		require.False(t, proceed)
		require.Equal(t, phase, cluster.Status.Upgrade.Phase)
	}
	require.False(t, drained)
	require.True(t, released)
	require.Contains(t, strings.Join(commands, " "), "'end-drain'")
	require.Equal(t, appsv1.DeletePersistentVolumeClaimRetentionPolicyType, buildRetentionPolicy(cluster).WhenDeleted)
	proceed, _, err = r.reconcileRequiredUpgradeWithExec(ctx, cluster, replacement, exec)
	require.NoError(t, err)
	require.False(t, proceed)
	require.NoError(t, c.Get(ctx, key, replacement))
	require.Equal(t, appsv1.DeletePersistentVolumeClaimRetentionPolicyType, replacement.Spec.PersistentVolumeClaimRetentionPolicy.WhenDeleted)
	require.Equal(t, appsv1.DeletePersistentVolumeClaimRetentionPolicyType, replacement.Spec.PersistentVolumeClaimRetentionPolicy.WhenScaled)
	// Ordinary reconciliation recreates a missing replacement with the requested
	// policy while the claim inventory stays recorded.
	proceed, _, err = r.reconcileRequiredUpgradeWithExec(ctx, cluster, nil, exec)
	require.NoError(t, err)
	require.True(t, proceed)
	require.Equal(t, "Adopting", cluster.Status.Upgrade.Phase)
	// Until the replacement owns every recorded claim, Cluster deletion still
	// needs the finalizer and the claim inventory.
	for _, name := range []string{claimName, dataClaimName} {
		proceed, _, err = r.reconcileRequiredUpgradeWithExec(ctx, cluster, replacement, exec)
		require.NoError(t, err)
		require.False(t, proceed)
		require.Equal(t, "Adopting", cluster.Status.Upgrade.Phase)
		require.NoError(t, c.Get(ctx, types.NamespacedName{Name: cluster.Name, Namespace: cluster.Namespace}, persisted))
		require.Contains(t, persisted.Finalizers, upgradeClaimsFinalizer)
		adopted := &corev1.PersistentVolumeClaim{}
		require.NoError(t, c.Get(ctx, types.NamespacedName{Name: name, Namespace: cluster.Namespace}, adopted))
		adopted.OwnerReferences = []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "StatefulSet", Name: replacement.Name, UID: replacement.UID}}
		require.NoError(t, c.Update(ctx, adopted))
	}
	proceed, _, err = r.reconcileRequiredUpgradeWithExec(ctx, cluster, replacement, exec)
	require.NoError(t, err)
	require.True(t, proceed)
	require.Nil(t, cluster.Status.Upgrade)
	require.NoError(t, c.Get(ctx, types.NamespacedName{Name: cluster.Name, Namespace: cluster.Namespace}, persisted))
	require.NotContains(t, persisted.Finalizers, upgradeClaimsFinalizer)
	proceed, _, err = r.reconcileRequiredUpgradeWithExec(ctx, cluster, replacement, exec)
	require.NoError(t, err)
	require.True(t, proceed)
	require.NoError(t, c.Get(ctx, key, replacement))
	require.Equal(t, types.UID("newer-sts"), replacement.UID)
}

type failingStatefulSetDelete struct{ client.Client }

func (f failingStatefulSetDelete) Delete(_ context.Context, _ client.Object, _ ...client.DeleteOption) error {
	return errors.New("API delete unavailable")
}

func TestStoppedUpgradeRejectsChangedTargetAndMissingClaim(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cluster := newMinimalCluster()
	cluster.Spec.Image.Tag = "v3.0.0-rc.5"
	cluster.Spec.Replicas = new(int32(1))
	cluster.Status.Upgrade = &ledgerv1alpha1.ClusterUpgradeStatus{Source: "v3.0.0-rc.3", Target: "v3.0.0-rc.4", StatefulSetUID: "old", ExpectedReplicas: 1, Phase: "Deleting"}
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, ledgerv1alpha1.AddToScheme(scheme))
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(cluster).WithObjects(cluster).Build()
	r := &ClusterReconciler{Client: c, Scheme: scheme}
	proceed, _, err := r.reconcileRequiredUpgrade(ctx, cluster, nil)
	require.False(t, proceed)
	require.ErrorContains(t, err, "restore spec.image.tag")
	cluster.Spec.Image.Tag = "v3.0.0-rc.4"
	cluster.Status.Upgrade.TargetSpecHash = computePodSpecHash(&cluster.Spec, false)
	cluster.Status.Upgrade.ClaimUIDs = map[string]string{"wal-ledger-0": "original"}
	proceed, _, err = r.reconcileRequiredUpgrade(ctx, cluster, nil)
	require.False(t, proceed)
	require.ErrorContains(t, err, "missing")
}

func TestStoppedUpgradeBlocksUnpinnedTarget(t *testing.T) {
	t.Parallel()
	cluster := newMinimalCluster()
	cluster.Spec.Image.Tag = "latest"
	sts := rcStatefulSet("ledger:v3.0.0-rc.3", true)
	r := &ClusterReconciler{stopVersions: testStopVersions}
	proceed, _, err := r.reconcileRequiredUpgrade(context.Background(), cluster, sts)
	require.False(t, proceed)
	require.ErrorContains(t, err, "pin a canonical version tag")
}

func TestStoppedUpgradeTargetDriftUpdatesCondition(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cluster := newMinimalCluster()
	cluster.Spec.Image.Tag = "v3.0.0-rc.5"
	cluster.Spec.Replicas = new(int32(3))
	cluster.Status.Upgrade = &ledgerv1alpha1.ClusterUpgradeStatus{Source: "v3.0.0-rc.3", Target: "v3.0.0-rc.4", Phase: "Verifying"}
	meta.SetStatusCondition(&cluster.Status.Conditions, metav1.Condition{Type: "Upgrade", Status: metav1.ConditionTrue, Reason: "Verifying", Message: "in progress"})
	sts := rcStatefulSet("ledger:v3.0.0-rc.3", true)
	sts.Name, sts.Namespace = resourceName(cluster.Name), cluster.Namespace
	sts.OwnerReferences = []metav1.OwnerReference{{APIVersion: "ledger.formance.com/v1alpha1", Kind: "Cluster", Name: cluster.Name, UID: cluster.UID, Controller: new(true)}}
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, ledgerv1alpha1.AddToScheme(scheme))
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(cluster, sts).WithObjects(cluster, sts).Build()
	r := &ClusterReconciler{Client: c, Scheme: scheme, OperatorVersion: "v3.0.0-rc.5"}
	_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: cluster.Name, Namespace: cluster.Namespace}})
	require.NoError(t, err)
	require.NoError(t, c.Get(ctx, types.NamespacedName{Name: cluster.Name, Namespace: cluster.Namespace}, cluster))
	condition := meta.FindStatusCondition(cluster.Status.Conditions, "Upgrade")
	require.NotNil(t, condition)
	require.Equal(t, metav1.ConditionFalse, condition.Status)
	require.Equal(t, "Blocked", condition.Reason)
	require.Contains(t, condition.Message, "restore spec.image.tag")
}

func TestStoppedUpgradeUsesLiveGRPCPort(t *testing.T) {
	t.Parallel()
	cluster := newMinimalCluster()
	cluster.Spec.GrpcPort = 9999
	sts := rcStatefulSet("ledger:v3.0.0-rc.3", true)
	sts.Name, sts.Namespace, sts.UID = resourceName(cluster.Name), cluster.Namespace, types.UID("source-sts")
	sts.Spec.Template.Spec.Containers[0].Ports = []corev1.ContainerPort{{Name: "grpc", ContainerPort: 8888, Protocol: corev1.ProtocolTCP}}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: sts.Name + "-0", Namespace: sts.Namespace,
		OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "StatefulSet", Name: sts.Name, UID: sts.UID, Controller: new(true)}}}}
	actor := &stoppedUpgradeReconciler{config: &rest.Config{}, clientset: kubernetesfake.NewSimpleClientset(pod)}
	exec := func(_ context.Context, _ *rest.Config, _ kubernetes.Interface, _, _, _ string, command []string) (*execResult, error) {
		require.Contains(t, command[len(command)-1], ":8888")
		require.NotContains(t, command[len(command)-1], ":9999")

		return &execResult{}, nil
	}
	live, err := drainClusterFromWorkload(cluster, sts)
	require.NoError(t, err)
	actor.exec = exec
	_, err = actor.upgradeDrainCluster(live, sts).run(t.Context(), 0, ledgerctlInvocation{
		Args:   []string{"cluster", "status", "--json"},
		Scopes: []string{"ledger:ReadCluster"},
	})
	require.NoError(t, err)
}

func TestStoppedUpgradeWiresBoundaryOverrides(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name         string
		stopVersions []string
		blocked      bool
	}{
		{name: "released defaults", blocked: true},
		{name: "explicitly disabled", stopVersions: []string{}},
		{name: "custom boundary", stopVersions: []string{"v3.0.0-rc.3"}},
		{name: "custom future boundary", stopVersions: []string{"v3.0.0-rc.5"}, blocked: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			cluster := newMinimalCluster()
			cluster.Spec.Image.Tag = "latest"
			reconciler := &ClusterReconciler{stopVersions: test.stopVersions}
			proceed, _, err := reconciler.reconcileRequiredUpgrade(t.Context(), cluster, rcStatefulSet("ledger:v3.0.0-rc.3", true))
			if test.blocked {
				require.ErrorContains(t, err, "pin a canonical version tag")
				require.False(t, proceed)
			} else {
				require.NoError(t, err)
				require.True(t, proceed)
			}
		})
	}
}

func TestStoppedUpgradeStatusPatchFailurePreservesLocalState(t *testing.T) {
	t.Parallel()
	for _, operation := range []string{"start", "advance", "clear"} {
		t.Run(operation, func(t *testing.T) {
			t.Parallel()
			cluster := newMinimalCluster()
			cluster.ResourceVersion = "42"
			state := &ledgerv1alpha1.ClusterUpgradeStatus{Source: "v3.0.0-rc.3", Target: "v3.0.0-rc.4", Phase: "Preflighting", DrainEpoch: "pinned-epoch"}
			if operation != "start" {
				cluster.Status.Upgrade = state.DeepCopy()
				meta.SetStatusCondition(&cluster.Status.Conditions, metav1.Condition{Type: "Upgrade", Status: metav1.ConditionTrue, Reason: "Preflighting", Message: "persisted progress"})
			}
			before := cluster.DeepCopy()
			failure := errors.New("status patch unavailable")
			attempts := 0
			wrapped := interceptor.NewClient(fake.NewClientBuilder().Build(), interceptor.Funcs{
				SubResourcePatch: func(ctx context.Context, _ client.Client, subresource string, obj client.Object, patch client.Patch, _ ...client.SubResourcePatchOption) error {
					attempts++
					require.Equal(t, "status", subresource)
					data, err := patch.Data(obj)
					require.NoError(t, err)
					var body map[string]any
					require.NoError(t, json.Unmarshal(data, &body))
					require.Equal(t, "42", body["metadata"].(map[string]any)["resourceVersion"])
					obj.SetResourceVersion("uncommitted")

					return failure
				},
			})
			actor := &stoppedUpgradeReconciler{client: wrapped}
			var err error
			switch operation {
			case "start":
				err = actor.persistUpgrade(t.Context(), cluster, state)
			case "advance":
				err = actor.advanceUpgrade(t.Context(), cluster, "Draining")
			case "clear":
				err = actor.persistUpgrade(t.Context(), cluster, nil)
			}
			require.ErrorIs(t, err, failure)
			require.ErrorContains(t, err, "persisting stopped upgrade state")
			require.Equal(t, 1, attempts)
			require.Equal(t, before, cluster)
		})
	}
}

func TestStoppedUpgradeFinalizerPatchFailureBlocksReconcile(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name      string
		upgrading bool
	}{
		{name: "release after upgrade"},
		{name: "ensure during upgrade", upgrading: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			cluster := newMinimalCluster()
			if test.upgrading {
				cluster.Status.Upgrade = &ledgerv1alpha1.ClusterUpgradeStatus{Phase: "Preflighting"}
			} else {
				cluster.Finalizers = []string{upgradeClaimsFinalizer}
			}
			before := cluster.DeepCopy()
			failure := errors.New("finalizer patch unavailable")
			attempts := 0
			wrapped := interceptor.NewClient(fake.NewClientBuilder().Build(), interceptor.Funcs{
				Patch: func(_ context.Context, _ client.WithWatch, obj client.Object, _ client.Patch, _ ...client.PatchOption) error {
					attempts++
					require.IsType(t, &ledgerv1alpha1.Cluster{}, obj)

					return failure
				},
			})
			reconciler := &ClusterReconciler{Client: wrapped}
			proceed, _, err := reconciler.reconcileRequiredUpgradeWithExec(t.Context(), cluster, nil, nil)
			require.ErrorIs(t, err, failure)
			require.ErrorContains(t, err, "patching Cluster finalizers")
			require.False(t, proceed)
			require.Equal(t, 1, attempts)
			require.Equal(t, before, cluster)
		})
	}
}

func TestStoppedUpgradeUsesClaimLifecycleCallbacks(t *testing.T) {
	t.Parallel()
	cluster := newMinimalCluster()
	actor := &stoppedUpgradeReconciler{}
	calls := make([]string, 0, 3)
	adoptionFailure := errors.New("adoption callback")
	claims := stoppedUpgradeClaimLifecycle{
		releaseFinalizer: func(context.Context, *ledgerv1alpha1.Cluster) error {
			calls = append(calls, "release")

			return nil
		},
		ensureFinalizer: func(context.Context, *ledgerv1alpha1.Cluster) error {
			calls = append(calls, "ensure")

			return nil
		},
		adoptClaims: func(context.Context, *ledgerv1alpha1.Cluster, *appsv1.StatefulSet) (bool, ctrl.Result, error) {
			calls = append(calls, "adopt")

			return false, ctrl.Result{}, adoptionFailure
		},
	}

	proceed, _, err := actor.reconcile(t.Context(), cluster, nil, claims)
	require.NoError(t, err)
	require.True(t, proceed)
	require.Equal(t, []string{"release"}, calls)

	cluster.Spec.Image.Tag = "v3.0.0-rc.4"
	cluster.Status.Upgrade = &ledgerv1alpha1.ClusterUpgradeStatus{Phase: "Adopting", Target: cluster.Spec.Image.Tag}
	proceed, _, err = actor.reconcile(t.Context(), cluster, nil, claims)
	require.ErrorIs(t, err, adoptionFailure)
	require.False(t, proceed)
	require.Equal(t, []string{"release", "ensure", "adopt"}, calls)
}

func TestStoppedUpgradeResumesReleasedIntentAndRejectsClaimDeclarationChanges(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name   string
		change func(*ledgerv1alpha1.ClusterSpec)
	}{
		{"capacity", func(spec *ledgerv1alpha1.ClusterSpec) { spec.Persistence.WAL.Size = resource.MustParse("8Gi") }},
		{"profile", func(spec *ledgerv1alpha1.ClusterSpec) {
			spec.Persistence.Data.VolumeAttributesClassName = "new-profile"
		}},
		{"storage class", func(spec *ledgerv1alpha1.ClusterSpec) { spec.Persistence.WAL.StorageClass = "new-class" }},
		{"access mode", func(spec *ledgerv1alpha1.ClusterSpec) {
			spec.Persistence.Data.AccessMode = string(corev1.ReadWriteMany)
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cluster := newMinimalCluster()
			cluster.Spec.Image.Tag = "v3.0.0-rc.3"
			cluster.Spec.Replicas = new(int32(1))
			cluster.Spec.Persistence.WAL.Size = resource.MustParse("4Gi")
			applyDefaults(cluster)
			canonical := computeSpecHash(&cluster.Spec)
			// An operator from before storage reconciliation persisted this hash.
			released := computePodSpecHash(&cluster.Spec, false)
			require.NotEqual(t, canonical, released)
			cluster.Status.Upgrade = &ledgerv1alpha1.ClusterUpgradeStatus{
				Source: "v3.0.0-rc.2", Target: cluster.Spec.Image.Tag,
				StatefulSetUID: "old-sts", TargetSpecHash: released,
				ExpectedReplicas: 1, DrainEpoch: "upgrade-epoch", Phase: "Recreating",
			}
			scheme := runtime.NewScheme()
			require.NoError(t, clientgoscheme.AddToScheme(scheme))
			require.NoError(t, ledgerv1alpha1.AddToScheme(scheme))
			c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(cluster).WithObjects(cluster).Build()
			r := &ClusterReconciler{Client: c, Scheme: scheme}
			// Recreating with no old Pods may proceed, without rewriting the intent.
			proceed, _, err := r.reconcileRequiredUpgrade(t.Context(), cluster, nil)
			require.NoError(t, err)
			require.True(t, proceed)
			require.Equal(t, released, cluster.Status.Upgrade.TargetSpecHash)
			tt.change(&cluster.Spec)
			require.Equal(t, canonical, computeSpecHash(&cluster.Spec), "claim edits must not change the Pod restart hash")
			proceed, _, err = r.reconcileRequiredUpgrade(t.Context(), cluster, nil)
			require.False(t, proceed)
			require.ErrorContains(t, err, "cluster workload spec changed during stopped upgrade")
			require.Equal(t, released, cluster.Status.Upgrade.TargetSpecHash)
			stored := &ledgerv1alpha1.Cluster{}
			require.NoError(t, c.Get(t.Context(), client.ObjectKeyFromObject(cluster), stored))
			require.Equal(t, cluster.Status.Upgrade, stored.Status.Upgrade, "a rejected edit must preserve the durable intent")
		})
	}
}
