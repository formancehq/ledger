//go:build integration

package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// Kubernetes state is real envtest state; only ledgerctl's Raft boundary is
// modeled. Establish membership before replacing the Pod so the replacement's
// Pending phase cannot be mistaken for evidence that its ordinal never joined.
func TestReconcileScaleDownReplacementMembership(t *testing.T) {
	t.Parallel()

	for _, replacement := range []string{"pending", "missing"} {
		for _, outcome := range []string{"success", "failure_then_retry", "later_failure_then_retry", "committed_response_lost", "later_failure_replaced_claim"} {
			t.Run(replacement+"/"+outcome, func(t *testing.T) {
				t.Parallel()

				namespace := createTestNamespace(t)
				ledger := newCluster("membership", namespace)
				// Do not create this CR: the background manager must not race the
				// direct reconciler or try to run a real ledgerctl process.
				ledger.UID = types.UID(namespace + "-cluster")
				applyDefaults(ledger)
				ledger.Spec.Persistence.DeletionProtection = new(false)
				ledger.Spec.Persistence.RetentionPolicy = &ledgerv1alpha1.RetentionPolicySpec{WhenScaled: "Delete", WhenDeleted: "Retain"}
				clientset, err := kubernetes.NewForConfig(testEnv.Config)
				require.NoError(t, err)
				reconciler := &ClusterReconciler{
					Client: k8sClient, Scheme: k8sClient.Scheme(),
					Config: testEnv.Config, Clientset: clientset,
				}
				fixtureOutcome := outcome
				if outcome == "later_failure_replaced_claim" {
					fixtureOutcome = "later_failure_then_retry"
				}
				fixture := &scaleDownReconcileMembership{
					t: t, namespace: namespace, pod0: podName(ledger.Name, 0),
					members: map[int]bool{1: true, 2: true, 3: true},
					outcome: fixtureOutcome, forceThird: replacement == "missing",
				}
				_, err = reconciler.reconcileStatefulSetWithExec(ctx, ledger, "initial", nil, fixture.exec)
				require.NoError(t, err)
				require.Empty(t, fixture.commands, "initial creation must not remove established members")
				// Pods are controlled by the Cluster's StatefulSet, as the
				// StatefulSet controller creates them: scale-down execs only
				// into pods it controls.
				owner := &appsv1.StatefulSet{}
				require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Namespace: namespace, Name: resourceName(ledger.Name)}, owner))

				for ordinal := range 3 {
					createScaleDownReconcilePod(t, clientset, owner, podName(ledger.Name, ordinal), corev1.PodRunning)
					for _, volume := range []string{"wal", "data"} {
						_, err := clientset.CoreV1().PersistentVolumeClaims(namespace).Create(ctx, &corev1.PersistentVolumeClaim{
							ObjectMeta: scaleDownReconcileClaimMetadata(t, clientset, namespace, resourceName(ledger.Name), volume, ordinal),
							Spec: corev1.PersistentVolumeClaimSpec{
								AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
								Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}},
							},
						}, metav1.CreateOptions{})
						require.NoError(t, err)
					}
				}
				oldPod, err := clientset.CoreV1().Pods(namespace).Get(ctx, podName(ledger.Name, 2), metav1.GetOptions{})
				require.NoError(t, err)
				require.NoError(t, clientset.CoreV1().Pods(namespace).Delete(ctx, oldPod.Name, metav1.DeleteOptions{GracePeriodSeconds: new(int64(0))}))
				if replacement == "pending" {
					createScaleDownReconcilePod(t, clientset, owner, oldPod.Name, corev1.PodPending)
					newPod, err := clientset.CoreV1().Pods(namespace).Get(ctx, oldPod.Name, metav1.GetOptions{})
					require.NoError(t, err)
					require.NotEqual(t, oldPod.UID, newPod.UID, "same ordinal must have a new Pod incarnation")
				}
				require.Equal(t, map[int]bool{1: true, 2: true, 3: true}, fixture.members)
				ledger.Spec.Replicas = new(int32(1))
				_, err = reconciler.reconcileStatefulSetWithExec(ctx, ledger, "scaled", nil, fixture.exec)
				if outcome == "failure_then_retry" || outcome == "later_failure_then_retry" || outcome == "later_failure_replaced_claim" {
					require.ErrorContains(t, err, "injected removal failure")
					requireScaleDownReconcileState(t, clientset, namespace, resourceName(ledger.Name), 3)
					t.Logf("failed removal preserved replicas=3 and all PVCs; membership=%v; removal attempts=%v", fixture.members, fixture.removals)
					if outcome == "failure_then_retry" {
						require.Equal(t, []int{3}, fixture.removals, "failure must stop before the next ordinal")
						require.Equal(t, map[int]bool{1: true, 2: true, 3: true}, fixture.members)
					} else {
						require.Equal(t, []int{3, 2}, fixture.removals)
						require.Equal(t, map[int]bool{1: true, 2: true}, fixture.members)
					}
					// A new controller has no memory of the successful removal;
					// retry must recover progress from authoritative membership.
					reconciler = &ClusterReconciler{
						Client: k8sClient, Scheme: k8sClient.Scheme(),
						Config: testEnv.Config, Clientset: clientset,
					}
					fixture.transferred = false
					if outcome == "later_failure_replaced_claim" {
						sts, getErr := clientset.AppsV1().StatefulSets(namespace).Get(ctx, resourceName(ledger.Name), metav1.GetOptions{})
						require.NoError(t, getErr)
						originalInventory := sts.Annotations[annotationScaleDownPVCPlan]
						name := fmt.Sprintf("data-%s-2", sts.Name)
						oldClaim, getErr := clientset.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, name, metav1.GetOptions{})
						require.NoError(t, getErr)
						oldClaim.Finalizers = nil
						oldClaim, getErr = clientset.CoreV1().PersistentVolumeClaims(namespace).Update(ctx, oldClaim, metav1.UpdateOptions{})
						require.NoError(t, getErr)
						require.NoError(t, clientset.CoreV1().PersistentVolumeClaims(namespace).Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &oldClaim.UID, ResourceVersion: &oldClaim.ResourceVersion}}))
						replacement, createErr := clientset.CoreV1().PersistentVolumeClaims(namespace).Create(ctx, &corev1.PersistentVolumeClaim{ObjectMeta: scaleDownReconcileClaimMetadata(t, clientset, namespace, sts.Name, "data", 2), Spec: oldClaim.Spec}, metav1.CreateOptions{})
						require.NoError(t, createErr)
						require.NotEqual(t, oldClaim.UID, replacement.UID)
						commands := len(fixture.commands)
						_, err = reconciler.reconcileStatefulSetWithExec(ctx, ledger, "scaled", nil, fixture.exec)
						require.ErrorContains(t, err, "identity changed")
						require.Len(t, fixture.commands, commands, "the frozen inventory must be checked before another Raft call")
						sts, getErr = clientset.AppsV1().StatefulSets(namespace).Get(ctx, sts.Name, metav1.GetOptions{})
						require.NoError(t, getErr)
						require.EqualValues(t, 3, *sts.Spec.Replicas)
						require.Equal(t, originalInventory, sts.Annotations[annotationScaleDownPVCPlan])
						kept, getErr := clientset.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, name, metav1.GetOptions{})
						require.NoError(t, getErr)
						require.Equal(t, replacement.UID, kept.UID)
						require.Nil(t, kept.DeletionTimestamp)
						return
					}
					_, err = reconciler.reconcileStatefulSetWithExec(ctx, ledger, "scaled", nil, fixture.exec)
				}
				require.NoError(t, err)
				requireScaleDownReconcileState(t, clientset, namespace, resourceName(ledger.Name), 1)
				t.Logf("successful reconcile persisted replicas=1 and requested PVC deletion for ordinals 1 and 2; membership=%v; removal attempts=%v", fixture.members, fixture.removals)
				require.Equal(t, map[int]bool{1: true}, fixture.members, "every removed ordinal must be absent before replicas decrease")
				expectedRemovals := []int{3, 2}
				if outcome == "failure_then_retry" {
					expectedRemovals = []int{3, 3, 2}
				} else if outcome == "later_failure_then_retry" {
					expectedRemovals = []int{3, 2, 2}
				}
				require.Equal(t, expectedRemovals, fixture.removals)
			})
		}
	}
}

type scaleDownReconcileMembership struct {
	t           *testing.T
	namespace   string
	pod0        string
	members     map[int]bool
	outcome     string
	forceThird  bool
	transferred bool
	injected    bool
	commands    []string
	removals    []int
}

func (f *scaleDownReconcileMembership) exec(_ context.Context, _ *rest.Config, cs kubernetes.Interface,
	namespace, pod, container string, command []string,
) (*execResult, error) {
	f.t.Helper()
	require.Equal(f.t, f.namespace, namespace)
	require.Equal(f.t, f.pod0, pod)
	require.Equal(f.t, "ledger", container)
	require.Len(f.t, command, 3)
	shell := command[2]
	f.commands = append(f.commands, shell)
	stsName := f.pod0[:strings.LastIndex(f.pod0, "-")]
	sts, err := cs.AppsV1().StatefulSets(namespace).Get(ctx, stsName, metav1.GetOptions{})
	require.NoError(f.t, err)
	if sts.Spec.PersistentVolumeClaimRetentionPolicy != nil && sts.Spec.PersistentVolumeClaimRetentionPolicy.WhenScaled == appsv1.DeletePersistentVolumeClaimRetentionPolicyType {
		var plan scaleDownPVCPlan
		require.NoError(f.t, json.Unmarshal([]byte(sts.Annotations[annotationScaleDownPVCPlan]), &plan), "claim identities must be durable before every Raft command")
		require.Equal(f.t, sts.UID, plan.StatefulSetUID)
		require.EqualValues(f.t, plan.From, *sts.Spec.Replicas, "replicas must not reduce before membership removal")
		for _, expected := range plan.Claims {
			pvc, getErr := cs.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, expected.Name, metav1.GetOptions{})
			require.NoError(f.t, getErr)
			require.Equal(f.t, expected.UID, pvc.UID)
		}
	}
	if strings.Contains(shell, "'cluster' 'transfer-leader' '1'") {
		f.transferred = true
		return &execResult{}, nil
	}
	require.True(f.t, f.transferred, "leadership transfer must precede membership checks and removal")
	if strings.Contains(shell, "'cluster' 'status'") {
		nodes := make([]map[string]int, 0, len(f.members))
		for _, id := range []int{1, 2, 3} {
			if f.members[id] {
				nodes = append(nodes, map[string]int{"id": id})
			}
		}
		encoded, err := json.Marshal(map[string]any{"state": "Leader", "nodes": nodes})
		require.NoError(f.t, err)
		return &execResult{Stdout: string(encoded)}, nil
	}
	for _, id := range []int{3, 2} {
		if !strings.Contains(shell, fmt.Sprintf("'cluster' 'remove-node' '%d'", id)) {
			continue
		}
		require.Equal(f.t, id == 3 && f.forceThird, strings.Contains(shell, "'--force'"))
		require.True(f.t, f.members[id], "a removed member must not be removed a second time")
		f.removals = append(f.removals, id)
		inject := f.outcome == "failure_then_retry" ||
			(f.outcome == "later_failure_then_retry" && id == 2) ||
			(f.outcome == "committed_response_lost" && id == 3)
		if !f.injected && inject {
			f.injected = true
			if f.outcome == "committed_response_lost" {
				delete(f.members, id)
			}
			return &execResult{Stderr: "opaque CLI failure"}, errors.New("injected removal failure")
		}
		delete(f.members, id)
		return &execResult{}, nil
	}
	f.t.Fatalf("unexpected ledgerctl invocation: %s", shell)
	return nil, errors.New("unexpected ledgerctl invocation")
}

const legacyRemovalImage = "ghcr.io/formancehq/ledger:v3.0.0-rc.6"

func createScaleDownReconcilePod(t *testing.T, clientset kubernetes.Interface, owner *appsv1.StatefulSet, name string, phase corev1.PodPhase) {
	t.Helper()
	volumes := make([]corev1.Volume, 0, len(owner.Spec.VolumeClaimTemplates))
	for _, c := range owner.Spec.VolumeClaimTemplates {
		volumes = append(volumes, corev1.Volume{Name: c.Name, VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: c.Name + "-" + name}}})
	}
	pod, err := clientset.CoreV1().Pods(owner.Namespace).Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(owner, appsv1.SchemeGroupVersion.WithKind("StatefulSet"))}},
		// A pre-rc.7 release selects the status-based removal check this fake models.
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "ledger", Image: legacyRemovalImage}}, Volumes: volumes},
	}, metav1.CreateOptions{})
	require.NoError(t, err)
	pod.Status.Phase = phase
	if phase == corev1.PodRunning {
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name: "ledger", Ready: true, Image: legacyRemovalImage, ImageID: legacyRemovalImage,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		}}
	}
	_, err = clientset.CoreV1().Pods(owner.Namespace).UpdateStatus(ctx, pod, metav1.UpdateOptions{})
	require.NoError(t, err)
}

func requireScaleDownReconcileState(t *testing.T, clientset kubernetes.Interface, namespace, name string, replicas int32) {
	t.Helper()
	sts := &appsv1.StatefulSet{}
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, sts))
	require.Equal(t, replicas, *sts.Spec.Replicas)
	for ordinal := range 3 {
		for _, volume := range []string{"wal", "data"} {
			pvc, err := clientset.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, fmt.Sprintf("%s-%s-%d", volume, name, ordinal), metav1.GetOptions{})
			if int32(ordinal) < replicas {
				require.NoError(t, err)
				require.Nil(t, pvc.DeletionTimestamp, "retained replicas must keep their PVCs")
			} else if !kerrors.IsNotFound(err) {
				require.NoError(t, err)
				// envtest has no PVC-protection controller to clear finalizers;
				// a deletion timestamp proves the real API accepted the DELETE.
				require.NotNil(t, pvc.DeletionTimestamp, "removed replicas must have their PVCs deleted")
			}
		}
	}
}

// Only ledgerctl is modeled. The real API proves the full reconciliation
// preserves retained claim/volume objects; it does not mount or inspect data.
func TestReconcileScaleDownRetainsClaims(t *testing.T) {
	t.Parallel()
	for _, policy := range []string{"default", "Retain", "WhenDeletedDelete"} {
		t.Run(policy, func(t *testing.T) {
			t.Parallel()
			namespace := createTestNamespace(t)
			ledger := newCluster("retained", namespace)
			ledger.UID = types.UID(namespace + "-cluster")
			applyDefaults(ledger)
			ledger.Spec.Persistence.DeletionProtection = new(false)
			if policy != "default" {
				ledger.Spec.Persistence.RetentionPolicy = &ledgerv1alpha1.RetentionPolicySpec{WhenScaled: "Retain", WhenDeleted: "Retain"}
				if policy == "WhenDeletedDelete" {
					ledger.Spec.Persistence.RetentionPolicy.WhenDeleted = "Delete"
				}
			}
			clientset, err := kubernetes.NewForConfig(testEnv.Config)
			require.NoError(t, err)
			r := &ClusterReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), Config: testEnv.Config, Clientset: clientset}
			fixture := &scaleDownReconcileMembership{t: t, namespace: namespace, pod0: podName(ledger.Name, 0), members: map[int]bool{1: true, 2: true, 3: true}}
			_, err = r.reconcileStatefulSetWithExec(ctx, ledger, computeSpecHash(&ledger.Spec), nil, fixture.exec)
			require.NoError(t, err)
			claims := []*corev1.PersistentVolumeClaim{}
			volumes := []*corev1.PersistentVolume{}
			owner, err := clientset.AppsV1().StatefulSets(namespace).Get(ctx, resourceName(ledger.Name), metav1.GetOptions{})
			require.NoError(t, err)
			for ordinal := range 3 {
				createScaleDownReconcilePod(t, clientset, owner, podName(ledger.Name, ordinal), corev1.PodRunning)
				for _, kind := range []string{"wal", "data"} {
					name := fmt.Sprintf("%s-%s-%d", kind, resourceName(ledger.Name), ordinal)
					pvName := namespace + "-" + name
					claim, err := clientset.CoreV1().PersistentVolumeClaims(namespace).Create(ctx, &corev1.PersistentVolumeClaim{
						ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: corev1.PersistentVolumeClaimSpec{VolumeName: pvName, AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, Resources: corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}}},
					}, metav1.CreateOptions{})
					require.NoError(t, err)
					volume, err := clientset.CoreV1().PersistentVolumes().Create(ctx, &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: pvName}, Spec: corev1.PersistentVolumeSpec{
						Capacity: claim.Spec.Resources.Requests.DeepCopy(), AccessModes: claim.Spec.AccessModes, PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimDelete,
						ClaimRef: &corev1.ObjectReference{Name: name, Namespace: namespace, UID: claim.UID}, PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{Driver: "example.csi", VolumeHandle: pvName}},
					}}, metav1.CreateOptions{})
					require.NoError(t, err)
					t.Cleanup(func() {
						require.NoError(t, clientset.CoreV1().PersistentVolumes().Delete(ctx, pvName, metav1.DeleteOptions{}))
					})
					claims = append(claims, claim)
					volumes = append(volumes, volume)
				}
			}
			ledger.Spec.Replicas = new(int32(1))
			_, err = r.reconcileStatefulSetWithExec(ctx, ledger, computeSpecHash(&ledger.Spec), nil, fixture.exec)
			require.NoError(t, err)
			sts, err := clientset.AppsV1().StatefulSets(namespace).Get(ctx, resourceName(ledger.Name), metav1.GetOptions{})
			require.NoError(t, err)
			require.EqualValues(t, 1, *sts.Spec.Replicas)
			require.Equal(t, map[int]bool{1: true}, fixture.members)
			for i, claim := range claims {
				got, err := clientset.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, claim.Name, metav1.GetOptions{})
				require.NoError(t, err)
				require.Nil(t, got.DeletionTimestamp, "Retain must never request deletion of scaled-down claims")
				require.Equal(t, claim.UID, got.UID)
				require.Equal(t, claim.Spec, got.Spec)
				pv, err := clientset.CoreV1().PersistentVolumes().Get(ctx, volumes[i].Name, metav1.GetOptions{})
				require.NoError(t, err)
				require.Nil(t, pv.DeletionTimestamp)
				require.Equal(t, volumes[i].UID, pv.UID)
				require.Equal(t, volumes[i].Spec, pv.Spec)
			}
		})
	}
}

// The API fixture establishes the same claim authority as a live StatefulSet.
// A StatefulSet reference also preserves authority when the ordinal's Pod is
// absent; the membership regressions must keep exercising that original case.
func scaleDownReconcileClaimMetadata(t *testing.T, cs kubernetes.Interface, namespace, stsName, volume string, ordinal int) metav1.ObjectMeta {
	t.Helper()
	sts, err := cs.AppsV1().StatefulSets(namespace).Get(ctx, stsName, metav1.GetOptions{})
	require.NoError(t, err)
	return metav1.ObjectMeta{Name: fmt.Sprintf("%s-%s-%d", volume, stsName, ordinal), OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(sts, appsv1.SchemeGroupVersion.WithKind("StatefulSet"))}}
}
