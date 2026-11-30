package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

// volumeBindRequeueInterval is how soon to requeue while a ledger's PVC is still
// awaiting binding, so the deletion-protection label lands on the PV promptly
// once it binds. The controller does not watch PVC/PV binding events, so this
// poll is what makes stamping deterministic rather than dependent on incidental
// StatefulSet status churn.
const volumeBindRequeueInterval = 10 * time.Second

// Kept on the StatefulSet until every removed ordinal's PVC deletion succeeds.
// The old replica count cannot be recovered from spec.replicas after scale-down.
const annotationScaleDownPVCFrom = "ledger.formance.com/scale-down-pvc-from"

func (r *ClusterReconciler) reconcileStatefulSet(ctx context.Context, ledger *ledgerv1alpha1.Cluster, specHash string, credentials []credentialsKeyInfo) (ctrl.Result, error) {
	return r.reconcileStatefulSetWithExec(ctx, ledger, specHash, credentials, podExecWithTimeout)
}

func (r *ClusterReconciler) reconcileStatefulSetWithExec(ctx context.Context, ledger *ledgerv1alpha1.Cluster, specHash string, credentials []credentialsKeyInfo, exec ledgerctlExec) (result ctrl.Result, reconcileErr error) {
	// Protect clusters while the new CRD admission rules are rolling out. The
	// existing StatefulSet records which volumes actually own PVCs; changing
	// that wiring would make the old WAL or data inaccessible on recreation.
	current := &appsv1.StatefulSet{}
	err := r.Get(ctx, types.NamespacedName{Name: resourceName(ledger.Name), Namespace: ledger.Namespace}, current)
	if client.IgnoreNotFound(err) != nil {
		return ctrl.Result{}, err
	}
	if err != nil && ledger.Status.ClaimTemplateRecovery == nil {
		if err := r.validateBackendWithoutStatefulSet(ctx, ledger); err != nil {
			return ctrl.Result{}, err
		}
	}
	if err == nil && metav1.IsControlledBy(current, ledger) {
		for _, volume := range []string{"wal", "data"} {
			wasPVC := slices.ContainsFunc(current.Spec.VolumeClaimTemplates, func(claim corev1.PersistentVolumeClaim) bool { return claim.Name == volume })
			wasHostPath := slices.ContainsFunc(current.Spec.Template.Spec.Volumes, func(v corev1.Volume) bool { return v.Name == volume && v.HostPath != nil })
			if !wasPVC && !wasHostPath {
				continue // No trustworthy installed backend in an incomplete legacy template.
			}
			isPVC := slices.Contains(pvcVolumeNames(&ledger.Spec.Persistence), volume)
			if wasPVC != isPVC {
				return ctrl.Result{}, fmt.Errorf("%s storage backend is immutable after Cluster creation", volume)
			}
		}
	}
	// Keep a preparation failure visible and retry it after independently safe
	// workload/protection changes. Once a durable operation exists it owns the
	// workload exclusively; the API fence below decides whether continuation is safe.
	var preparationErr error
	var preparationRetryAfter time.Duration
	defer func() {
		if preparationErr != nil {
			reconcileErr = errors.Join(preparationErr, reconcileErr)
		}
		if reconcileErr == nil && preparationRetryAfter > 0 && (result.RequeueAfter == 0 || result.RequeueAfter > preparationRetryAfter) {
			result.RequeueAfter = preparationRetryAfter
		}
	}()
	logger := log.FromContext(ctx)
	name := resourceName(ledger.Name)
	if handled, result, err := r.resumeClaimTemplateRecovery(ctx, ledger); handled || err != nil {
		return result, err
	}

	// Determine the TLS_MODE to apply this pass. The operator walks the
	// StatefulSet through "optional" during a toggle so peers on either side
	// of a rolling update can still talk to each other; the user-facing CR
	// only exposes a boolean.
	existingForTLS, err := r.fetchExistingStatefulSet(ctx, ledger)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("fetching StatefulSet for TLS state: %w", err)
	}
	if err := r.cleanupPendingScaleDownPVCs(ctx, ledger, existingForTLS); err != nil {
		return ctrl.Result{}, err
	}

	desiredMode := desiredTLSMode(ledger)
	observedMode := observedTLSMode(ledger, existingForTLS)
	converged := rolloutConverged(existingForTLS)
	targetTLSMode := computeTargetTLSMode(desiredMode, observedMode, converged)
	if observedMode != "" && observedMode != targetTLSMode {
		logger.Info("Advancing ledger TLS rollout",
			"observedMode", observedMode,
			"targetMode", targetTLSMode,
			"desiredMode", desiredMode,
			"previousRolloutConverged", converged,
			"clusterSecretInjected", shouldInjectClusterSecret(targetTLSMode))
	}
	ledger.Status.TLSMigrationPhase = tlsMigrationPhase(desiredTLSMode(ledger), targetTLSMode)
	effective, err := prepareTLSRollout(ctx, r.Client, ledger, existingForTLS, targetTLSMode)
	if err != nil {
		return ctrl.Result{}, err
	}

	desiredReplicas := int32(3)
	if ledger.Spec.Replicas != nil {
		desiredReplicas = *ledger.Spec.Replicas
	}

	// Check for scale-down: if the existing StatefulSet has more replicas than
	// desired, we need to remove Raft nodes before reducing replicas.
	// First, update the StatefulSet spec (image, env, etc.) while keeping
	// the current replica count so pods can start with the correct config.
	var previousReplicas int32
	scalingDown := false
	if r.Config != nil && r.Clientset != nil {
		existing := &appsv1.StatefulSet{}
		err := r.Get(ctx, types.NamespacedName{
			Name:      name,
			Namespace: ledger.Namespace,
		}, existing)
		if err == nil && existing.Spec.Replicas != nil && *existing.Spec.Replicas > desiredReplicas {
			previousReplicas = *existing.Spec.Replicas
			scalingDown = true

			var cleanupPlanJSON string
			if buildRetentionPolicy(ledger).WhenScaled == appsv1.DeletePersistentVolumeClaimRetentionPolicyType {
				plan, err := prepareScaleDownPVCPlan(ctx, r.Clientset, r.storageAPIReader(), ledger, existing, desiredReplicas)
				if err != nil {
					return ctrl.Result{}, fmt.Errorf("preparing scale-down PVC identities: %w", err)
				}
				encoded, err := json.Marshal(plan)
				if err != nil {
					return ctrl.Result{}, fmt.Errorf("encoding scale-down PVC identities: %w", err)
				}
				cleanupPlanJSON = string(encoded)
			}

			// Update the StatefulSet with the current replica count first
			// so that the image, env vars, etc. are applied. This allows
			// pods to start (e.g. after an image change) before we attempt
			// the Raft scale-down which requires running containers.
			savedReplicas := effective.Spec.Replicas
			effective.Spec.Replicas = &previousReplicas
			desired := buildStatefulSetSpec(effective, specHash, credentials, targetTLSMode)
			sts, err := r.upsertStatefulSet(ctx, ledger, desired, specHash, &statefulSetScaleDown{source: existing, cleanupPlanJSON: cleanupPlanJSON, effective: effective})
			effective.Spec.Replicas = savedReplicas
			if err != nil {
				return ctrl.Result{}, fmt.Errorf("updating StatefulSet spec before scale-down: %w", err)
			}

			logger.Info("scale-down detected, removing Raft nodes",
				"currentReplicas", previousReplicas,
				"desiredReplicas", desiredReplicas,
			)
			// Use the TLS mode of the *previous* StatefulSet (existingForTLS, snapshot
			// taken before the CreateOrUpdate above): the rolling update has not yet
			// started, so pod-0's gRPC server is still on the old TLS_MODE.
			runningTLSMode := currentTLSModeFromStatefulSet(existingForTLS)
			// sts is now the live StatefulSet the Cluster controls (the mutate
			// function refused any other): every exec into a pod first checks
			// that this StatefulSet controls it.
			if err := raftScaleDown(ctx, r.Config, r.Clientset, ledger, previousReplicas, desiredReplicas, runningTLSMode, ownedPodExec(sts, exec)); err != nil {
				return ctrl.Result{}, fmt.Errorf("removing Raft nodes before scale-down: %w", err)
			}
		}
	}

	desired := buildStatefulSetSpec(effective, specHash, credentials, targetTLSMode)

	// Check if VolumeClaimTemplates changed on an existing StatefulSet.
	// VCTs are immutable — we must delete-recreate with orphan propagation.
	existing := &appsv1.StatefulSet{}
	if err := r.Get(ctx, types.NamespacedName{Name: name, Namespace: ledger.Namespace}, existing); err == nil {
		if notControlledBy(existing, ledger) {
			return ctrl.Result{}, nameConflictError("StatefulSet", existing, ledger)
		}
		var hashErr error
		desired.Template, hashErr = r.resolveStorageSpecHash(ctx, effective, existing, desired.Template, specHash)
		if hashErr != nil {
			setStorageSpecHashFailure(ledger, hashErr)

			return ctrl.Result{}, hashErr
		}
		desired.Template = withKubectlRestartedAt(existing.Spec.Template, desired.Template)
		if !volumeClaimTemplatesChanged(existing.Spec.VolumeClaimTemplates, desired.VolumeClaimTemplates) {
			claims, changed, err := alignedClaimTemplates(existing.Spec.VolumeClaimTemplates, desired.VolumeClaimTemplates)
			switch {
			case err != nil:
				setClaimTemplatesCondition(ledger, false, "UnsupportedChange", err.Error())
				// Unsupported storage migration must not park unrelated image,
				// configuration or membership updates. Keep the old immutable
				// templates and continue reconciling the mutable workload fields.
			case changed:
				// Finish image/TLS/Pod-template changes first. The durable
				// replacement then copies that settled workload verbatim.
				if rolloutConverged(existing) && currentTLSModeFromStatefulSet(existing) == desiredTLSMode(ledger) && !scalingDown {
					preview, err := r.normalizeStoragePodTemplate(ctx, existing, desired.Template)
					if err != nil {
						setClaimTemplatesCondition(ledger, false, "AdmissionCheckFailed", err.Error())

						return ctrl.Result{}, err
					}
					if apiequality.Semantic.DeepEqual(preview, existing.Spec.Template) {
						result, err := r.startClaimTemplateRecovery(ctx, ledger, existing, claims)
						if err == nil {
							return result, nil
						}
						if _, ok := errors.AsType[*claimTemplateJournalWriteError](err); ok {
							return result, err
						}
						uncommitted, fenceErr := r.claimTemplatePreparationUncommitted(ctx, ledger)
						if fenceErr != nil || !uncommitted {
							return result, errors.Join(err, fenceErr)
						}
						if wait, ok := errors.AsType[*claimTemplateRecoveryRetryWait](err); ok {
							preparationRetryAfter = wait.after
						} else {
							preparationErr = err
						}

						break // Preserve conditions and continue fenced mutable work.
					}
				}
				setClaimTemplatesCondition(ledger, false, "WaitingForRollout", "Waiting for the existing workload rollout before refreshing claim templates")
			default:
				setClaimTemplatesCondition(ledger, true, "Ready", "Claim templates meet the configured capacity floor and volume profile")
			}
		}
		if volumeClaimTemplatesChanged(existing.Spec.VolumeClaimTemplates, desired.VolumeClaimTemplates) {
			if scalingDown || deferRCVolumeClaimRecreation(ledger.Spec.Image.Tag, existing) {
				logger.Info("deferring StatefulSet recreation until RC rollout converges")
				desired.Template = preserveExistingStorageWiring(existing.Spec.Template, desired.Template)
			} else {
				logger.Info("VolumeClaimTemplates changed, recreating StatefulSet with orphan propagation")
				// A cached name is not deletion authority. Revalidate the exact
				// owned incarnation through the API, then fence the remaining
				// read/delete race with both identity and version preconditions.
				if existing.UID == "" || existing.ResourceVersion == "" || !metav1.IsControlledBy(existing, ledger) {
					return ctrl.Result{}, fmt.Errorf("StatefulSet %s has no owned deletion identity", name)
				}
				live := &appsv1.StatefulSet{}
				if err := r.storageAPIReader().Get(ctx, client.ObjectKeyFromObject(existing), live); err != nil {
					return ctrl.Result{}, fmt.Errorf("reading StatefulSet before layout deletion: %w", err)
				}
				if live.UID != existing.UID || live.ResourceVersion != existing.ResourceVersion || !metav1.IsControlledBy(live, ledger) || !live.DeletionTimestamp.IsZero() {
					return ctrl.Result{}, fmt.Errorf("StatefulSet %s changed before layout deletion", name)
				}
				orphan := metav1.DeletePropagationOrphan
				if err := r.Delete(ctx, live, &client.DeleteOptions{
					PropagationPolicy: &orphan,
					Preconditions:     &metav1.Preconditions{UID: &live.UID, ResourceVersion: &live.ResourceVersion},
				}); err != nil {
					return ctrl.Result{}, fmt.Errorf("deleting StatefulSet for VolumeClaimTemplate change: %w", err)
				}
				// Returning here requeues via the owned-StatefulSet delete event — the next
				// reconciliation creates the new StatefulSet and the orphaned pods are adopted.
				return ctrl.Result{}, nil
			}
		}
	}

	sts, err := r.upsertStatefulSet(ctx, ledger, desired, specHash, nil)
	if err != nil {
		return ctrl.Result{}, err
	}

	// The old count was persisted on the StatefulSet before the replica reduction.
	// A later reconcile can resume this step after a crash or failed DELETE.
	if scalingDown && r.Clientset != nil {
		if err := r.cleanupPendingScaleDownPVCs(ctx, ledger, sts); err != nil {
			return ctrl.Result{}, err
		}
	}

	// Reconcile the deletion-protection label on this ledger's PVCs and bound
	// PVs to match spec.persistence.deletionProtection, so the opt-in volume
	// protection admission policy selects (or stops selecting) the volumes per-CR.
	// PVs are cluster-scoped and don't inherit PVC labels. This is the last step
	// of the pass, so returning the error skips nothing and makes controller-runtime
	// requeue with backoff. The requeue matters: the controller does not watch
	// PVC/PV events, so without it a transient failure after the StatefulSet has
	// settled would leave the label out of sync until the next full resync.
	//
	// We requeue on a short interval whenever a desired PVC is not yet created or
	// (when protecting) not yet bound, so the label reaches the right state promptly
	// rather than relying on an incidental later StatefulSet status change — in both
	// directions: stamping a freshly scaled-out PVC/PV when protection is on, and
	// unstamping a PVC born from a still-labeled immutable VCT after an opt-out.
	if result, err := r.reconcileVolumeProtectionPass(ctx, ledger); err != nil || !result.IsZero() {
		return result, err
	}

	return ctrl.Result{}, nil
}

// validateBackendWithoutStatefulSet covers an old operator that already
// orphan-deleted the StatefulSet before this binary and its CRD were installed.
// Orphan Pods retain their actual mounted volume sources; a matching image is
// insufficient evidence of matching storage. Without Pods, an established
// Cluster cannot safely infer a former hostPath backend from missing PVCs.
func (r *ClusterReconciler) validateBackendWithoutStatefulSet(ctx context.Context, ledger *ledgerv1alpha1.Cluster) error {
	name := resourceName(ledger.Name)
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(ledger.Namespace)); err != nil {
		return fmt.Errorf("listing Pods to verify storage backend: %w", err)
	}
	found := false
	for _, pod := range pods.Items {
		if !hasStatefulSetOrdinal(pod.Name, name) {
			continue
		}
		found = true
		for _, volume := range []string{"wal", "data"} {
			i := slices.IndexFunc(pod.Spec.Volumes, func(v corev1.Volume) bool { return v.Name == volume })
			if i < 0 {
				return fmt.Errorf("cannot verify %s storage backend from orphan Pod %q", volume, pod.Name)
			}
			installed := pod.Spec.Volumes[i]
			wasPVC := installed.PersistentVolumeClaim != nil
			if !wasPVC && installed.HostPath == nil {
				return fmt.Errorf("cannot verify %s storage backend from orphan Pod %q", volume, pod.Name)
			}
			if wasPVC != slices.Contains(pvcVolumeNames(&ledger.Spec.Persistence), volume) {
				return fmt.Errorf("%s storage backend is immutable after Cluster creation (orphan Pod %q)", volume, pod.Name)
			}
		}
	}
	if !found {
		claims := &corev1.PersistentVolumeClaimList{}
		if err := r.storageAPIReader().List(ctx, claims, client.InNamespace(ledger.Namespace)); err != nil {
			return fmt.Errorf("listing PVCs to verify storage backend: %w", err)
		}
		for _, claim := range claims.Items {
			if hasStatefulSetOrdinal(claim.Name, "wal-"+name) || hasStatefulSetOrdinal(claim.Name, "data-"+name) {
				return fmt.Errorf("cannot verify WAL/data storage backend while StatefulSet is absent and PVC %q remains", claim.Name)
			}
		}
		if ledger.Status.ReadyReplicas > 0 || ledger.Status.Phase == "Running" || ledger.Status.Phase == "Degraded" {
			return errors.New("cannot verify WAL/data storage backend while StatefulSet is absent from an established Cluster")
		}
	}

	return nil
}

// claimTemplatePreparationUncommitted fences a failed preparation with direct
// API observations, after the caller has established that no durable intent or
// journal write was attempted. A pointer or an uncertain read keeps normal
// mutations behind recovery. Standalone journals have no workload authority.
func (r *ClusterReconciler) claimTemplatePreparationUncommitted(ctx context.Context, ledger *ledgerv1alpha1.Cluster) (bool, error) {
	if r.APIReader == nil {
		return false, errors.New("uncached API reader is required to fence storage preparation failure")
	}
	reader := r.APIReader
	latest := &ledgerv1alpha1.Cluster{}
	if err := reader.Get(ctx, client.ObjectKeyFromObject(ledger), latest); err != nil {
		return false, fmt.Errorf("checking storage recovery pointer after preparation failure: %w", err)
	}
	if latest.UID != ledger.UID || !latest.DeletionTimestamp.IsZero() {
		return false, errors.New("cluster identity changed or is deleting after storage preparation failure")
	}

	return latest.Status.ClaimTemplateRecovery == nil, nil
}

// recordPodConfigHash binds the canonical inputs to the final installed Pod
// hash, including a retained historical hash. Write both with that template.
func recordPodConfigHash(sts *appsv1.StatefulSet, canonical string) {
	if sts.Annotations == nil {
		sts.Annotations = make(map[string]string)
	}
	sts.Annotations[annotationPodConfigHash] = canonical
	sts.Annotations[annotationPodConfigSpecHash] = sts.Spec.Template.Annotations[annotationSpecHash]
}

func hasPodConfigHashBinding(sts *appsv1.StatefulSet) bool {
	installed := sts.Spec.Template.Annotations[annotationSpecHash]

	return sts.Annotations[annotationPodConfigHash] != "" && installed != "" && sts.Annotations[annotationPodConfigSpecHash] == installed
}

// Return evidence separately from the selected hash: equal desired/installed
// annotations alone cannot certify an unpaired canonical marker.
func legacyStorageSpecHashMatches(ledger *ledgerv1alpha1.Cluster, existing *appsv1.StatefulSet) bool {
	old := existing.Spec.Template.Annotations[annotationSpecHash]
	compatible := computePodSpecHash(&ledger.Spec, false) == old
	if !compatible {
		legacy := ledger.Spec.DeepCopy()
		for _, claim := range existing.Spec.VolumeClaimTemplates {
			var volume *ledgerv1alpha1.VolumeSpec
			switch claim.Name {
			case "wal":
				volume = &legacy.Persistence.WAL
			case "data":
				volume = &legacy.Persistence.Data
			default:
				continue // Non-WAL/data templates are outside this hash migration.
			}
			volume.StorageClass = ""
			if claim.Spec.StorageClassName != nil {
				volume.StorageClass = *claim.Spec.StorageClassName
			}
			volume.AccessMode = ""
			if len(claim.Spec.AccessModes) == 1 {
				volume.AccessMode = string(claim.Spec.AccessModes[0])
			}
			volume.Size = claim.Spec.Resources.Requests[corev1.ResourceStorage].DeepCopy()
			volume.VolumeAttributesClassName = ""
			if claim.Spec.VolumeAttributesClassName != nil {
				volume.VolumeAttributesClassName = *claim.Spec.VolumeAttributesClassName
			}
		}
		// Released CRs may omit size/access mode while templates carry their
		// defaults. Enumerate the sixteen bounded variants for two volumes.
		for omitted := range 16 {
			candidate := legacy.DeepCopy()
			if omitted&1 != 0 {
				candidate.Persistence.WAL.Size = resource.Quantity{}
			}
			if omitted&2 != 0 {
				candidate.Persistence.Data.Size = resource.Quantity{}
			}
			if omitted&4 != 0 {
				candidate.Persistence.WAL.AccessMode = ""
			}
			if omitted&8 != 0 {
				candidate.Persistence.Data.AccessMode = ""
			}
			if computePodSpecHash(candidate, false) == old {
				compatible = true

				break
			}
		}
	}

	return compatible
}

// resolveStorageSpecHash uses a trusted canonical association or verified legacy
// inputs. Legacy preservation also requires a matching admitted template: exact
// reconstruction establishes hashed inputs, not StatefulSet admission output.
// A changed admitted template already requires a rollout.
// Equal templates still require authenticated history for opaque released hashes:
// their equality cannot detect changed ServiceAccount annotations.
func (r *ClusterReconciler) resolveStorageSpecHash(ctx context.Context, ledger *ledgerv1alpha1.Cluster, existing *appsv1.StatefulSet, desired corev1.PodTemplateSpec, hash string) (corev1.PodTemplateSpec, error) {
	old := existing.Spec.Template.Annotations[annotationSpecHash]
	if old == "" {
		return desired, nil
	}
	if hasPodConfigHashBinding(existing) {
		// Only paired metadata records the installed runtime/admission inputs.
		// Ignore leftover proof only while this association remains intact.
		if existing.Annotations[annotationPodConfigHash] == hash {
			desired.Annotations[annotationSpecHash] = old
		}

		return desired, nil
	}
	if ledger.Annotations[annotationLegacySpecHashProof] == "" {
		candidate := *desired.DeepCopy()
		candidate.Annotations[annotationSpecHash] = old
		preview, err := r.normalizeStoragePodTemplate(ctx, existing, candidate)
		if err != nil {
			return desired, err
		}
		if !apiequality.Semantic.DeepEqual(preview, existing.Spec.Template) {
			// The rollout also refreshes external admission inputs. No history is
			// needed unless equal templates could hide such an input change.
			return desired, nil
		}
		if legacyStorageSpecHashMatches(ledger, existing) {
			desired.Annotations[annotationSpecHash] = old

			return desired, nil
		}
	}
	prior, err := readLegacySpecHashProof(ledger, existing)
	if err != nil {
		return desired, err
	}
	if computeSpecHash(prior) != hash {
		// A different canonical hash includes external admission changes, even if
		// substituting the old hash would produce the same admitted Pod template.
		return desired, nil
	}
	candidate := *desired.DeepCopy()
	candidate.Annotations[annotationSpecHash] = old
	preview, err := r.normalizeStoragePodTemplate(ctx, existing, candidate)
	if err != nil {
		return desired, err
	}
	if apiequality.Semantic.DeepEqual(preview, existing.Spec.Template) {
		return *existing.Spec.Template.DeepCopy(), nil
	}

	return desired, nil
}

// normalizeStoragePodTemplate uses StatefulSet UPDATE defaults and admission,
// without changing its claims or persisting any mutation. It does not run
// admission for a future Pod CREATE or establish effective Pod runtime inputs.
// Partial comparisons cannot establish compatibility: omitted scalar defaults
// (such as probe timeouts) differ from the source, while removed desired fields
// must still count as workload changes.
func (r *ClusterReconciler) normalizeStoragePodTemplate(ctx context.Context, existing *appsv1.StatefulSet, desired corev1.PodTemplateSpec) (corev1.PodTemplateSpec, error) {
	preview := existing.DeepCopy()
	preview.Spec.Template = withKubectlRestartedAt(existing.Spec.Template, *desired.DeepCopy())
	if err := r.Update(ctx, preview, client.DryRunAll); err != nil {
		return corev1.PodTemplateSpec{}, fmt.Errorf("checking Pod template compatibility: %w", err)
	}

	return preview.Spec.Template, nil
}

func (r *ClusterReconciler) cleanupPendingScaleDownPVCs(ctx context.Context, ledger *ledgerv1alpha1.Cluster, sts *appsv1.StatefulSet) error {
	if sts == nil {
		return nil
	}
	from, pending := sts.Annotations[annotationScaleDownPVCFrom]
	if !pending {
		if sts.Annotations[annotationScaleDownPVCPlan] != "" {
			return errors.New("PVC cleanup inventory has no previous replica count")
		}

		return nil
	}
	if !metav1.IsControlledBy(sts, ledger) {
		return fmt.Errorf("StatefulSet %q with pending PVC cleanup is not controlled by Cluster %q", sts.Name, ledger.Name)
	}
	// An opt-out prevents further operator deletes; accepted Kubernetes deletes
	// cannot be reversed. Clear both fields with optimistic concurrency.
	if buildRetentionPolicy(ledger).WhenScaled != appsv1.DeletePersistentVolumeClaimRetentionPolicyType {
		before := sts.DeepCopy()
		delete(sts.Annotations, annotationScaleDownPVCFrom)
		delete(sts.Annotations, annotationScaleDownPVCPlan)

		return r.Patch(ctx, sts, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}))
	}
	if r.Clientset == nil {
		return errors.New("pending StatefulSet scale-down PVC cleanup requires a Kubernetes clientset")
	}
	previous, err := strconv.ParseInt(from, 10, 32)
	if err != nil || previous < 1 || sts.Spec.Replicas == nil {
		return fmt.Errorf("invalid StatefulSet scale-down PVC cleanup state %q", from)
	}
	plan, err := readScaleDownPVCPlan(sts, ledger)
	if err != nil {
		return err
	}
	if plan.From != int32(previous) {
		return errors.New("pending PVC cleanup inventory disagrees with the previous replica count")
	}
	if int32(previous) <= *sts.Spec.Replicas {
		desired := int32(3)
		if ledger.Spec.Replicas != nil {
			desired = *ledger.Spec.Replicas
		}
		if *sts.Spec.Replicas != plan.From || desired != plan.To {
			return errors.New("pending PVC cleanup replica range changed; finish the recorded scale-down or cancel remaining cleanup with Retain")
		}

		return nil // The original inventory still owns any resumed Raft work.
	}
	if err := deleteScaledDownPVCs(ctx, r.Clientset, r.storageAPIReader(), ledger, sts, plan); err != nil {
		return fmt.Errorf("deleting PVCs after scale-down: %w", err)
	}
	before := sts.DeepCopy()
	delete(sts.Annotations, annotationScaleDownPVCFrom)
	delete(sts.Annotations, annotationScaleDownPVCPlan)
	if err := r.Patch(ctx, sts, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})); err != nil {
		return fmt.Errorf("clearing StatefulSet scale-down PVC cleanup state: %w", err)
	}

	return nil
}

// statefulSetScaleDown pins the source and any deletion inventory before Raft work.
type statefulSetScaleDown struct {
	source          *appsv1.StatefulSet
	cleanupPlanJSON string
	effective       *ledgerv1alpha1.Cluster
}

// upsertStatefulSet is the single path that creates or updates the workload.
// The stopped-upgrade gate calls the ordinary reconciler only after every old
// Pod has disappeared; it never constructs a second StatefulSet spec.
func (r *ClusterReconciler) upsertStatefulSet(ctx context.Context, ledger *ledgerv1alpha1.Cluster, desired appsv1.StatefulSetSpec, specHash string, scaleDown *statefulSetScaleDown) (*appsv1.StatefulSet, error) {
	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: resourceName(ledger.Name), Namespace: ledger.Namespace}}
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, sts, func() error {
		sts.Labels = commonLabels(ledger)
		if scaleDown != nil && scaleDown.cleanupPlanJSON != "" {
			if !sameScaleDownSource(scaleDown.source, sts, ledger) {
				return errors.New("StatefulSet identity changed before persisting PVC cleanup inventory")
			}
			if sts.Annotations == nil {
				sts.Annotations = make(map[string]string)
			}
			sts.Annotations[annotationScaleDownPVCFrom] = strconv.FormatInt(int64(*scaleDown.source.Spec.Replicas), 10)
			sts.Annotations[annotationScaleDownPVCPlan] = scaleDown.cleanupPlanJSON
		}
		if sts.CreationTimestamp.IsZero() {
			sts.Spec = desired
		} else {
			if scaleDown != nil {
				var hashErr error
				desired.Template, hashErr = r.resolveStorageSpecHash(ctx, scaleDown.effective, sts, desired.Template, specHash)
				if hashErr != nil {
					setStorageSpecHashFailure(ledger, hashErr)

					return hashErr
				}
				if volumeClaimTemplatesChanged(sts.Spec.VolumeClaimTemplates, desired.VolumeClaimTemplates) {
					desired.Template = preserveExistingStorageWiring(sts.Spec.Template, desired.Template)
				}
			}
			// ServiceName, Selector, PodManagementPolicy and claim templates
			// are immutable after creation.
			applyMutableStatefulSetSpec(sts, desired)
		}
		// Bind the resolved template atomically before any Raft call.
		recordPodConfigHash(sts, specHash)

		return setOwnedControllerReference(ledger, sts, r.Scheme, "StatefulSet")
	})

	return sts, err
}

func applyMutableStatefulSetSpec(sts *appsv1.StatefulSet, desired appsv1.StatefulSetSpec) {
	sts.Spec.Replicas = desired.Replicas
	sts.Spec.Template = withKubectlRestartedAt(sts.Spec.Template, desired.Template)
	sts.Spec.UpdateStrategy = desired.UpdateStrategy
	sts.Spec.PersistentVolumeClaimRetentionPolicy = desired.PersistentVolumeClaimRetentionPolicy
	sts.Spec.MinReadySeconds = desired.MinReadySeconds
}

// reconcileStatefulSetRetentionPolicy applies the same policy used by ordinary
// StatefulSet creation. During a stopped upgrade buildRetentionPolicy returns
// Retain until the Adopting phase; callers must requeue until the StatefulSet
// controller has observed the updated generation before detaching or reusing
// claims.
func (r *ClusterReconciler) reconcileStatefulSetRetentionPolicy(ctx context.Context, ledger *ledgerv1alpha1.Cluster, sts *appsv1.StatefulSet) (bool, error) {
	desired := buildRetentionPolicy(ledger)
	if sts.Spec.PersistentVolumeClaimRetentionPolicy != nil &&
		*sts.Spec.PersistentVolumeClaimRetentionPolicy == *desired {
		return false, nil
	}
	updated := sts.DeepCopy()
	updated.Spec.PersistentVolumeClaimRetentionPolicy = desired
	if err := r.Update(ctx, updated); err != nil {
		return false, fmt.Errorf("updating StatefulSet claim retention policy: %w", err)
	}

	return true, nil
}

// preserveExistingStorageWiring keeps the Pod template compatible with the
// immutable claim templates while an RC image rolls out. The new storage layout
// is installed only when the StatefulSet is recreated after that rollout.
func preserveExistingStorageWiring(existing, desired corev1.PodTemplateSpec) corev1.PodTemplateSpec {
	for _, name := range []string{"wal", "data"} {
		desired.Spec.Volumes = slices.DeleteFunc(desired.Spec.Volumes, func(volume corev1.Volume) bool {
			return volume.Name == name
		})
		for _, volume := range existing.Spec.Volumes {
			if volume.Name == name {
				desired.Spec.Volumes = append(desired.Spec.Volumes, *volume.DeepCopy())
			}
		}
		for i := range desired.Spec.Containers {
			container := &desired.Spec.Containers[i]
			container.VolumeMounts = slices.DeleteFunc(container.VolumeMounts, func(mount corev1.VolumeMount) bool {
				return mount.Name == name
			})
			for _, oldContainer := range existing.Spec.Containers {
				if oldContainer.Name != container.Name {
					continue
				}
				for _, mount := range oldContainer.VolumeMounts {
					if mount.Name == name {
						container.VolumeMounts = append(container.VolumeMounts, *mount.DeepCopy())
					}
				}
			}
		}
	}

	return desired
}

// reconcileVolumeProtectionPass brings the deletion-protection labels on this
// Cluster's PVCs/PVs in line with spec.persistence.deletionProtection and
// returns a non-zero Result (a short requeue) when at least one volume is not
// yet in its desired label state.
//
// Its inputs are derived entirely from the Cluster spec and the volumes that
// already exist in the cluster; it does NOT depend on the StatefulSet template,
// the auth-keys credentials, or the TLS mode computed by the rest of the
// StatefulSet pass. That independence is what lets it run during
// AuthKeysPending (EN-1487), where the template/rollout parts are deliberately
// deferred but volume protection must still be maintained (Option A).
//
// A nil Clientset (unit tests without a typed client) is a no-op.
func (r *ClusterReconciler) reconcileVolumeProtectionPass(ctx context.Context, ledger *ledgerv1alpha1.Cluster) (ctrl.Result, error) {
	if r.Clientset == nil {
		return ctrl.Result{}, nil
	}

	desiredReplicas := int32(3)
	if ledger.Spec.Replicas != nil {
		desiredReplicas = *ledger.Spec.Replicas
	}

	name := resourceName(ledger.Name)
	volNames := pvcVolumeNames(&ledger.Spec.Persistence)
	pending, err := reconcileVolumeProtection(ctx, r.Clientset, ledger.Namespace, name, desiredReplicas, volNames, ledger.Spec.Persistence.DeletionProtectionEnabled())
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("reconciling volume deletion-protection labels: %w", err)
	}
	if pending {
		return ctrl.Result{RequeueAfter: volumeBindRequeueInterval}, nil
	}

	return ctrl.Result{}, nil
}

func buildStatefulSetSpec(ledger *ledgerv1alpha1.Cluster, specHash string, credentials []credentialsKeyInfo, targetTLSMode string) appsv1.StatefulSetSpec {
	replicas := int32(3)
	if ledger.Spec.Replicas != nil {
		replicas = *ledger.Spec.Replicas
	}

	// Partition=0 means every pod is updated on a template change. The default
	// would behave the same, but making it explicit prevents future regressions
	// and lets cluster-config rotation tests assert on the strategy.
	partition := int32(0)

	// OrderedReady ensures pods start sequentially. This is critical for Raft
	// clusters: etcd/raft only processes one ConfChange at a time and silently
	// drops concurrent proposals, so nodes must join one at a time.
	spec := appsv1.StatefulSetSpec{
		ServiceName:         headlessServiceName(ledger.Name),
		Replicas:            &replicas,
		PodManagementPolicy: appsv1.OrderedReadyPodManagement,
		UpdateStrategy: appsv1.StatefulSetUpdateStrategy{
			Type:          appsv1.RollingUpdateStatefulSetStrategyType,
			RollingUpdate: &appsv1.RollingUpdateStatefulSetStrategy{Partition: &partition},
		},
		Selector: &metav1.LabelSelector{
			MatchLabels: selectorLabels(ledger),
		},
		PersistentVolumeClaimRetentionPolicy: buildRetentionPolicy(ledger),
		Template:                             buildPodTemplate(ledger, specHash, credentials, targetTLSMode),
		VolumeClaimTemplates:                 buildVolumeClaimTemplates(ledger),
	}

	return spec
}

func buildRetentionPolicy(ledger *ledgerv1alpha1.Cluster) *appsv1.StatefulSetPersistentVolumeClaimRetentionPolicy {
	whenScaled := appsv1.RetainPersistentVolumeClaimRetentionPolicyType
	whenDeleted := appsv1.RetainPersistentVolumeClaimRetentionPolicyType
	// The replacement StatefulSet must not acquire PVC deletion ownership while
	// recovery may still delete and recreate it. The Adopting phase restores the
	// requested policy once the drain is released.
	if ledger.Status.Upgrade != nil && ledger.Status.Upgrade.Phase != "Adopting" {
		return &appsv1.StatefulSetPersistentVolumeClaimRetentionPolicy{WhenScaled: whenScaled, WhenDeleted: whenDeleted}
	}

	if ledger.Spec.Persistence.RetentionPolicy != nil {
		rp := ledger.Spec.Persistence.RetentionPolicy
		if rp.WhenScaled == "Delete" {
			whenScaled = appsv1.DeletePersistentVolumeClaimRetentionPolicyType
		}
		if rp.WhenDeleted == "Delete" {
			whenDeleted = appsv1.DeletePersistentVolumeClaimRetentionPolicyType
		}
	}

	return &appsv1.StatefulSetPersistentVolumeClaimRetentionPolicy{
		WhenScaled:  whenScaled,
		WhenDeleted: whenDeleted,
	}
}

func buildPodTemplate(ledger *ledgerv1alpha1.Cluster, specHash string, credentials []credentialsKeyInfo, targetTLSMode string) corev1.PodTemplateSpec {
	spec := &ledger.Spec

	// Pod annotations with spec hash for rolling updates
	podAnnotations := make(map[string]string)
	maps.Copy(podAnnotations, ledger.Spec.PodAnnotations)
	podAnnotations[annotationSpecHash] = specHash
	if len(credentials) > 0 {
		podAnnotations[annotationAuthKeysHash] = computeAuthKeysHash(credentials)
	}

	// Container ports
	ports := []corev1.ContainerPort{
		{Name: "http", ContainerPort: spec.HttpPort, Protocol: corev1.ProtocolTCP},
		{Name: "grpc", ContainerPort: spec.GrpcPort, Protocol: corev1.ProtocolTCP},
		{Name: "grpc-peer", ContainerPort: grpcPeerPort(ledger), Protocol: corev1.ProtocolTCP},
		{Name: "raft", ContainerPort: raftPortFromBindAddr(spec.BindAddr), Protocol: corev1.ProtocolTCP},
	}

	// Image pull policy
	pullPolicy := ledger.Spec.Image.PullPolicy
	if ledger.Spec.Image.Tag == "latest" {
		pullPolicy = corev1.PullAlways
	}

	// Volume mounts — PVC-backed volumes reference VolumeClaimTemplates by name;
	// hostPath-backed volumes are added as inline pod volumes with SubPathExpr
	// so each pod gets an isolated subdirectory (<hostPath>/<pod-ordinal>).
	type volumeDef struct {
		name      string
		mountPath string
		spec      *ledgerv1alpha1.VolumeSpec
	}
	volumeDefs := []volumeDef{
		{"wal", spec.WalDir, &ledger.Spec.Persistence.WAL},
		{"data", spec.DataDir, &ledger.Spec.Persistence.Data},
	}

	var volumeMounts []corev1.VolumeMount
	var volumes []corev1.Volume

	for _, vd := range volumeDefs {
		if vd.spec.HostPath != nil {
			hp := vd.spec.HostPath
			hostPathType := corev1.HostPathDirectoryOrCreate
			if hp.Type == "Directory" {
				hostPathType = corev1.HostPathDirectory
			}
			volumes = append(volumes, corev1.Volume{
				Name: vd.name,
				VolumeSource: corev1.VolumeSource{
					HostPath: &corev1.HostPathVolumeSource{
						Path: hp.Path,
						Type: &hostPathType,
					},
				},
			})
			volumeMounts = append(volumeMounts, corev1.VolumeMount{
				Name:        vd.name,
				MountPath:   vd.mountPath,
				SubPathExpr: "$(POD_INDEX)",
			})
		} else {
			volumeMounts = append(volumeMounts, corev1.VolumeMount{
				Name:      vd.name,
				MountPath: vd.mountPath,
			})
		}
	}

	if spec.ResponseSigning != nil && spec.ResponseSigning.Enabled {
		volumeMounts = append(volumeMounts, corev1.VolumeMount{
			Name:      "response-signing",
			MountPath: "/response-signing",
			ReadOnly:  true,
		})
		volumes = append(volumes, corev1.Volume{
			Name: "response-signing",
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{
					SecretName: spec.ResponseSigning.SecretName,
				},
			},
		})
	}

	// Mount the TLS secret whenever TLS is at least partially active
	// (targetTLSMode != "disabled"), so pods in the optional phase have
	// certs available even before the user-facing flip is complete.
	if targetTLSMode != tlsModeDisabled && spec.TLS != nil {
		volumeMounts = append(volumeMounts, corev1.VolumeMount{
			Name:      "tls-certs",
			MountPath: "/tls",
			ReadOnly:  true,
		})
		volumes = append(volumes, corev1.Volume{
			Name: "tls-certs",
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{
					SecretName: spec.TLS.SecretName,
				},
			},
		})
	}

	if spec.Auth != nil && spec.Auth.Enabled != nil && *spec.Auth.Enabled && targetTLSMode != tlsModeDisabled {
		credentialsName := operatorCredentialsName(ledger)
		volumeMounts = append(volumeMounts, corev1.VolumeMount{
			Name:      "operator-credentials",
			MountPath: "/operator-credentials",
			ReadOnly:  true,
		})
		volumes = append(volumes, corev1.Volume{
			Name: "operator-credentials",
			VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{
				SecretName: operatorCredentialsSecretName(credentialsName),
			}},
		})
	}

	if len(credentials) > 0 {
		volumeMounts = append(volumeMounts, corev1.VolumeMount{
			Name:      "auth-keys",
			MountPath: "/auth-keys",
			ReadOnly:  true,
		})
		volumes = append(volumes, corev1.Volume{
			Name: "auth-keys",
			VolumeSource: corev1.VolumeSource{
				ConfigMap: &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{
						Name: authKeysConfigMapName(ledger.Name),
					},
				},
			},
		})
	}

	envVars := buildEnvVars(ledger, targetTLSMode, credentials)
	// Inject CLUSTER_SECRET only when TLS is at least partially active:
	// the secret is a static bearer token and must never travel in
	// plaintext. During a TLS toggle, the secret appears together with the
	// optional mode (rolling update phase 1), so pods on either side of
	// the rollout see consistent behavior.
	if shouldInjectClusterSecret(targetTLSMode) {
		envVars = append(envVars, secretKeyEnv(
			"CLUSTER_SECRET",
			clusterSecretName(ledger.Name),
			clusterSecretKey,
		))
	}

	container := corev1.Container{
		Name:            "ledger",
		Image:           fmt.Sprintf("%s:%s", ledger.Spec.Image.Repository, ledger.Spec.Image.Tag),
		ImagePullPolicy: pullPolicy,
		Ports:           ports,
		Env:             envVars,
		Command:         buildCommand(ledger),
		VolumeMounts:    volumeMounts,
		Resources:       ledger.Spec.Resources,
	}

	if ledger.Spec.SecurityContext != nil {
		container.SecurityContext = ledger.Spec.SecurityContext
	}
	// Probes: start from defaults, then overlay any user-provided fields.
	// In restore mode the management HTTP server only exposes /health (no
	// /livez or /readyz), so the HTTP probes would loop forever and the pod
	// would never be Ready — leaving the Service Endpoints empty and any
	// gRPC ingress unable to route restore RPC traffic. Fall back to TCP
	// probes on the gRPC port, which is sufficient to attest that the
	// restore-mode RPC server is accepting connections.
	livenessProbe := defaultLivenessProbe()
	readinessProbe := defaultReadinessProbe()
	startupProbe := defaultStartupProbe()

	if ledger.Spec.Restore {
		livenessProbe = restoreModeTCPProbe(15, 10, 3)
		readinessProbe = restoreModeTCPProbe(5, 5, 3)
		startupProbe = restoreModeTCPProbe(0, 10, 30)
	}

	container.LivenessProbe = mergeProbe(livenessProbe, ledger.Spec.LivenessProbe)
	container.ReadinessProbe = mergeProbe(readinessProbe, ledger.Spec.ReadinessProbe)
	container.StartupProbe = mergeProbe(startupProbe, ledger.Spec.StartupProbe)

	podSpec := corev1.PodSpec{
		ServiceAccountName: serviceAccountName(ledger),
		Containers:         []corev1.Container{container},
		ImagePullSecrets:   ledger.Spec.ImagePullSecrets,
		NodeSelector:       ledger.Spec.NodeSelector,
		Tolerations:        ledger.Spec.Tolerations,
	}

	if ledger.Spec.PodSecurityContext != nil {
		podSpec.SecurityContext = ledger.Spec.PodSecurityContext
	}

	if len(volumes) > 0 {
		podSpec.Volumes = volumes
	}

	// Affinity
	affinity := buildAffinity(ledger)
	if affinity != nil {
		podSpec.Affinity = affinity
	}

	if len(ledger.Spec.TopologySpreadConstraints) > 0 {
		podSpec.TopologySpreadConstraints = buildTopologySpreadConstraints(ledger)
	}

	return corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{
			Labels:      selectorLabels(ledger),
			Annotations: podAnnotations,
		},
		Spec: podSpec,
	}
}

// withKubectlRestartedAt returns the desired pod template, carrying over the
// kubectl.kubernetes.io/restartedAt annotation from the existing template when
// present. `kubectl rollout restart` works by stamping that annotation on the
// pod template; the operator rebuilds the template from the Cluster CR on every
// reconcile, so dropping the stamp would revert kubectl's patch and cancel the
// rolling restart after the first (highest-ordinal) pod (EN-1850).
//
// A value the CR explicitly provides through spec.podAnnotations wins over the
// live stamp: the CR is the source of truth, and only a key it does not manage
// is treated as user-owned StatefulSet state. Consequently, when the CR manages
// this key a direct `kubectl rollout restart` is reverted on the next reconcile;
// that configuration must restart through the CR (documented in the operator
// README).
//
// The annotations map is copied before mutation: the desired template built by
// buildStatefulSetSpec may be shared across retries of a mutate function.
func withKubectlRestartedAt(existing, desired corev1.PodTemplateSpec) corev1.PodTemplateSpec {
	restartedAt, ok := existing.Annotations[annotationKubectlRestartedAt]
	if !ok {
		return desired
	}
	if _, crManaged := desired.Annotations[annotationKubectlRestartedAt]; crManaged {
		return desired
	}

	annotations := make(map[string]string, len(desired.Annotations)+1)
	maps.Copy(annotations, desired.Annotations)
	annotations[annotationKubectlRestartedAt] = restartedAt
	desired.Annotations = annotations

	return desired
}

func buildAffinity(ledger *ledgerv1alpha1.Cluster) *corev1.Affinity {
	var affinity *corev1.Affinity

	if ledger.Spec.Affinity != nil {
		affinity = ledger.Spec.Affinity.DeepCopy()
	}

	if ledger.Spec.PodAntiAffinity == nil || !ledger.Spec.PodAntiAffinity.Enabled {
		return affinity
	}

	paa := ledger.Spec.PodAntiAffinity

	if affinity == nil {
		affinity = &corev1.Affinity{}
	}

	topologyKey := paa.TopologyKey
	if topologyKey == "" {
		topologyKey = "kubernetes.io/hostname"
	}

	selector := selectorLabels(ledger)

	if paa.Type == "hard" {
		if affinity.PodAntiAffinity == nil {
			affinity.PodAntiAffinity = &corev1.PodAntiAffinity{}
		}
		affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution = append(
			affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution,
			corev1.PodAffinityTerm{
				LabelSelector: &metav1.LabelSelector{MatchLabels: selector},
				TopologyKey:   topologyKey,
			},
		)
	} else {
		weight := paa.Weight
		if weight == 0 {
			weight = 100
		}
		if affinity.PodAntiAffinity == nil {
			affinity.PodAntiAffinity = &corev1.PodAntiAffinity{}
		}
		affinity.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution = append(
			affinity.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution,
			corev1.WeightedPodAffinityTerm{
				Weight: weight,
				PodAffinityTerm: corev1.PodAffinityTerm{
					LabelSelector: &metav1.LabelSelector{MatchLabels: selector},
					TopologyKey:   topologyKey,
				},
			},
		)
	}

	return affinity
}

// buildTopologySpreadConstraints returns a deep-copied list of the user-provided
// topologySpreadConstraints with a default LabelSelector pointing to the
// Cluster selector when the user did not supply one.
func buildTopologySpreadConstraints(ledger *ledgerv1alpha1.Cluster) []corev1.TopologySpreadConstraint {
	in := ledger.Spec.TopologySpreadConstraints
	out := make([]corev1.TopologySpreadConstraint, len(in))
	selector := selectorLabels(ledger)
	for i := range in {
		out[i] = *in[i].DeepCopy()
		if out[i].LabelSelector == nil {
			out[i].LabelSelector = &metav1.LabelSelector{MatchLabels: selector}
		}
	}

	return out
}

// buildCommand emits the shell entrypoint for the ledger container. It is
// intentionally minimal: the only logic that lives here is what depends on
// POD_INDEX (a Kubernetes concept that must not leak into the server) —
// deriving the Raft NODE_ID and choosing between bootstrap / join / restore
// for the cluster startup flag. Everything else is plain configuration and
// is passed through env vars built by buildEnvVars.
func buildCommand(ledger *ledgerv1alpha1.Cluster) []string {
	spec := &ledger.Spec

	var clusterLogic string
	if spec.Restore {
		clusterLogic = `CLUSTER_FLAG="--restore"`
	} else {
		bootstrap0 := fmt.Sprintf("%s.%s.${POD_NAMESPACE}.svc.cluster.local", podName(ledger.Name, 0), headlessServiceName(ledger.Name))
		// --join targets the RaftServer (inter-node port), not the
		// external GRPC service port. The joining node calls
		// ClusterBootstrapService.GetPeers / JoinAsLearner there,
		// gated by cluster-id metadata + cluster-secret bearer —
		// without going through the user-JWT auth pipeline.
		//
		// Restart is detected by the presence of the CLUSTER_JOINED
		// marker in the WAL directory. The marker is written by the
		// server only AFTER the cluster has accepted this node: by
		// the bootstrap path right after the initial ConfState
		// snapshot is persisted (pod-0), and by tryAddLearner right
		// after the leader returns OK / AlreadyExists on
		// JoinAsLearner (other pods). A pod whose marker is present
		// is safe to restart from its persisted ConfState with NO
		// --bootstrap/--join flag — passing --join on a restart
		// blocks indefinitely on GetPeers because the peers are
		// themselves Candidates without a leader during a cold
		// start.
		//
		// Using CLUSTER_JOINED rather than the WAL marker or a
		// snapshot-file presence check is what handles the
		// pre-registration race: NewNode writes the initial
		// learner ConfState snapshot BEFORE tryAddLearner contacts
		// the leader, so a kill in that window would otherwise look
		// like a restart on a node the cluster never accepted —
		// orphaning it on next boot. The CLUSTER_JOINED marker is
		// only written once registration is known to have
		// completed.
		raftPort := raftPortFromBindAddr(spec.BindAddr)
		clusterLogic = fmt.Sprintf(`if [ -f "%s/CLUSTER_JOINED" ]; then
  CLUSTER_FLAG=""
elif [ "$POD_INDEX" = "0" ]; then
  CLUSTER_FLAG="--bootstrap"
else
  CLUSTER_FLAG="--join %s:%d"
fi`, spec.WalDir, bootstrap0, raftPort)
	}

	script := fmt.Sprintf(`NODE_ID=$((POD_INDEX + 1))
%s
exec ./ledger-server run --node-id $NODE_ID $CLUSTER_FLAG`, clusterLogic)

	return []string{"/bin/sh", "-c", script}
}

func buildVolumeClaimTemplates(ledger *ledgerv1alpha1.Cluster) []corev1.PersistentVolumeClaim {
	var templates []corev1.PersistentVolumeClaim
	for _, definition := range persistenceVolumeDefinitions(ledger) {
		if definition.Spec.HostPath != nil {
			continue // hostPath volumes are handled as inline pod volumes
		}

		accessMode := corev1.ReadWriteOnce
		if definition.Spec.AccessMode != "" {
			accessMode = corev1.PersistentVolumeAccessMode(definition.Spec.AccessMode)
		}
		size := definition.Spec.Size
		if size.IsZero() {
			size = resource.MustParse(definition.DefaultSize)
		}

		// When deletion protection is on, stamp the label directly on the VCT so
		// the PVCs the StatefulSet controller provisions carry it from creation,
		// closing the window before reconcileVolumeProtection's first stamp pass.
		//
		// VCTs are immutable, so this born-labels PVCs only for newly-created
		// StatefulSets, and the template label cannot be changed after creation in
		// either direction. On a false->true toggle the VCT stays unlabeled; on a
		// true->false toggle it stays labeled. Existing PVCs are relabeled (or
		// unlabeled) by reconcileVolumeProtection, but PVCs born from a later
		// scale-out inherit the stale template label. reconcileVolumeProtection runs
		// in the same reconcile that bumps replicas and requeues every
		// volumeBindRequeueInterval until the new PVCs appear, then stamps/unstamps
		// them to the desired state, so the residual scale-out window is small and
		// self-healing in both directions. We accept it deliberately: closing it
		// fully would mean recreating the StatefulSet just to re-emit templates,
		// which is too disruptive for a running Raft cluster.
		var labels map[string]string
		if ledger.Spec.Persistence.DeletionProtectionEnabled() {
			labels = map[string]string{labelDeletionProtection: labelDeletionProtectionValue}
		}

		pvc := corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: definition.Name, Labels: labels},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{accessMode},
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceStorage: size,
					},
				},
			},
		}
		if definition.Spec.StorageClass != "" {
			pvc.Spec.StorageClassName = &definition.Spec.StorageClass
		}
		if definition.Spec.VolumeAttributesClassName != "" {
			pvc.Spec.VolumeAttributesClassName = &definition.Spec.VolumeAttributesClassName
		}
		templates = append(templates, pvc)
	}

	return templates
}

// pvcVolumeNames returns the names of volumes that are PVC-backed (not hostPath).
func pvcVolumeNames(persistence *ledgerv1alpha1.PersistenceSpec) []string {
	var names []string
	if persistence.WAL.IsPVC() {
		names = append(names, "wal")
	}
	if persistence.Data.IsPVC() {
		names = append(names, "data")
	}

	return names
}

// raftPortFromBindAddr extracts the port number from a bind address like "0.0.0.0:7777".
func raftPortFromBindAddr(bindAddr string) int32 {
	parts := strings.SplitN(bindAddr, ":", 2)
	if len(parts) == 2 {
		var port int32
		if _, err := fmt.Sscanf(parts[1], "%d", &port); err == nil {
			return port
		}
	}

	return 7777
}

// defaultLivenessProbe returns a sensible liveness probe for k8s that targets
// the /livez endpoint (always 200 when the process is alive).
func defaultLivenessProbe() *corev1.Probe {
	return &corev1.Probe{
		ProbeHandler: corev1.ProbeHandler{
			HTTPGet: &corev1.HTTPGetAction{
				Path: "/livez",
				Port: intstr.FromString("http"),
			},
		},
		InitialDelaySeconds: 15,
		PeriodSeconds:       10,
		FailureThreshold:    3,
	}
}

// defaultReadinessProbe returns a sensible readiness probe for k8s that targets
// the /readyz endpoint. /readyz reports 200 once the local Raft loop has
// started, regardless of leader election or quorum: it is intentionally
// permissive so the StatefulSet's OrderedReady policy can advance peer pods
// during a cold start where quorum cannot form until pod-1 and pod-2 exist.
// The stricter "leader elected, cluster healthy" signal lives on /clusterz.
func defaultReadinessProbe() *corev1.Probe {
	return &corev1.Probe{
		ProbeHandler: corev1.ProbeHandler{
			HTTPGet: &corev1.HTTPGetAction{
				Path: "/readyz",
				Port: intstr.FromString("http"),
			},
		},
		InitialDelaySeconds: 5,
		PeriodSeconds:       5,
		FailureThreshold:    3,
	}
}

// defaultStartupProbe returns a startup probe that gives the process up to
// 5 minutes (failureThreshold 30 * periodSeconds 10) to finish initialising.
// This prevents the liveness probe from killing pods that are warming up a
// large Pebble database on cold start.
func defaultStartupProbe() *corev1.Probe {
	return &corev1.Probe{
		ProbeHandler: corev1.ProbeHandler{
			HTTPGet: &corev1.HTTPGetAction{
				Path: "/livez",
				Port: intstr.FromString("http"),
			},
		},
		PeriodSeconds:    10,
		FailureThreshold: 30,
	}
}

// restoreModeTCPProbe returns a TCP probe targeting the gRPC port. Restore
// mode does not expose /livez or /readyz on the management HTTP server, so
// the standard HTTP probes would never succeed.
func restoreModeTCPProbe(initialDelay, period, failureThreshold int32) *corev1.Probe {
	return &corev1.Probe{
		ProbeHandler: corev1.ProbeHandler{
			TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromString("grpc")},
		},
		InitialDelaySeconds: initialDelay,
		PeriodSeconds:       period,
		FailureThreshold:    failureThreshold,
	}
}

// mergeProbe overlays user-provided probe fields on top of a default probe.
// If override is nil, the default is returned unchanged.
// The ProbeHandler is replaced entirely if any handler is set in the override;
// scalar fields are overridden only when non-zero.
func mergeProbe(base, override *corev1.Probe) *corev1.Probe {
	if override == nil {
		return base
	}

	merged := base.DeepCopy()

	// Handler: replace entirely if the override specifies one.
	if override.HTTPGet != nil || override.TCPSocket != nil || override.Exec != nil || override.GRPC != nil {
		merged.ProbeHandler = override.ProbeHandler
	}

	if override.InitialDelaySeconds != 0 {
		merged.InitialDelaySeconds = override.InitialDelaySeconds
	}
	if override.TimeoutSeconds != 0 {
		merged.TimeoutSeconds = override.TimeoutSeconds
	}
	if override.PeriodSeconds != 0 {
		merged.PeriodSeconds = override.PeriodSeconds
	}
	if override.SuccessThreshold != 0 {
		merged.SuccessThreshold = override.SuccessThreshold
	}
	if override.FailureThreshold != 0 {
		merged.FailureThreshold = override.FailureThreshold
	}
	if override.TerminationGracePeriodSeconds != nil {
		merged.TerminationGracePeriodSeconds = override.TerminationGracePeriodSeconds
	}

	return merged
}

// volumeClaimTemplatesChanged returns true if the set of VolumeClaimTemplate
// names differs between the existing and desired StatefulSet specs.
// This is used to detect when a volume switches between PVC and hostPath modes,
// requiring the StatefulSet to be recreated (VCTs are immutable after creation).
func volumeClaimTemplatesChanged(existing, desired []corev1.PersistentVolumeClaim) bool {
	existingNames := make([]string, len(existing))
	for i, pvc := range existing {
		existingNames[i] = pvc.Name
	}
	desiredNames := make([]string, len(desired))
	for i, pvc := range desired {
		desiredNames[i] = pvc.Name
	}

	slices.Sort(existingNames)
	slices.Sort(desiredNames)

	return !slices.Equal(existingNames, desiredNames)
}
