package controller

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/google/uuid"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

// ClusterReconciler reconciles a Cluster object.
type ClusterReconciler struct {
	client.Client

	APIReader client.Reader

	Scheme    *runtime.Scheme
	Config    *rest.Config
	Clientset kubernetes.Interface
	Recorder  record.EventRecorder
	// stopVersions overrides the shipped boundary list in focused tests.
	stopVersions []string
	// OperatorVersion is the release version embedded in the running binary.
	OperatorVersion string

	claimTemplateRetries claimTemplateRetries
}

const operatorCredentialsFinalizer = "ledger.formance.com/operator-credentials"

var errCredentialsAuthValidationUnavailable = errors.New("credentials auth validation unavailable")

// +kubebuilder:rbac:groups=ledger.formance.com,resources=clusters,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=ledger.formance.com,resources=clusters/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=ledger.formance.com,resources=clusters/finalizers,verbs=update
// +kubebuilder:rbac:groups=ledger.formance.com,resources=credentials,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=apps,resources=statefulsets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=services;serviceaccounts,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=delete;get;list;patch
// +kubebuilder:rbac:groups="",resources=persistentvolumes,verbs=get;list;patch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list
// +kubebuilder:rbac:groups="",resources=pods/exec,verbs=create
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=networking.k8s.io,resources=ingresses,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=externaldns.k8s.io,resources=dnsendpoints,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=admissionregistration.k8s.io,resources=validatingadmissionpolicybindings,verbs=get;list;watch

// Reconcile handles the reconciliation loop for Cluster resources.
func (r *ClusterReconciler) Reconcile(ctx context.Context, req ctrl.Request) (result ctrl.Result, retErr error) {
	logger := log.FromContext(ctx)

	// Fetch the Cluster CR
	ledger := &ledgerv1alpha1.Cluster{}
	if err := r.Get(ctx, req.NamespacedName, ledger); err != nil {
		if apierrors.IsNotFound(err) {
			r.claimTemplateRetries.forget(req.NamespacedName)
		}

		return ctrl.Result{}, ignoreNotFound(err)
	}

	// Credentials is cluster-scoped while Cluster is namespaced, so Kubernetes
	// cannot garbage-collect the generated credential through an owner reference.
	// Use a Cluster finalizer to remove it explicitly. Claims detached by a
	// stopped upgrade are not garbage-collected either.
	if !ledger.DeletionTimestamp.IsZero() {
		r.claimTemplateRetries.forget(req.NamespacedName)
		if err := r.deleteOperatorCredentials(ctx, ledger); err != nil {
			return ctrl.Result{}, fmt.Errorf("deleting operator Credentials: %w", err)
		}
		if controllerutil.ContainsFinalizer(ledger, operatorCredentialsFinalizer) {
			controllerutil.RemoveFinalizer(ledger, operatorCredentialsFinalizer)
			if err := r.Update(ctx, ledger); err != nil {
				return ctrl.Result{}, fmt.Errorf("removing operator Credentials finalizer: %w", err)
			}
		}

		return r.finalizeUpgradeClaims(ctx, ledger)
	}
	if !controllerutil.ContainsFinalizer(ledger, operatorCredentialsFinalizer) {
		controllerutil.AddFinalizer(ledger, operatorCredentialsFinalizer)
		if err := r.Update(ctx, ledger); err != nil {
			return ctrl.Result{}, fmt.Errorf("adding operator Credentials finalizer: %w", err)
		}
	}

	// Commit the identity before any resource can start a Ledger process. An
	// update conflict aborts this reconcile; the next read uses the winning ID.
	if ledger.Spec.ClusterID == "" {
		generated, err := uuid.NewRandom()
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("generating cluster ID: %w", err)
		}
		ledger.Spec.ClusterID = generated.String()
		if err := r.Update(ctx, ledger); err != nil {
			return ctrl.Result{}, fmt.Errorf("persisting generated cluster ID: %w", err)
		}
	}

	// Clear the persisted Phase before stepping through reconcile so a
	// previously parked "Error" does not survive once the user fixes the
	// underlying issue. Steps that detect an error (validateSpec, drift
	// guard) re-set Phase=Error before returning; updateStatus recomputes
	// from StatefulSet readiness when Phase stays empty.
	ledger.Status.Phase = ""

	// Apply hardcoded defaults (fills remaining zero-value fields).
	applyDefaults(ledger)

	// Resolve endpoints early so they are always set in status, even if
	// later reconciliation steps fail (e.g. StatefulSet scale-down).
	ledger.Status.Endpoints = resolveEndpoints(ledger)

	// Always persist status (endpoints, conditions) at the end, even on error.
	defer func() {
		if statusErr := r.updateStatus(ctx, ledger); statusErr != nil {
			logger.Error(statusErr, "failed to update status")
		}
	}()
	// Runs before the status write above (deferred calls run last-in,
	// first-out): any step that met an object it does not control under a
	// derived name surfaces the conflict through the persisted status.
	defer func() {
		result, retErr = r.reportResourceNameConflict(ctx, ledger, result, retErr)
	}()

	// Restore an interrupted claim-template replacement before applying any new
	// desired changes, including an invalid spec or a changed RC target.
	if handled, result, err := r.resumeClaimTemplateRecovery(ctx, ledger); handled || err != nil {
		return result, err
	}

	// An in-flight drain owns the workload until its release completes. This
	// also lets annotation removal reopen admission even if a later spec edit
	// is invalid or a rollout would otherwise start.
	if ledger.Status.Drain != nil {
		return r.reconcileAnnotatedDrain(ctx, ledger, r.PreflightDrainBarrier, r.EnsureDrainBarrier, r.EnsureDrainReleased)
	}

	versionReason, versionErr := validateLedgerVersion(ledger, r.OperatorVersion)
	versionStatus := metav1.ConditionTrue
	versionMessage := "Declared Ledger image tag does not exceed the Ledger Operator release"
	if versionReason == "DevelopmentVersions" {
		versionStatus = metav1.ConditionUnknown
		versionMessage = fmt.Sprintf("development versions %q and %q cannot be compared", ledger.Spec.Image.Tag, r.OperatorVersion)
	}
	if versionErr != nil {
		versionStatus = metav1.ConditionFalse
		versionMessage = versionErr.Error()
	}
	meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{
		Type:               "VersionCompatible",
		Status:             versionStatus,
		Reason:             versionReason,
		Message:            versionMessage,
		ObservedGeneration: ledger.Generation,
	})
	if versionErr != nil {
		ledger.Status.Phase = "Error"

		return ctrl.Result{}, nil
	}

	// Suspension owns the workload before validation, auth-key rollout and
	// ordinary scale-down can touch it. A resumed cluster uses the existing
	// template until all old members have recovered.
	activeSuspension := ledger.Status.Suspension != nil && ledger.Status.Suspension.Phase != suspensionPhaseRunning
	readyForSuspension := ledger.Spec.Disabled && ledger.Status.Upgrade == nil
	if readyForSuspension && !activeSuspension {
		// A TLS toggle must finish through its ordinary rolling update before
		// suspension freezes the workload. TLSRollout is also retained in a
		// healthy required-TLS cluster, so its presence is not a transition.
		sts, err := r.fetchExistingStatefulSet(ctx, ledger)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("fetching StatefulSet for suspension TLS gate: %w", err)
		}
		if sts == nil {
			meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{
				Type:               "ConfigValid",
				Status:             metav1.ConditionFalse,
				Reason:             "ValidationFailed",
				Message:            "disabled requires an existing running Cluster; create it enabled, then disable it",
				ObservedGeneration: ledger.Generation,
			})
			ledger.Status.Phase = "Error"

			return ctrl.Result{}, nil
		}
		if currentTLSModeFromStatefulSet(sts) != desiredTLSMode(ledger) {
			readyForSuspension = false
		}
	}
	if activeSuspension || readyForSuspension {
		result, err := r.reconcileSuspension(ctx, ledger, podExecWithTimeout)

		return result, err
	}

	// Validate spec — report errors via status condition instead of retrying.
	if err := validateSpec(ledger); err != nil {
		meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{
			Type:               "ConfigValid",
			Status:             metav1.ConditionFalse,
			Reason:             "ValidationFailed",
			Message:            err.Error(),
			ObservedGeneration: ledger.Generation,
		})
		ledger.Status.Phase = "Error"

		return ctrl.Result{}, nil // Don't requeue; wait for spec change.
	}
	if err := r.validateCredentialsAuthCompatibility(ctx, ledger); err != nil {
		if errors.Is(err, errCredentialsAuthValidationUnavailable) {
			return ctrl.Result{}, err
		}

		meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{
			Type:               "ConfigValid",
			Status:             metav1.ConditionFalse,
			Reason:             "ValidationFailed",
			Message:            err.Error(),
			ObservedGeneration: ledger.Generation,
		})
		ledger.Status.Phase = "Error"

		return ctrl.Result{}, nil
	}

	// Check the live image before reconciling any resource. The Cluster API has
	// no source-version field: the current StatefulSet template is the source of
	// truth for an RC transition.
	existingStatefulSet, err := r.fetchExistingStatefulSet(ctx, ledger)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("fetching StatefulSet for RC upgrade validation: %w", err)
	}
	var rcUpgradeError error
	switch {
	case ledger.Status.Upgrade != nil:
		if ledger.Spec.Image.Tag != ledger.Status.Upgrade.Target {
			rcUpgradeError = fmt.Errorf("stopped upgrade is in progress; restore spec.image.tag to %s", ledger.Status.Upgrade.Target)
		}
	case existingStatefulSet == nil:
		rcUpgradeError = r.validateRCUpgradeWithoutStatefulSet(ctx, ledger)
	default:
		rcUpgradeError = validateRCUpgrade(ledger.Spec.Image.Tag, existingStatefulSet)
	}
	if rcUpgradeError != nil {
		meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{
			Type:               "ConfigValid",
			Status:             metav1.ConditionFalse,
			Reason:             "ValidationFailed",
			Message:            rcUpgradeError.Error(),
			ObservedGeneration: ledger.Generation,
		})
		if ledger.Status.Upgrade != nil {
			meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{
				Type: "Upgrade", Status: metav1.ConditionFalse, Reason: "Blocked",
				Message: rcUpgradeError.Error(), ObservedGeneration: ledger.Generation,
			})
		}
		ledger.Status.Phase = "Error"

		return ctrl.Result{}, nil
	}
	if err := validatePeerPortImmutability(ledger, existingStatefulSet); err != nil {
		meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{
			Type:               "PeerPortImmutable",
			Status:             metav1.ConditionFalse,
			Reason:             "PeerPortChanged",
			Message:            err.Error(),
			ObservedGeneration: ledger.Generation,
		})
		ledger.Status.Phase = "Error"

		return ctrl.Result{}, nil
	}
	meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{
		Type:               "PeerPortImmutable",
		Status:             metav1.ConditionTrue,
		Reason:             "Stable",
		Message:            "grpcPeerPort matches the existing StatefulSet",
		ObservedGeneration: ledger.Generation,
	})

	// Clear any previous validation failure.
	meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{
		Type:               "ConfigValid",
		Status:             metav1.ConditionTrue,
		Reason:             "Valid",
		ObservedGeneration: ledger.Generation,
	})
	// Prune optional Services whose spec marks them disabled BEFORE running
	// the drift guard: an edit that both disables a Service and tweaks
	// additionalLabels would otherwise abort on drift detected on the
	// primary Service / StatefulSet, leaving the optional Service stranded.
	if err := r.pruneDisabledOptionalServices(ctx, ledger); err != nil {
		return ctrl.Result{}, fmt.Errorf("pruning disabled optional services: %w", err)
	}

	// Reject spec.additionalLabels changes that would mutate the immutable
	// selector of an existing Service / StatefulSet. The reconcile is skipped
	// (no requeue) and the user gets a SelectorImmutable=false condition
	// pointing at the offending objects.
	if err := r.validateSelectorImmutability(ctx, ledger); err != nil {
		if errors.Is(err, errSelectorDrift) {
			meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{
				Type:               "SelectorImmutable",
				Status:             metav1.ConditionFalse,
				Reason:             "SelectorDrift",
				Message:            err.Error(),
				ObservedGeneration: ledger.Generation,
			})
			ledger.Status.Phase = "Error"

			return ctrl.Result{}, nil
		}

		return ctrl.Result{}, fmt.Errorf("validating selector immutability: %w", err)
	}
	meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{
		Type:               "SelectorImmutable",
		Status:             metav1.ConditionTrue,
		Reason:             "Stable",
		ObservedGeneration: ledger.Generation,
	})

	// Warn when hostPath volumes are used without node scheduling constraints.
	if hasHostPathVolume(ledger) && len(ledger.Spec.NodeSelector) == 0 && ledger.Spec.Affinity == nil {
		meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{
			Type:               "HostPathSchedulingWarning",
			Status:             metav1.ConditionTrue,
			Reason:             "NoNodeSelector",
			Message:            "hostPath volumes are configured but no nodeSelector or affinity is set; pods may be scheduled on nodes without the expected mount path",
			ObservedGeneration: ledger.Generation,
		})
	} else {
		meta.RemoveStatusCondition(&ledger.Status.Conditions, "HostPathSchedulingWarning")
	}

	// Warn when a ledger opts into deletion protection but no cluster-scoped
	// protection policy is installed. The operator still stamps the label, but
	// with no policy selecting it the volumes are not actually protected — surface
	// that instead of silently no-op'ing. We detect "installed" by probing the
	// actual ValidatingAdmissionPolicyBinding rather than this release's own Helm
	// flag: in a multi-release setup a sibling release (pvcProtection.enabled=false)
	// still stamps the label and the owning release's cluster-wide binding protects
	// it, so keying off the local flag would falsely report unprotected.
	if r.Clientset != nil {
		inactive := false
		if ledger.Spec.Persistence.DeletionProtectionEnabled() {
			installed, err := r.deletionProtectionPolicyInstalled(ctx)
			if err != nil {
				return ctrl.Result{}, fmt.Errorf("checking volume deletion-protection policy: %w", err)
			}
			inactive = !installed
		}

		if inactive {
			meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{
				Type:               "DeletionProtectionInactive",
				Status:             metav1.ConditionTrue,
				Reason:             "ClusterPolicyNotInstalled",
				Message:            "spec.persistence.deletionProtection is set but no cluster-scoped volume protection policy is installed (Helm pvcProtection.enabled on no release); volumes are NOT protected",
				ObservedGeneration: ledger.Generation,
			})
			if r.Recorder != nil {
				r.Recorder.Event(ledger, corev1.EventTypeWarning, "DeletionProtectionInactive",
					"deletion protection requested but no cluster policy is installed; volumes are NOT protected")
			}
		} else {
			meta.RemoveStatusCondition(&ledger.Status.Conditions, "DeletionProtectionInactive")
		}
	}

	// Keep dependencies needed by old and replacement pods available while the
	// stop gate holds all workload mutations. A missing headless Service prevents
	// ledgerctl from reaching the old voters; a missing TLS Secret prevents
	// replacement pods from starting.
	if err := r.reconcileHeadlessService(ctx, ledger); err != nil {
		return ctrl.Result{}, fmt.Errorf("reconciling HeadlessService: %w", err)
	}
	if err := r.reconcileClusterSecretForTLSState(ctx, ledger, false); err != nil {
		return ctrl.Result{}, fmt.Errorf("reconciling ClusterSecret: %w", err)
	}
	if ledger.Status.Upgrade != nil {
		if err := r.reconcileServiceAccount(ctx, ledger); err != nil {
			return ctrl.Result{}, fmt.Errorf("reconciling ServiceAccount during stopped upgrade: %w", err)
		}
		if _, _, err := r.reconcileAuthKeysWithDeletion(ctx, ledger, false); err != nil {
			return ctrl.Result{}, fmt.Errorf("reconciling AuthKeys during stopped upgrade: %w", err)
		}
	}
	// A persisted scale-down cleanup marker lives on the source StatefulSet.
	// Finish that cleanup before the stopped-upgrade gate may delete it.
	if err := r.cleanupPendingScaleDownPVCs(ctx, ledger, existingStatefulSet); err != nil {
		return ctrl.Result{}, fmt.Errorf("completing pending scale-down PVC cleanup before stopped upgrade: %w", err)
	}

	// The stop gate runs before any generic template mutation, including the
	// scale-down and immutable claim-template recreation paths.
	proceed, upgradeResult, err := r.reconcileRequiredUpgrade(ctx, ledger, existingStatefulSet)
	if err != nil {
		meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{Type: "Upgrade", Status: metav1.ConditionFalse, Reason: "Blocked", Message: err.Error(), ObservedGeneration: ledger.Generation})
		ledger.Status.Phase = "Error"

		return ctrl.Result{}, fmt.Errorf("reconciling required stopped upgrade: %w", err)
	}
	if !proceed {
		ledger.Status.Phase = "Pending"

		return upgradeResult, nil
	}

	// Compute spec hash for rolling updates
	specHash := computeSpecHash(&ledger.Spec)

	// Reconcile sub-resources in order
	reconcilers := []struct {
		name string
		fn   func(context.Context, *ledgerv1alpha1.Cluster) error
	}{
		{"ServiceAccount", r.reconcileServiceAccount},
		{"Service", r.reconcileService},
		{"GrpcService", r.reconcileGrpcService},
		{"Ingress", r.reconcileIngress},
		{"IngressGrpc", r.reconcileIngressGrpc},
		{"DNSEndpoint", r.reconcileDNSEndpoint},
		{"NetworkPolicy", r.reconcileNetworkPolicy},
	}

	for _, rec := range reconcilers {
		if err := rec.fn(ctx, ledger); err != nil {
			logger.Error(err, "failed to reconcile", "resource", rec.name)

			return ctrl.Result{}, fmt.Errorf("reconciling %s: %w", rec.name, err)
		}
	}

	operatorCredentialReady, err := r.reconcileOperatorCredentials(ctx, ledger)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("reconciling operator Credentials: %w", err)
	}

	// Reconcile the cluster-secret before the Credentials gate. Recovery of a
	// managed Secret must remain available while operator credentials are being
	// created or redistributed, because existing Pods may still reference it.
	// Deletion is deferred until after the StatefulSet pass below so no live pod
	// references a deleted Secret.
	if err := r.reconcileClusterSecretForTLSState(ctx, ledger, false); err != nil {
		logger.Error(err, "failed to reconcile cluster secret")

		return ctrl.Result{}, fmt.Errorf("reconciling ClusterSecret: %w", err)
	}

	if ledger.Spec.Auth != nil && ledger.Spec.Auth.Enabled != nil && *ledger.Spec.Auth.Enabled && !operatorCredentialReady {
		meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{
			Type:               "OperatorCredentialsPending",
			Status:             metav1.ConditionTrue,
			Reason:             "CredentialsNotReady",
			Message:            "waiting for the operator-managed Credentials keypair to be distributed",
			ObservedGeneration: ledger.Generation,
		})

		return r.reconcilePendingOperatorCredentials(ctx, ledger)
	}
	meta.RemoveStatusCondition(&ledger.Status.Conditions, "OperatorCredentialsPending")

	// Reconcile auth keys from Credentials (before StatefulSet).
	credentials, pendingReason, err := r.reconcileAuthKeys(ctx, ledger)
	if err != nil {
		logger.Error(err, "failed to reconcile auth keys")

		return ctrl.Result{}, fmt.Errorf("reconciling AuthKeys: %w", err)
	}

	// Fail-safe (EN-1487): the auth-key set cannot be safely reconciled yet.
	// reconcileAuthKeys may have refreshed the ConfigMap's authorization metadata
	// (carrying last-known key material forward), but we must NOT reconcile the
	// StatefulSet now: rolling it while the key set is empty or would drop a
	// still-authorized key risks emitting AUTH_ENABLED=true without a complete
	// Ed25519 key set and crash-looping a healthy cluster. Defer ONLY the
	// StatefulSet pod-template pass, keep the current template, surface
	// AuthKeysPending, and requeue; the Credentials watch also reconverges the
	// moment distribution completes. The structured reason distinguishes the empty
	// (none distributed) path from the incomplete-carried-set path so the
	// condition/event is accurate for both. Side-effects that do NOT roll the pod
	// template on absent keys (the cluster-secret above, volume protection below)
	// keep running so a prolonged freeze never strands them.
	if pendingReason.pending() {
		meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{
			Type:               "AuthKeysPending",
			Status:             metav1.ConditionTrue,
			Reason:             string(pendingReason),
			Message:            pendingReason.conditionMessage(),
			ObservedGeneration: ledger.Generation,
		})
		if r.Recorder != nil {
			r.Recorder.Event(ledger, corev1.EventTypeWarning, "AuthKeysPending",
				pendingReason.conditionMessage())
		}

		// Option A (EN-1487): the StatefulSet template/rollout pass stays deferred
		// while pending, but volume deletion-protection must NOT be gated behind
		// that early return — it is independent of the auth-keys wiring and must
		// keep tracking spec.persistence.deletionProtection (e.g. a scaled-out
		// PVC/PV must still be stamped, or an opt-out unstamped) even during a
		// prolonged Credentials-churn window. Run it here; its requeue folds into
		// the pending requeue below (same short interval), so a volume still
		// converging does not lose the AuthKeysPending re-check.
		if _, err := r.reconcileVolumeProtectionPass(ctx, ledger); err != nil {
			logger.Error(err, "failed to reconcile volume protection while auth keys pending")

			return ctrl.Result{}, fmt.Errorf("reconciling volume protection while auth keys pending: %w", err)
		}

		return ctrl.Result{RequeueAfter: authKeysPendingRequeueInterval}, nil
	}

	// Auth keys resolved (or none match at all): clear any pending condition.
	meta.RemoveStatusCondition(&ledger.Status.Conditions, "AuthKeysPending")

	// StatefulSet needs the specHash and credentials info
	stsResult, err := r.reconcileStatefulSet(ctx, ledger, specHash, credentials)
	if err != nil {
		logger.Error(err, "failed to reconcile StatefulSet")

		return ctrl.Result{}, fmt.Errorf("reconciling StatefulSet: %w", err)
	}
	if ledger.Status.ClaimTemplateRecovery != nil {
		// The saved workload owns recovery. Do not start a drain or remove
		// dependencies while its StatefulSet may be absent.
		return stsResult, nil
	}
	// The normal workload pass can now apply the refreshed key projection.
	meta.RemoveStatusCondition(&ledger.Status.Conditions, "AuthKeysRolloutDeferred")

	// Now that reconcileStatefulSet has run (not pending), the pod template has
	// dropped the CLUSTER_SECRET SecretKeyRef if TLS is disabled — so it is finally
	// safe to delete a now-unreferenced cluster-secret. mayDelete=true performs the
	// deferred TLS-off cleanup the pre-gate pass intentionally skipped.
	if err := r.reconcileClusterSecretForTLSState(ctx, ledger, true); err != nil {
		logger.Error(err, "failed to reconcile cluster secret after StatefulSet")

		return ctrl.Result{}, fmt.Errorf("reconciling ClusterSecret after StatefulSet: %w", err)
	}
	markResourceNamesOwned(ledger)

	drainResult, err := r.reconcileAnnotatedDrain(ctx, ledger, r.PreflightDrainBarrier, r.EnsureDrainBarrier, r.EnsureDrainReleased)
	if err != nil || drainResult.Requeue || drainResult.RequeueAfter > 0 {
		return drainResult, err
	}

	return stsResult, nil
}

// Keep volume deletion protection current while operator credentials are pending.
func (r *ClusterReconciler) reconcilePendingOperatorCredentials(ctx context.Context, ledger *ledgerv1alpha1.Cluster) (ctrl.Result, error) {
	result, err := r.reconcileVolumeProtectionPass(ctx, ledger)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("reconciling volume protection while operator credentials pending: %w", err)
	}
	if !result.IsZero() {
		return result, nil
	}

	return ctrl.Result{RequeueAfter: authKeysPendingRequeueInterval}, nil
}

// validateCredentialsAuthCompatibility rejects an explicit auth opt-out when
// a user Credentials resource selects the Cluster. An omitted auth.enabled
// field is a deliberate no-auth default: matching Credentials are ignored by
// reconcileAuthKeys and must not auto-enable the server.
func (r *ClusterReconciler) validateCredentialsAuthCompatibility(ctx context.Context, ledger *ledgerv1alpha1.Cluster) error {
	if ledger.Spec.Auth == nil || ledger.Spec.Auth.Enabled == nil || *ledger.Spec.Auth.Enabled {
		return nil
	}

	var list ledgerv1alpha1.CredentialsList
	if err := r.List(ctx, &list); err != nil {
		return fmt.Errorf("%w: listing Credentials for auth validation: %w", errCredentialsAuthValidationUnavailable, err)
	}

	clusterLabels := labels.Set(ledger.Labels)
	operatorSelector := operatorCredentialsSelectorValue(ledger)
	for i := range list.Items {
		credentials := &list.Items[i]
		if credentials.Labels[labelOperatorCredential] == operatorSelector && ownedOperatorCredentials(credentials, ledger) {
			continue
		}
		selector, err := metav1.LabelSelectorAsSelector(&credentials.Spec.Selector)
		if err != nil {
			continue
		}
		if selector.Matches(clusterLabels) {
			return fmt.Errorf("auth.enabled=false conflicts with Credentials %q selecting this Cluster; remove the Credentials or enable authentication", credentials.Name)
		}
	}

	return nil
}

func validatePeerPortImmutability(ledger *ledgerv1alpha1.Cluster, statefulSet *appsv1.StatefulSet) error {
	if statefulSet == nil || len(statefulSet.Spec.Template.Spec.Containers) == 0 {
		return nil
	}

	for _, env := range statefulSet.Spec.Template.Spec.Containers[0].Env {
		if env.Name != "GRPC_PEER_PORT" {
			continue
		}
		persistedPort, err := strconv.ParseInt(env.Value, 10, 32)
		if err != nil {
			return fmt.Errorf("existing StatefulSet has invalid GRPC_PEER_PORT %q: %w", env.Value, err)
		}
		if persistedPort != int64(grpcPeerPort(ledger)) {
			return fmt.Errorf("grpcPeerPort is immutable after initialization: StatefulSet uses %d, requested %d", persistedPort, grpcPeerPort(ledger))
		}

		return nil
	}

	// StatefulSets created before the peer-port split have no marker. Allow one
	// reconciliation to add it; subsequent edits are rejected by this guard.
	return nil
}

// deletionProtectionPolicyInstalled reports whether the cluster-scoped volume
// deletion-protection policy is installed, by probing for the fixed-name PVC
// ValidatingAdmissionPolicyBinding. This reflects actual cluster state regardless
// of which operator release owns the singleton, so it stays correct in the
// documented multi-release setup where a sibling release (pvcProtection.enabled=false)
// relies on the owning release's binding to protect its volumes.
func (r *ClusterReconciler) deletionProtectionPolicyInstalled(ctx context.Context) (bool, error) {
	_, err := r.Clientset.AdmissionregistrationV1().
		ValidatingAdmissionPolicyBindings().
		Get(ctx, volumeProtectionPVCBindingName, metav1.GetOptions{})
	// Not installed (binding absent) — or the cluster predates ValidatingAdmissionPolicy
	// (GA in Kubernetes >= 1.30): the resource type is unregistered there, so the API
	// server answers the GET with a 404, which IsNotFound also matches (unknown reason +
	// code 404). Either way the policy is not acting on any volume, so report not-installed
	// rather than erroring the reconcile — deletionProtection now defaults on, so this
	// probe runs on every reconcile.
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("getting ValidatingAdmissionPolicyBinding %s: %w", volumeProtectionPVCBindingName, err)
	}

	return true, nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *ClusterReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&ledgerv1alpha1.Cluster{}).
		Owns(&appsv1.StatefulSet{}).
		Owns(&corev1.Service{}).
		Owns(&corev1.ServiceAccount{}).
		Owns(&corev1.ConfigMap{}).
		Owns(&networkingv1.Ingress{}).
		Owns(&networkingv1.NetworkPolicy{}).
		Watches(&ledgerv1alpha1.Credentials{}, handler.EnqueueRequestsFromMapFunc(r.credentialsToClusters)).
		Complete(r)
}

func (r *ClusterReconciler) updateStatus(ctx context.Context, ledger *ledgerv1alpha1.Cluster) error {
	// Re-fetch the latest version to avoid conflict on status update.
	latest := &ledgerv1alpha1.Cluster{}
	if err := r.Get(ctx, types.NamespacedName{
		Name:      ledger.Name,
		Namespace: ledger.Namespace,
	}, latest); err != nil {
		return err
	}

	// ledger was fetched fresh at the top of Reconcile and this reconciler is the
	// primary writer of Cluster status conditions, so its non-volume conditions
	// are the authoritative desired set after this pass — including conditions removed
	// during reconcile (e.g. DeletionProtectionInactive once the cluster policy is
	// installed or protection is disabled). Assign it onto the freshly-fetched latest
	// so those removals are persisted. Volume expansion conditions have a separate
	// writer and are merged from the latest object below.
	volumeConditions := make([]metav1.Condition, 0, 2)
	for _, condition := range latest.Status.Conditions {
		if isVolumeExpansionCondition(condition) {
			volumeConditions = append(volumeConditions, condition)
		}
	}
	latest.Status.Conditions = latest.Status.Conditions[:0]
	for _, condition := range ledger.Status.Conditions {
		if !isVolumeExpansionCondition(condition) {
			latest.Status.Conditions = append(latest.Status.Conditions, condition)
		}
	}
	for _, condition := range volumeConditions {
		meta.SetStatusCondition(&latest.Status.Conditions, condition)
	}

	// Preserve the phase set during reconciliation (e.g. "Degraded" from
	// validation failure) before we try to recompute from StatefulSet state.
	reconciledPhase := ledger.Status.Phase
	replicas := int32(3)
	if latest.Spec.Replicas != nil {
		replicas = *latest.Spec.Replicas
	}

	// Get the StatefulSet to read ready replicas
	sts := &appsv1.StatefulSet{}
	err := r.Get(ctx, types.NamespacedName{
		Name:      resourceName(ledger.Name),
		Namespace: ledger.Namespace,
	}, sts)
	if err == nil && notControlledBy(sts, ledger) {
		// Never report the readiness of a StatefulSet this Cluster did not
		// create.
		err = apierrors.NewNotFound(appsv1.Resource("statefulsets"), sts.Name)
	}
	if err != nil {
		if apierrors.IsNotFound(err) {
			// If the reconciler already set a phase (e.g. "Degraded" from
			// validation), keep it; otherwise default to "Pending".
			if reconciledPhase != "" {
				latest.Status.Phase = reconciledPhase
			} else {
				latest.Status.Phase = "Pending"
			}
			latest.Status.ReadyReplicas = 0
		} else {
			return err
		}
	} else {
		latest.Status.ReadyReplicas = sts.Status.ReadyReplicas

		switch {
		// An "Error" phase is set when reconciliation hit a hard stop
		// (invalid spec, selector drift). Keep it visible — recomputing
		// from StatefulSet readiness would mask the blocked state for
		// users and automation that key off .status.phase.
		case reconciledPhase == "Error" || reconciledPhase == "Suspended" || reconciledPhase == "SuspensionBlocked" || reconciledPhase == "Quiescing" || reconciledPhase == "Stopping" || reconciledPhase == "Starting" || reconciledPhase == "Verifying" || reconciledPhase == "Opening":
			latest.Status.Phase = reconciledPhase
		case latest.Status.Upgrade != nil:
			latest.Status.Phase = "Pending"
		case sts.Status.ReadyReplicas == replicas:
			latest.Status.Phase = "Running"
		case sts.Status.ReadyReplicas > 0:
			latest.Status.Phase = "Degraded"
		default:
			latest.Status.Phase = "Pending"
		}
	}

	latest.Status.ObservedGeneration = latest.Generation
	latest.Status.Endpoints = ledger.Status.Endpoints
	latest.Status.TLSMigrationPhase = ledger.Status.TLSMigrationPhase
	latest.Status.Upgrade = ledger.Status.Upgrade
	latest.Status.Suspension = ledger.Status.Suspension

	// Set condition
	condition := metav1.Condition{
		Type:               "Ready",
		ObservedGeneration: latest.Generation,
		LastTransitionTime: metav1.Now(),
	}
	if latest.Status.Phase == "Running" {
		condition.Status = metav1.ConditionTrue
		condition.Reason = "AllReplicasReady"
		condition.Message = "All replicas are ready"
	} else {
		condition.Status = metav1.ConditionFalse
		condition.Reason = "ReplicasNotReady"
		condition.Message = fmt.Sprintf("%d/%d replicas ready", latest.Status.ReadyReplicas, replicas)
		if versionCondition := meta.FindStatusCondition(latest.Status.Conditions, "VersionCompatible"); versionCondition != nil && versionCondition.Status == metav1.ConditionFalse {
			condition.Reason = versionCondition.Reason
			condition.Message = versionCondition.Message
		}
	}
	meta.SetStatusCondition(&latest.Status.Conditions, condition)

	return r.Status().Update(ctx, latest)
}

// resolveEndpoints computes the external or internal endpoints for a Cluster.
func resolveEndpoints(ledger *ledgerv1alpha1.Cluster) *ledgerv1alpha1.EndpointsStatus {
	// gRPC endpoint
	var grpcHost string
	if ledger.Spec.IngressGrpc != nil && ledger.Spec.IngressGrpc.Enabled && len(ledger.Spec.IngressGrpc.Hosts) > 0 {
		grpcHost = ledger.Spec.IngressGrpc.Hosts[0].Host
	}

	// HTTP endpoint
	var httpHost string
	var httpTLS bool
	if ledger.Spec.Ingress != nil && ledger.Spec.Ingress.Enabled && len(ledger.Spec.Ingress.Hosts) > 0 {
		httpHost = ledger.Spec.Ingress.Hosts[0].Host
		httpTLS = len(ledger.Spec.Ingress.TLS) > 0
	}

	external := grpcHost != "" || httpHost != ""

	grpcEndpoint := fmt.Sprintf("%s.%s.svc.cluster.local:8888", resourceName(ledger.Name), ledger.Namespace)
	if grpcHost != "" {
		grpcEndpoint = grpcHost + ":443"
	}

	httpEndpoint := fmt.Sprintf("http://%s.%s.svc.cluster.local:9000", resourceName(ledger.Name), ledger.Namespace)
	if httpHost != "" {
		scheme := "http"
		if httpTLS {
			scheme = "https"
		}
		httpEndpoint = fmt.Sprintf("%s://%s", scheme, httpHost)
	}

	return &ledgerv1alpha1.EndpointsStatus{
		GRPC:     grpcEndpoint,
		HTTP:     httpEndpoint,
		External: external,
	}
}

// ignoreNotFound returns nil on NotFound and NoKindMatch errors.
// NoKindMatch occurs when optional CRDs (DNSEndpoint)
// are not installed in the cluster.
func ignoreNotFound(err error) error {
	if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
		return nil
	}

	return err
}

// applyDefaults fills in zero-value fields with sensible defaults.
func applyDefaults(ledger *ledgerv1alpha1.Cluster) {
	if ledger.Spec.Image.Repository == "" {
		if repo := os.Getenv("LEDGER_IMAGE_REPOSITORY"); repo != "" {
			ledger.Spec.Image.Repository = repo
		} else {
			ledger.Spec.Image.Repository = "ghcr.io/formancehq/ledger"
		}
	}
	if ledger.Spec.Image.Tag == "" {
		if tag := os.Getenv("LEDGER_IMAGE_TAG"); tag != "" {
			ledger.Spec.Image.Tag = tag
		} else {
			ledger.Spec.Image.Tag = "latest"
		}
	}
	if ledger.Spec.Image.PullPolicy == "" {
		ledger.Spec.Image.PullPolicy = corev1.PullIfNotPresent
	}
	if ledger.Spec.Replicas == nil {
		replicas := int32(3)
		ledger.Spec.Replicas = &replicas
	}
	if ledger.Spec.BindAddr == "" {
		ledger.Spec.BindAddr = "0.0.0.0:7777"
	}
	if ledger.Spec.GrpcPort == 0 {
		ledger.Spec.GrpcPort = 8888
	}
	if ledger.Spec.GrpcPeerPort == 0 {
		ledger.Spec.GrpcPeerPort = grpcPeerPort(ledger)
	}
	if ledger.Spec.HttpPort == 0 {
		ledger.Spec.HttpPort = 9000
	}
	if ledger.Spec.WalDir == "" {
		ledger.Spec.WalDir = "/data/raft"
	}
	if ledger.Spec.DataDir == "" {
		ledger.Spec.DataDir = "/data/app"
	}
	if ledger.Spec.ServiceAccount.Create == nil {
		create := true
		ledger.Spec.ServiceAccount.Create = &create
	}
	if ledger.Spec.Service.Type == "" {
		ledger.Spec.Service.Type = corev1.ServiceTypeClusterIP
	}
}

// validateSpec checks the Cluster spec for configuration errors that would
// cause reconciliation to fail. Errors are surfaced via status conditions
// rather than silently failing in operator logs.
func validateSpec(ledger *ledgerv1alpha1.Cluster) error {
	// The headless Service name is the tightest DNS-1035 label the operator
	// derives from the CR name (resourcePrefix + name + "-headless"), capped at
	// 63 chars. Reject over-long names at admission with a clear message instead
	// of letting reconciliation fail later on an invalid Service name (EN-1319).
	if derived := headlessServiceName(ledger.Name); len(derived) > dns1035LabelMaxLength {
		return fmt.Errorf(
			"name %q is too long: derived Service name %q is %d chars, exceeds the %d-char DNS-1035 limit",
			ledger.Name, derived, len(derived), dns1035LabelMaxLength,
		)
	}

	if ledger.Spec.Replicas != nil && *ledger.Spec.Replicas%2 == 0 {
		return fmt.Errorf("replicas must be odd for Raft consensus, got %d", *ledger.Spec.Replicas)
	}

	if err := validateClusterConfig(&ledger.Spec); err != nil {
		return err
	}

	// Validate hostPath / PVC mutual exclusion and automatic expansion for each volume.
	for _, volume := range persistenceVolumeDefinitions(ledger) {
		if err := validateVolumeSpec(volume.Field, volume.Spec, volume.DefaultSize, volume.AutoExpansionAllowed); err != nil {
			return err
		}
	}

	return nil
}

// validateClusterConfig validates cluster-wide parameters that
// flow to the server via env vars. Defaults are server-side;
// this only rejects values that would either be silently ignored or that the
// server would refuse.
func validateClusterConfig(spec *ledgerv1alpha1.ClusterSpec) error {
	if err := validateTraceSampling(spec); err != nil {
		return err
	}
	if err := validateExtraEnv(spec); err != nil {
		return err
	}
	if err := validateCheckerAuditReplay(spec.CheckerAuditReplay); err != nil {
		return err
	}

	if spec.GrpcPeerPort != 0 {
		if spec.GrpcPeerPort < 1 || spec.GrpcPeerPort > 65535 {
			return fmt.Errorf("grpcPeerPort must be between 1 and 65535, got %d", spec.GrpcPeerPort)
		}
		if spec.GrpcPort != 0 && spec.GrpcPeerPort == spec.GrpcPort {
			return fmt.Errorf("grpcPeerPort must differ from grpcPort, both are %d", spec.GrpcPeerPort)
		}
		if spec.HttpPort != 0 && spec.GrpcPeerPort == spec.HttpPort {
			return fmt.Errorf("grpcPeerPort must differ from httpPort, both are %d", spec.GrpcPeerPort)
		}
		if spec.GrpcPeerPort == raftPortFromBindAddr(spec.BindAddr) {
			return fmt.Errorf("grpcPeerPort must differ from the Raft port, both are %d", spec.GrpcPeerPort)
		}
	}

	// Auth requires TLS. The ledger server rejects --auth-enabled unless
	// --tls-mode=required, and buildEnvVars defers auth env until TLS converges
	// to `required`. Without this guard a CR with auth.enabled=true but
	// tls.enabled=false would reconcile into a silently-unauthenticated cluster
	// (auth env deferred forever because the target mode never reaches
	// `required`). Reject that contradiction loudly here instead. During a valid
	// TLS-enable migration tls.enabled is already true, so this passes and the
	// deferral only bridges the transient `optional` rollout window.
	if spec.Auth != nil && spec.Auth.Enabled != nil && *spec.Auth.Enabled &&
		(spec.TLS == nil || !spec.TLS.Enabled) {
		return errors.New("auth.enabled requires tls.enabled: authentication needs TLS " +
			"(the ledger server rejects --auth-enabled without --tls-mode=required); " +
			"enable TLS before enabling auth")
	}

	if spec.Cache != nil && spec.Cache.RotationThreshold != nil && *spec.Cache.RotationThreshold <= 0 {
		return fmt.Errorf("cache.rotationThreshold must be > 0, got %d", *spec.Cache.RotationThreshold)
	}
	if spec.Health != nil && spec.Health.Interval != "" {
		interval, err := time.ParseDuration(spec.Health.Interval)
		if err != nil {
			return fmt.Errorf("health.interval %q is not a valid duration: %w", spec.Health.Interval, err)
		}
		if interval <= 0 {
			return fmt.Errorf("health.interval must be greater than zero, got %q", spec.Health.Interval)
		}
	}
	if spec.Bloom == nil {
		return nil
	}
	bloomFilters := []struct {
		name string
		spec *ledgerv1alpha1.BloomFilterConfig
	}{
		{"volumes", spec.Bloom.Volumes},
		{"metadata", spec.Bloom.Metadata},
		{"references", spec.Bloom.References},
		{"ledgers", spec.Bloom.Ledgers},
		{"boundaries", spec.Bloom.Boundaries},
		{"transactions", spec.Bloom.Transactions},
		{"sinkConfigs", spec.Bloom.SinkConfigs},
		{"numscriptVersions", spec.Bloom.NumscriptVersions},
		{"numscriptContents", spec.Bloom.NumscriptContents},
		{"ledgerMetadata", spec.Bloom.LedgerMetadata},
		{"preparedQueries", spec.Bloom.PreparedQueries},
	}
	for _, b := range bloomFilters {
		if b.spec == nil {
			continue
		}
		if b.spec.ExpectedKeys != nil && *b.spec.ExpectedKeys < 0 {
			return fmt.Errorf("bloom.%s.expectedKeys must be >= 0, got %d (0 disables)", b.name, *b.spec.ExpectedKeys)
		}
		if b.spec.FPRate == "" {
			continue
		}
		f, err := strconv.ParseFloat(b.spec.FPRate, 64)
		if err != nil {
			return fmt.Errorf("bloom.%s.fpRate %q is not a valid float: %w", b.name, b.spec.FPRate, err)
		}
		if !(f > 0 && f < 1) {
			return fmt.Errorf("bloom.%s.fpRate must be in (0,1), got %v", b.name, f)
		}
	}

	return nil
}

// validateVolumeSpec checks hostPath/PVC exclusivity and the opt-in automatic
// expansion policy. Runtime validation complements the generated CRD rules so
// Clusters constructed in-process receive the same guarantees.
func validateVolumeSpec(field string, spec *ledgerv1alpha1.VolumeSpec, defaultSize string, autoExpansionAllowed bool) error {
	_, err := validateAndResolveVolumeSpec(field, spec, defaultSize, autoExpansionAllowed)

	return err
}

// hasHostPathVolume returns true if any volume uses hostPath.
func hasHostPathVolume(ledger *ledgerv1alpha1.Cluster) bool {
	return ledger.Spec.Persistence.WAL.HostPath != nil ||
		ledger.Spec.Persistence.Data.HostPath != nil
}
