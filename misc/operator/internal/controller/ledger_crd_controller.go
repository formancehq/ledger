package controller

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

const (
	ledgerFinalizer = "ledger.formance.com/finalizer"
	clusterGRPCPort = 8888
	ledgerContainer = "ledger"
	// errSubstrIdempotencyConflict is the stable prefix of ErrIdempotencyKeyConflict.Error().
	// Shared here so isIdempotencyConflict can be tested against it without importing
	// the full server module into the operator.
	errSubstrIdempotencyConflict = "idempotency key conflict"
	// ledgerExecTimeout bounds a single in-pod ledgerctl invocation. It must
	// stay strictly larger than ledgerctl's own OpenTelemetry shutdown-flush
	// budget (otelShutdownTimeout, 5s) plus a normal RPC round-trip: when a
	// configured OTLP collector is slow or unreachable, the deferred span flush
	// can spend the full 5s on exit, and a timeout at or below that reintroduces
	// the opaque "context deadline exceeded" this package works to avoid. The
	// otelExecPrologue keeps the common (no-collector) case instant; this
	// ceiling only absorbs the pathological slow-collector tail.
	ledgerExecTimeout  = 20 * time.Second
	ledgerRequeueDelay = 15 * time.Second

	conditionEndpointResolved = "EndpointResolved"
	conditionLedgerSynced     = "LedgerSynced"
	conditionSpecDrifted      = "SpecDrifted"
	conditionIndexesSynced    = "IndexesSynced"
)

var clusterGVR = schema.GroupVersionResource{
	Group:    "ledger.formance.com",
	Version:  "v1alpha1",
	Resource: "clusters",
}

// +kubebuilder:rbac:groups=ledger.formance.com,resources=ledgers,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=ledger.formance.com,resources=ledgers/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=ledger.formance.com,resources=ledgers/finalizers,verbs=update
// +kubebuilder:rbac:groups=ledger.formance.com,resources=clusters,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get
// +kubebuilder:rbac:groups="",resources=pods/exec,verbs=create

// LedgerReconciler reconciles a Ledger object.
type LedgerReconciler struct {
	client.Client

	APIReader client.Reader

	Scheme    *runtime.Scheme
	Dynamic   dynamic.Interface
	Config    *rest.Config
	Clientset kubernetes.Interface

	exec ledgerctlExec
}

func (r *LedgerReconciler) Reconcile(ctx context.Context, req ctrl.Request) (result ctrl.Result, retErr error) {
	log := ctrl.LoggerFrom(ctx)

	var ledger ledgerv1alpha1.Ledger
	if err := r.Get(ctx, req.NamespacedName, &ledger); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// Handle deletion before setting up the deferred status update,
	// because deletion modifies metadata (finalizer removal), not status.
	if !ledger.DeletionTimestamp.IsZero() {
		return r.reconcileDelete(ctx, &ledger)
	}

	// Always persist status at the end, even on error.
	defer func() {
		ledger.Status.ObservedGeneration = ledger.Generation
		if statusErr := r.Status().Update(ctx, &ledger); statusErr != nil {
			log.Error(statusErr, "failed to update status")
			if retErr == nil {
				retErr = statusErr
			}
		}
	}()

	// Ensure finalizer.
	if !controllerutil.ContainsFinalizer(&ledger, ledgerFinalizer) {
		controllerutil.AddFinalizer(&ledger, ledgerFinalizer)
		if err := r.Update(ctx, &ledger); err != nil {
			return ctrl.Result{}, err
		}

		return ctrl.Result{Requeue: true}, nil
	}

	// If already ready, check for spec drift only.
	reader := r.APIReader
	if reader == nil {
		reader = r.Client
	}
	var referencedCluster ledgerv1alpha1.Cluster
	if err := reader.Get(ctx, types.NamespacedName{Namespace: ledger.Namespace, Name: ledger.Spec.ClusterRef}, &referencedCluster); err == nil && suspensionActive(&referencedCluster) {
		ledger.Status.Message = "waiting for Cluster resume"

		return ctrl.Result{RequeueAfter: ledgerRequeueDelay}, nil
	} else if err != nil && !apierrors.IsNotFound(err) {
		return ctrl.Result{}, err
	}
	if ledger.Status.Phase == ledgerv1alpha1.LedgerPhaseReady {
		return r.reconcileReady(ctx, &ledger)
	}
	if ledger.Status.Mode == "mirror" && (ledger.Spec.Mode == "normal" || ledger.Spec.Mode == "") {
		return r.reconcilePromotion(ctx, &ledger)
	}

	// Resolve Cluster endpoint.
	cluster, grpcPort, err := r.resolveEndpoint(ctx, &ledger)
	if err != nil {
		ledger.Status.Phase = ledgerv1alpha1.LedgerPhasePending
		ledger.Status.Message = fmt.Sprintf("waiting for Cluster: %v", err)

		return ctrl.Result{RequeueAfter: ledgerRequeueDelay}, nil
	}

	// Create ledger via ledgerctl exec.
	invocation, err := r.buildCreateInvocation(ctx, &ledger)
	if err != nil {
		meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{
			Type:               conditionLedgerSynced,
			Status:             metav1.ConditionFalse,
			Reason:             "InvalidSpec",
			Message:            err.Error(),
			ObservedGeneration: ledger.Generation,
		})
		ledger.Status.Phase = ledgerv1alpha1.LedgerPhasePending
		ledger.Status.Message = fmt.Sprintf("invalid spec: %v", err)

		return ctrl.Result{RequeueAfter: ledgerRequeueDelay}, nil
	}

	execCtx, cancel := context.WithTimeout(ctx, ledgerExecTimeout)
	defer cancel()

	log.Info("creating ledger", "name", ledger.Spec.Name, "mode", ledger.Spec.Mode)
	if err := createLedgerWithExec(&ledger, invocation, func(invocation ledgerctlInvocation) error {
		return r.ledgerctlExec(execCtx, cluster, grpcPort, invocation)
	}); err != nil {
		switch {
		case isAlreadyExists(err):
			// A prior creation may have committed under another generation.
			// Observe its live mode before certifying this spec or promoting it.
			output, readErr := r.ledgerctlExecOutput(execCtx, cluster, grpcPort,
				ledgerctlInvocation{
					Args:   []string{"ledgers", "get", "--json", "--consistency", "linearizable", "--checkpoint-id", "0", "--", ledger.Spec.Name},
					Scopes: []string{"ledger:ReadLedger"},
				})
			var observed struct {
				Name string `json:"name"`
				Mode string `json:"mode"`
			}
			if readErr == nil {
				readErr = json.Unmarshal([]byte(output), &observed)
			}
			if readErr == nil && observed.Name != ledger.Spec.Name {
				readErr = fmt.Errorf("observed ledger name %q does not match creation target %q", observed.Name, ledger.Spec.Name)
			}
			if readErr == nil && observed.Mode != "NORMAL" && observed.Mode != "MIRROR" {
				readErr = fmt.Errorf("unexpected ledger mode %q after creation", observed.Mode)
			}
			if readErr != nil {
				meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{
					Type: conditionLedgerSynced, Status: metav1.ConditionFalse, Reason: "CreateObservationFailed",
					Message: readErr.Error(), ObservedGeneration: ledger.Generation,
				})
				ledger.Status.Phase = ledgerv1alpha1.LedgerPhasePending
				ledger.Status.Message = fmt.Sprintf("waiting for ledger observation: %v", readErr)

				return ctrl.Result{RequeueAfter: ledgerRequeueDelay}, nil
			}
			desiredMode := ledger.Spec.Mode
			if desiredMode == "" {
				desiredMode = "normal"
			}
			if observed.Mode == "MIRROR" && desiredMode == "normal" {
				ledger.Status.Phase = ledgerv1alpha1.LedgerPhasePending
				ledger.Status.Mode = "mirror"
				ledger.Status.AppliedSpecHash = ""
				ledger.Status.Message = "waiting to promote observed mirror ledger"
				meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{
					Type: conditionLedgerSynced, Status: metav1.ConditionFalse, Reason: "PromotionPending",
					Message: ledger.Status.Message, ObservedGeneration: ledger.Generation,
				})

				return ctrl.Result{Requeue: true}, nil
			}
			if observed.Mode == "NORMAL" && desiredMode == "mirror" {
				ledger.Status.Phase = ledgerv1alpha1.LedgerPhasePending
				ledger.Status.Mode = "normal"
				ledger.Status.AppliedSpecHash = ""
				ledger.Status.Message = "existing normal ledger cannot be reconciled as mirror"
				meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{
					Type: conditionLedgerSynced, Status: metav1.ConditionFalse, Reason: "ModeMismatch",
					Message: ledger.Status.Message, ObservedGeneration: ledger.Generation,
				})

				return ctrl.Result{RequeueAfter: ledgerRequeueDelay}, nil
			}
		case isIdempotencyConflict(err):
			// The FSM rejected the retry because the idempotency key was reused
			// with different hash content. Most likely a referenced Secret (OAuth2
			// client secret, Postgres password) was rotated between the original
			// creation — which may have succeeded — and this retry. Surface a
			// distinct condition so the operator can act: restore the original
			// Secret value, edit spec to advance the generation, or wait for
			// idempotency TTL expiry (cluster-policy default 24h).
			meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{
				Type:               conditionLedgerSynced,
				Status:             metav1.ConditionFalse,
				Reason:             "IdempotencyConflict",
				Message:            "creation idempotency key conflict: a referenced Secret was likely rotated; restore the original value or edit spec to bump the generation",
				ObservedGeneration: ledger.Generation,
			})
			ledger.Status.Phase = ledgerv1alpha1.LedgerPhasePending
			ledger.Status.Message = "idempotency key conflict: see LedgerSynced condition for remediation"

			return ctrl.Result{RequeueAfter: ledgerRequeueDelay}, nil
		default:
			meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{
				Type:               conditionLedgerSynced,
				Status:             metav1.ConditionFalse,
				Reason:             "CreateFailed",
				Message:            err.Error(),
				ObservedGeneration: ledger.Generation,
			})
			ledger.Status.Phase = ledgerv1alpha1.LedgerPhasePending
			ledger.Status.Message = fmt.Sprintf("waiting: %v", err)

			return ctrl.Result{RequeueAfter: ledgerRequeueDelay}, nil
		}
	}

	// Success.
	mode := ledger.Spec.Mode
	if mode == "" {
		mode = "normal"
	}

	meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{
		Type:               conditionLedgerSynced,
		Status:             metav1.ConditionTrue,
		Reason:             "Created",
		ObservedGeneration: ledger.Generation,
	})
	ledger.Status.Phase = ledgerv1alpha1.LedgerPhaseReady
	ledger.Status.Mode = mode
	ledger.Status.Message = ""
	ledger.Status.AppliedSpecHash = computeLedgerSpecHash(&ledger.Spec)

	log.Info("ledger ready", "name", ledger.Spec.Name, "mode", mode)

	// Reconcile declarative indexes now that the ledger exists.
	return r.handleIndexReconcile(ctx, &ledger, cluster, grpcPort, ctrl.Result{}), nil
}

// reconcileReady handles reconciliation for a Ledger that is already in Ready phase.
// It detects spec drift (ledgers are immutable) and handles mirror→normal promotion.
func (r *LedgerReconciler) reconcileReady(ctx context.Context, ledger *ledgerv1alpha1.Ledger) (ctrl.Result, error) {
	log := ctrl.LoggerFrom(ctx)

	// Handle promotion: mirror → normal.
	if ledger.Status.Mode == "mirror" && (ledger.Spec.Mode == "normal" || ledger.Spec.Mode == "") {
		return r.reconcilePromotion(ctx, ledger)
	}

	// Detect spec drift. The hash excludes indexes, so a mismatch means an
	// immutable field (name/clusterRef/mode/mirrorSource) changed.
	currentHash := computeLedgerSpecHash(&ledger.Spec)
	if ledger.Status.AppliedSpecHash != "" && currentHash != ledger.Status.AppliedSpecHash {
		meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{
			Type:               conditionSpecDrifted,
			Status:             metav1.ConditionTrue,
			Reason:             "LedgerImmutable",
			Message:            "Ledger spec was modified but ledgers are immutable after creation. Restore the original immutable fields before deletion; cleanup uses the stored name and clusterRef.",
			ObservedGeneration: ledger.Generation,
		})
		log.Info("spec drift detected on immutable ledger", "name", ledger.Spec.Name)

		// Do NOT run index reconciliation while an immutable field has drifted:
		// spec.name / spec.clusterRef may now point at a different ledger or
		// cluster, so creating/dropping indexes here would mutate the wrong
		// target. Hold until the original immutable fields are restored.
		return ctrl.Result{}, nil
	}

	meta.RemoveStatusCondition(&ledger.Status.Conditions, conditionSpecDrifted)

	// Reconcile declarative indexes (mutable, independent of ledger immutability).
	if ledger.Spec.Indexes == nil {
		meta.RemoveStatusCondition(&ledger.Status.Conditions, conditionIndexesSynced)

		return ctrl.Result{}, nil
	}

	cluster, grpcPort, err := r.resolveEndpoint(ctx, ledger)
	if err != nil {
		// Index reconciliation did not run for this generation. Mark
		// IndexesSynced=False so a prior True is not left stale (consumers such
		// as `kubectl wait` / Chainsaw must not see the new desired set as
		// synced while no create/drop actually ran).
		meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{
			Type:               conditionIndexesSynced,
			Status:             metav1.ConditionFalse,
			Reason:             "EndpointUnavailable",
			Message:            fmt.Sprintf("waiting for Cluster before reconciling indexes: %v", err),
			ObservedGeneration: ledger.Generation,
		})
		ledger.Status.Message = fmt.Sprintf("waiting for Cluster for index reconcile: %v", err)

		return ctrl.Result{RequeueAfter: ledgerRequeueDelay}, nil
	}

	return r.handleIndexReconcile(ctx, ledger, cluster, grpcPort, ctrl.Result{}), nil
}

// reconcilePromotion handles mirror→normal promotion.
func (r *LedgerReconciler) reconcilePromotion(ctx context.Context, ledger *ledgerv1alpha1.Ledger) (ctrl.Result, error) {
	log := ctrl.LoggerFrom(ctx)

	cluster, grpcPort, err := r.resolveEndpoint(ctx, ledger)
	if err != nil {
		ledger.Status.Message = fmt.Sprintf("waiting for Cluster for promotion: %v", err)

		return ctrl.Result{RequeueAfter: ledgerRequeueDelay}, nil
	}

	execCtx, cancel := context.WithTimeout(ctx, ledgerExecTimeout)
	defer cancel()

	// Promotion may have committed before its exec response or our status write
	// was lost. Observe the live postcondition before repeating that effect;
	// this also recovers across restarts without relying on idempotency TTLs.
	// Pin live, linearizable reads so pod environment overrides cannot select
	// a stale replica or historical checkpoint.
	output, err := r.ledgerctlExecOutput(execCtx, cluster, grpcPort,
		ledgerctlInvocation{
			Args:   []string{"ledgers", "get", "--json", "--consistency", "linearizable", "--checkpoint-id", "0", "--", ledger.Spec.Name},
			Scopes: []string{"ledger:ReadLedger"},
		})
	if err == nil {
		var observed struct {
			Name string `json:"name"`
			Mode string `json:"mode"`
		}
		if err = json.Unmarshal([]byte(output), &observed); err != nil {
			err = fmt.Errorf("decoding ledger mode before promotion: %w", err)
		} else if observed.Name != ledger.Spec.Name {
			err = fmt.Errorf("observed ledger name %q does not match promotion target %q", observed.Name, ledger.Spec.Name)
		} else {
			switch observed.Mode {
			case "NORMAL":
				// The committed promotion only needs its CR status recovered.
			case "MIRROR":
				log.Info("promoting mirror ledger to normal", "name", ledger.Spec.Name)
				err = r.ledgerctlExec(execCtx, cluster, grpcPort,
					ledgerctlInvocation{
						Args:   []string{"ledgers", "promote", "--yes", "--", ledger.Spec.Name},
						Scopes: []string{"ledger:WriteLedger"},
					})
			default:
				err = fmt.Errorf("unexpected ledger mode %q before promotion", observed.Mode)
			}
		}
	}
	if err != nil {
		meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{
			Type:               conditionLedgerSynced,
			Status:             metav1.ConditionFalse,
			Reason:             "PromotionFailed",
			Message:            err.Error(),
			ObservedGeneration: ledger.Generation,
		})
		ledger.Status.Message = fmt.Sprintf("promotion failed: %v", err)

		return ctrl.Result{RequeueAfter: ledgerRequeueDelay}, nil
	}

	meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{
		Type:               conditionLedgerSynced,
		Status:             metav1.ConditionTrue,
		Reason:             "Promoted",
		ObservedGeneration: ledger.Generation,
	})
	ledger.Status.Mode = "normal"
	ledger.Status.Phase = ledgerv1alpha1.LedgerPhaseReady
	ledger.Status.Message = ""
	ledger.Status.AppliedSpecHash = computeLedgerSpecHash(&ledger.Spec)

	log.Info("ledger promoted", "name", ledger.Spec.Name)

	// Requeue so the next pass (now Ready + normal) reconciles declarative
	// indexes for the promoted ledger.
	return ctrl.Result{Requeue: true}, nil
}

// reconcileDelete handles ledger deletion with best-effort cleanup.
func (r *LedgerReconciler) reconcileDelete(ctx context.Context, ledger *ledgerv1alpha1.Ledger) (ctrl.Result, error) {
	log := ctrl.LoggerFrom(ctx)

	if !controllerutil.ContainsFinalizer(ledger, ledgerFinalizer) {
		return ctrl.Result{}, nil
	}

	cluster, grpcPort, err := r.resolveCluster(ctx, ledger.Namespace, ledger.Spec.ClusterRef)
	if err != nil {
		log.Error(err, "failed to resolve gRPC endpoint for deletion, continuing cleanup")
	} else {
		execCtx, cancel := context.WithTimeout(ctx, ledgerExecTimeout)
		defer cancel()

		log.Info("deleting ledger", "name", ledger.Spec.Name)
		err := r.ledgerctlExec(execCtx, cluster, grpcPort,
			ledgerctlInvocation{
				Args:   []string{"ledgers", "delete", "--yes", "--", ledger.Spec.Name},
				Scopes: []string{"ledger:WriteLedger"},
			})
		switch {
		case errors.Is(err, errClusterRuntimeAbsent), errors.Is(err, errResourceNameConflict), errors.Is(err, errPodNotOwned):
			// No pod of this Cluster's own StatefulSet to exec into: nothing
			// was executed. Like a missing Cluster, cleanup continues without
			// touching pods the Cluster does not control.
			log.Info("skipping ledger deletion: Cluster runtime is not available", "reason", err.Error())
		case err != nil && !isLedgerNotFound(err):
			log.Error(err, "failed to delete ledger (best-effort)")
		}
	}

	controllerutil.RemoveFinalizer(ledger, ledgerFinalizer)
	if err := r.Update(ctx, ledger); err != nil {
		return ctrl.Result{}, err
	}

	return ctrl.Result{}, nil
}

// resolveEndpoint resolves the referenced Cluster and its gRPC port and
// verifies the Cluster is Running. Sets the EndpointResolved condition
// accordingly. The returned Cluster carries the UID every exec checks the
// target StatefulSet's ownership against.
func (r *LedgerReconciler) resolveEndpoint(ctx context.Context, ledger *ledgerv1alpha1.Ledger) (*ledgerv1alpha1.Cluster, int32, error) {
	ls, err := r.Dynamic.Resource(clusterGVR).Namespace(ledger.Namespace).Get(
		ctx, ledger.Spec.ClusterRef, metav1.GetOptions{})
	if err != nil {
		meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{
			Type:               conditionEndpointResolved,
			Status:             metav1.ConditionFalse,
			Reason:             "ClusterNotFound",
			Message:            fmt.Sprintf("Cluster %q not found: %v", ledger.Spec.ClusterRef, err),
			ObservedGeneration: ledger.Generation,
		})

		return nil, 0, fmt.Errorf("get Cluster %q: %w", ledger.Spec.ClusterRef, err)
	}

	phase, _, _ := nestedFieldNoCopy(ls.Object, "status", "phase")
	if phaseStr, ok := phase.(string); !ok || phaseStr != "Running" {
		meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{
			Type:               conditionEndpointResolved,
			Status:             metav1.ConditionFalse,
			Reason:             "ClusterNotReady",
			Message:            fmt.Sprintf("Cluster %q is not Running (phase: %v)", ledger.Spec.ClusterRef, phase),
			ObservedGeneration: ledger.Generation,
		})

		return nil, 0, fmt.Errorf("cluster %q is not Running", ledger.Spec.ClusterRef)
	}

	cluster, err := clusterFromUnstructured(ls)
	if err != nil {
		meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{
			Type:               conditionEndpointResolved,
			Status:             metav1.ConditionFalse,
			Reason:             "ClusterUnreadable",
			Message:            err.Error(),
			ObservedGeneration: ledger.Generation,
		})

		return nil, 0, err
	}

	meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{
		Type:               conditionEndpointResolved,
		Status:             metav1.ConditionTrue,
		Reason:             "Resolved",
		ObservedGeneration: ledger.Generation,
	})

	return cluster, cmp.Or(cluster.Spec.GrpcPort, clusterGRPCPort), nil
}

// clusterFromUnstructured converts a Cluster read through the dynamic client
// into the typed object the exec path checks ownership against.
func clusterFromUnstructured(u *unstructured.Unstructured) (*ledgerv1alpha1.Cluster, error) {
	cluster := &ledgerv1alpha1.Cluster{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, cluster); err != nil {
		return nil, fmt.Errorf("decoding Cluster %q: %w", u.GetName(), err)
	}

	return cluster, nil
}

// buildCreateInvocation constructs the ledger creation and its token scopes together.
func (r *LedgerReconciler) buildCreateInvocation(ctx context.Context, ledger *ledgerv1alpha1.Ledger) (ledgerctlInvocation, error) {
	invocation := ledgerctlInvocation{
		Args:   []string{"ledgers", "create"},
		Scopes: []string{"ledger:WriteLedger"},
	}
	args := invocation.Args
	// A mirror starts consuming as soon as CreateLedger commits. Include the
	// schema and every initial index in that same ApplyBatch (EN-2070).
	indexes := desiredIndexes(ledger.Spec.Indexes)
	if len(indexes) > 0 {
		invocation.PreIndexScopes = []string{"ledger:WriteLedger"}
		invocation.Scopes = append(invocation.Scopes, "ledger:WriteIndexes")
	}
	for _, index := range indexes {
		if index.typeFlag == metadataTypeFlag {
			args = append(args, "--schema", index.target+":"+index.key+":"+index.mdType)
		}
		args = append(args, "--index", index.canonical)
	}
	if ledger.UID != "" {
		// A replay after an exec timeout or a failed status write returns the
		// original creation result. Generation scopes the key to the same spec;
		// a recreated Kubernetes object has a new UID and cannot reuse the key.
		args = append(args, "--idempotency-key", fmt.Sprintf("operator-ledger-create:%s:%d", ledger.UID, ledger.Generation))
	}

	mode := ledger.Spec.Mode
	if mode == "" {
		mode = "normal"
	}

	if mode == "mirror" {
		args = append(args, "--mode", "mirror")

		src := ledger.Spec.MirrorSource
		if src == nil {
			return ledgerctlInvocation{}, errors.New("mirrorSource is required when mode is mirror")
		}

		if src.LedgerName != "" {
			args = append(args, "--mirror-ledger-name", src.LedgerName)
		}

		if src.BatchSize != nil {
			args = append(args, "--mirror-batch-size", strconv.Itoa(int(*src.BatchSize)))
		}

		// CEL rewrite rules apply to the shared v2 translator, so they are
		// independent of the source transport (HTTP or Postgres). Each rule is
		// passed as a repeatable JSON object via --mirror-rewrite-rule (ledgerctl
		// runs over k8s exec with an arg list, so a JSON arg composes where a file
		// path would not).
		for _, rule := range src.RewriteRules {
			encoded, err := json.Marshal(rule)
			if err != nil {
				return ledgerctlInvocation{}, fmt.Errorf("encoding rewrite rule: %w", err)
			}

			args = append(args, "--mirror-rewrite-rule", string(encoded))
		}

		for _, mapping := range src.AssetMappings {
			target := mapping.Asset
			if mapping.Color != "" {
				target += ":" + mapping.Color
			}

			args = append(args, "--mirror-asset-mapping", mapping.SourceAsset+"="+target)
		}

		switch {
		case src.HTTP != nil:
			args = append(args, "--mirror-source-type", "http")
			args = append(args, "--mirror-base-url", src.HTTP.BaseURL)

			if src.HTTP.OAuth2 != nil {
				oauth2 := src.HTTP.OAuth2
				args = append(args, "--mirror-oauth2-client-id", oauth2.ClientID)
				args = append(args, "--mirror-oauth2-token-endpoint", oauth2.TokenEndpoint)

				secret, err := r.readSecretKey(ctx, ledger.Namespace,
					oauth2.ClientSecretFrom.Name, oauth2.ClientSecretFrom.Key)
				if err != nil {
					return ledgerctlInvocation{}, fmt.Errorf("reading OAuth2 client secret: %w", err)
				}

				args = append(args, "--mirror-oauth2-client-secret", secret)

				for _, scope := range oauth2.Scopes {
					args = append(args, "--mirror-oauth2-scopes", scope)
				}
			}

		case src.Postgres != nil:
			pgArgs, err := r.buildPostgresMirrorArgs(ctx, ledger.Namespace, src.Postgres)
			if err != nil {
				return ledgerctlInvocation{}, err
			}

			args = append(args, pgArgs...)

		default:
			return ledgerctlInvocation{}, errors.New("mirrorSource must specify either http or postgres")
		}
	}

	// The name goes last, after "--", so a valid ledger name starting with "-"
	// (e.g. "--help") is never parsed as a flag.
	args = append(args, "--", ledger.Spec.Name)
	invocation.Args = args

	return invocation, nil
}

// buildPostgresMirrorArgs assembles ledgerctl flags for a Postgres mirror
// source: explicit Host/Port/User/Database/SSLMode fields are joined into a
// DSN, then either the static password (looked up from a Secret) is inlined,
// or AWS RDS IAM auth is signalled via --mirror-aws-iam-region (and the DSN
// stays passwordless; the ledger pod mints SigV4 tokens per connection).
// Exactly one of PasswordFrom or AWSIAMAuth must be set.
func (r *LedgerReconciler) buildPostgresMirrorArgs(ctx context.Context, namespace string, pg *ledgerv1alpha1.PostgresMirrorSource) ([]string, error) {
	if pg.PasswordFrom == nil && pg.AWSIAMAuth == nil {
		return nil, errors.New("mirrorSource.postgres: one of passwordFrom or awsIamAuth must be set")
	}

	if pg.PasswordFrom != nil && pg.AWSIAMAuth != nil {
		return nil, errors.New("mirrorSource.postgres: passwordFrom and awsIamAuth are mutually exclusive")
	}

	port := int32(5432)
	if pg.Port != 0 {
		port = pg.Port
	}

	sslmode := pg.SSLMode
	if sslmode == "" {
		sslmode = "require"
	}

	userInfo := url.User(pg.User)

	if pg.PasswordFrom != nil {
		password, err := r.readSecretKey(ctx, namespace, pg.PasswordFrom.Name, pg.PasswordFrom.Key)
		if err != nil {
			return nil, fmt.Errorf("reading Postgres password secret: %w", err)
		}

		userInfo = url.UserPassword(pg.User, password)
	}

	dsn := url.URL{
		Scheme:   "postgres",
		User:     userInfo,
		Host:     fmt.Sprintf("%s:%d", pg.Host, port),
		Path:     "/" + pg.Database,
		RawQuery: url.Values{"sslmode": []string{sslmode}}.Encode(),
	}

	args := []string{
		"--mirror-source-type", "postgres",
		"--mirror-dsn", dsn.String(),
	}

	if pg.AWSIAMAuth != nil {
		args = append(args, "--mirror-aws-iam-region", pg.AWSIAMAuth.Region)

		if pg.AWSIAMAuth.AssumeRoleArn != "" {
			args = append(args, "--mirror-aws-iam-assume-role-arn", pg.AWSIAMAuth.AssumeRoleArn)
		}
	}

	return args, nil
}

// readSecretKey reads a single key from a Kubernetes Secret.
func (r *LedgerReconciler) readSecretKey(ctx context.Context, namespace, name, key string) (string, error) {
	secret, err := r.Clientset.CoreV1().Secrets(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("get secret %s/%s: %w", namespace, name, err)
	}

	data, ok := secret.Data[key]
	if !ok {
		return "", fmt.Errorf("key %q not found in secret %s/%s", key, namespace, name)
	}

	return string(data), nil
}

// ledgerctlExec runs a ledgerctl command inside pod-0 of the Cluster
// StatefulSet. It resolves the TLS_MODE from the StatefulSet env so that
// ledgerctl negotiates the same transport (plaintext or TLS) as the running
// gRPC server expects — a mismatch surfaces as "error reading server preface".
// The server address dialed is the pod's own headless DNS so the SNI matches
// the server certificate's SANs.
func (r *LedgerReconciler) ledgerctlExec(ctx context.Context, cluster *ledgerv1alpha1.Cluster, grpcPort int32, invocation ledgerctlInvocation) error {
	_, err := r.ledgerctlExecOutput(ctx, cluster, grpcPort, invocation)

	return err
}

// ledgerctlExecOutput runs a ledgerctl command like ledgerctlExec but returns
// its captured stdout. When the command is invoked with --json, pterm output
// (spinners, messages) is routed to stderr by the CLI, so stdout carries only
// the JSON payload — safe to parse.
//
// It execs only into a pod-0 controlled by the Cluster's own StatefulSet
// (fetchClusterStatefulSet, then ownedPodExec); otherwise it fails with
// errClusterRuntimeAbsent, errResourceNameConflict or errPodNotOwned and runs
// nothing.
func (r *LedgerReconciler) ledgerctlExecOutput(ctx context.Context, cluster *ledgerv1alpha1.Cluster, grpcPort int32, invocation ledgerctlInvocation) (string, error) {
	exec := r.exec
	if exec == nil {
		exec = podExec
	}

	return execLedgerctlOutput(ctx, r.Client, r.Config, r.Clientset, exec, cluster, grpcPort, invocation)
}

// resolveCluster reads the referenced Cluster and its gRPC port from the
// Cluster spec (defaults to 8888), without the Running check of resolveEndpoint.
func (r *LedgerReconciler) resolveCluster(ctx context.Context, namespace, clusterRef string) (*ledgerv1alpha1.Cluster, int32, error) {
	ls, err := r.Dynamic.Resource(clusterGVR).Namespace(namespace).Get(ctx, clusterRef, metav1.GetOptions{})
	if err != nil {
		return nil, 0, fmt.Errorf("get Cluster %q: %w", clusterRef, err)
	}
	cluster, err := clusterFromUnstructured(ls)
	if err != nil {
		return nil, 0, err
	}

	return cluster, cmp.Or(cluster.Spec.GrpcPort, clusterGRPCPort), nil
}

func (r *LedgerReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&ledgerv1alpha1.Ledger{}).
		Named("ledger-crd").
		Complete(r)
}

// computeLedgerSpecHash returns a SHA-256 hash of the Ledger spec used to
// detect drift on immutable ledgers. The indexes field is excluded because it
// is mutable and reconciled continuously — an index-only edit must not trip the
// SpecDrifted condition.
func computeLedgerSpecHash(spec *ledgerv1alpha1.LedgerCRDSpec) string {
	forHash := *spec
	forHash.Indexes = nil
	data, _ := json.Marshal(&forHash) //nolint:errchkjson // spec is always serializable

	return fmt.Sprintf("%x", sha256.Sum256(data))
}

// isAlreadyExists checks if the error output indicates the ledger already exists.
func isAlreadyExists(err error) bool {
	return strings.Contains(strings.ToLower(err.Error()), "already exists")
}

// isLedgerNotFound checks if the error output indicates the ledger was not found.
// An error from the exec gate (no StatefulSet or pod of the Cluster to exec
// into) is never a ledgerctl answer, even though a missing StatefulSet's
// lookup error reads "not found".
func isLedgerNotFound(err error) bool {
	if errors.Is(err, errClusterRuntimeAbsent) || errors.Is(err, errResourceNameConflict) || errors.Is(err, errPodNotOwned) {
		return false
	}

	return strings.Contains(strings.ToLower(err.Error()), "not found")
}

// nestedFieldNoCopy traverses a map by the given path.
func nestedFieldNoCopy(obj map[string]any, fields ...string) (any, bool, error) {
	var val any = obj
	for _, field := range fields {
		m, ok := val.(map[string]any)
		if !ok {
			return nil, false, nil
		}

		val, ok = m[field]
		if !ok {
			return nil, false, nil
		}
	}

	return val, true, nil
}

// createLedgerWithExec records ownership only after the atomic batch reports
// success, including an idempotent replay of that success. AlreadyExists alone
// is not proof of ownership: that ledger and its indexes may be external.
//
// Narrow orphan window: if the exec response is lost and the operator retries
// under a new generation (spec edit before recovery), indexes committed by the
// first batch are not registered in status.appliedIndexes and will not be
// dropped by a subsequent diffIndexes pass. This requires both a lost response
// AND a spec edit before recovery — the same ownership class the README
// already names as a concern for standalone index creates. Closing it would
// require querying the ledger's actual index set before every creation, or a
// cross-generation status migration with its own races; document here and keep
// the operator README acknowledgement in sync.
func createLedgerWithExec(ledger *ledgerv1alpha1.Ledger, invocation ledgerctlInvocation, exec func(ledgerctlInvocation) error) error {
	if err := exec(invocation); err != nil {
		return err
	}
	ledger.Status.AppliedIndexes = nextAppliedIndexes(ledger.Status.AppliedIndexes, indexDiff{
		toCreate: desiredIndexes(ledger.Spec.Indexes),
	})

	return nil
}

// isIdempotencyConflict checks if the error output indicates an idempotency key
// conflict: the same key was used with different request content. This happens
// when a retry carries rotated Secret material that was embedded in the
// original creation batch (OAuth2 client secret, Postgres password). The FSM
// rejects the retry because the hash bound to the key differs from the stored
// success. The ledger may or may not have been created by the earlier attempt;
// unlike AlreadyExists, this cannot be treated as a silent no-op.
func isIdempotencyConflict(err error) bool {
	return strings.Contains(strings.ToLower(err.Error()), errSubstrIdempotencyConflict)
}
