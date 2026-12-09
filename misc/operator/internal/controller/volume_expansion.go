package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	controllermetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

const (
	volumeExpansionRequeueInterval = 5 * time.Minute
	volumeExpansionRetryInterval   = time.Minute
	maximumDiskUsageSampleAge      = time.Minute

	annotationLastExpansionAt     = "ledger.formance.com/last-expansion-at"
	annotationLastExpansionTarget = "ledger.formance.com/last-expansion-target"

	walVolumeExpansionCondition  = "WALVolumeExpansionReady"
	dataVolumeExpansionCondition = "DataVolumeExpansionReady"
)

var (
	volumeUsageRatioMetric = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "ledger_operator_volume_usage_ratio",
		Help: "Filesystem usage ratio observed by the Ledger volume expansion reconciler.",
	}, []string{"namespace", "cluster", "pod", "volume"})
	volumeUsageSampleAgeMetric = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "ledger_operator_volume_usage_sample_age_seconds",
		Help: "Age in seconds of the fresh filesystem sample used by the Ledger volume expansion reconciler.",
	}, []string{"namespace", "cluster", "pod", "volume"})
	volumeRequestedBytesMetric = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "ledger_operator_volume_requested_bytes",
		Help: "Largest requested PVC capacity for a Ledger volume group.",
	}, []string{"namespace", "cluster", "volume"})
	volumeExpansionsMetric = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "ledger_operator_volume_expansions_total",
		Help: "Volume expansion reconciliation outcomes.",
	}, []string{"namespace", "cluster", "volume", "result"})
	volumeExpansionErrorsMetric = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "ledger_operator_volume_expansion_errors_total",
		Help: "Volume expansion errors by stage and volume kind.",
	}, []string{"stage", "volume"})
)

func init() {
	controllermetrics.Registry.MustRegister(
		volumeUsageRatioMetric,
		volumeUsageSampleAgeMetric,
		volumeRequestedBytesMetric,
		volumeExpansionsMetric,
		volumeExpansionErrorsMetric,
	)
}

type podDiskUsage struct {
	WAL  measuredVolume
	Data measuredVolume
}

type measuredVolume struct {
	UsedBytes  uint64
	TotalBytes uint64
	ObservedAt time.Time
	SampleAge  time.Duration
	Valid      bool
	Error      string
}

type readPodDiskUsageFunc func(ctx context.Context, ledger *ledgerv1alpha1.Cluster, pod, tlsMode string) (podDiskUsage, error)

type podDiskUsageResult struct {
	Pod   string
	Usage podDiskUsage
	Err   error
}

type reconcileDiskUsage struct {
	// statefulSet is the live StatefulSet the Cluster controls; the default
	// disk-usage reader execs only into pods it controls.
	statefulSet *appsv1.StatefulSet
	once        sync.Once
	results     []podDiskUsageResult
}

// VolumeExpansionReconciler periodically grows the live PVCs owned by one
// Cluster. It owns the per-volume expansion readiness conditions and the live
// PVC storage requests, volume attributes, and bookkeeping annotations. It never owns or
// mutates StatefulSet templates.
type VolumeExpansionReconciler struct {
	client.Client

	APIReader     client.Reader
	Config        *rest.Config
	Clientset     kubernetes.Interface
	Recorder      record.EventRecorder
	ReadDiskUsage readPodDiskUsageFunc
	Now           func() time.Time
}

// +kubebuilder:rbac:groups=ledger.formance.com,resources=clusters,verbs=get;list;watch
// +kubebuilder:rbac:groups=ledger.formance.com,resources=clusters/status,verbs=get;patch;update
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;list;patch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list
// +kubebuilder:rbac:groups="",resources=pods/exec,verbs=create
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=storage.k8s.io,resources=storageclasses,verbs=get
// +kubebuilder:rbac:groups=storage.k8s.io,resources=volumeattributesclasses,verbs=get
// +kubebuilder:rbac:groups=apps,resources=statefulsets,verbs=get
// +kubebuilder:rbac:groups="",resources=persistentvolumes,verbs=get

func (r *VolumeExpansionReconciler) Reconcile(ctx context.Context, req ctrl.Request) (result ctrl.Result, reconcileErr error) {
	var ledger ledgerv1alpha1.Cluster
	if err := r.Get(ctx, req.NamespacedName, &ledger); err != nil {
		if k8serrors.IsNotFound(err) {
			deleteVolumeMetrics(req.Namespace, req.Name)
		}

		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !ledger.DeletionTimestamp.IsZero() {
		deleteVolumeMetrics(ledger.Namespace, ledger.Name)

		return ctrl.Result{}, nil
	}
	defer func() {
		if err := r.persistVolumeExpansionConditions(ctx, &ledger); err != nil {
			reconcileErr = errors.Join(reconcileErr, fmt.Errorf("persisting volume expansion status: %w", err))
			result.RequeueAfter = volumeExpansionRetryInterval
		}
	}()

	applyDefaults(&ledger)
	if suspensionActive(&ledger) {
		return ctrl.Result{RequeueAfter: volumeExpansionRetryInterval}, nil
	}
	definitions := enabledVolumeExpansionDefinitions(&ledger)
	removeDisabledVolumeExpansionConditions(&ledger, definitions)
	if len(definitions) == 0 {
		deleteVolumeMetrics(ledger.Namespace, ledger.Name)
	} else {
		resetVolumeGaugeMetrics(ledger.Namespace, ledger.Name)
	}

	storage := persistenceStorageReconciler{client: r.Client, reader: r.APIReader, ledger: &ledger}
	statefulSet, err := storage.liveStatefulSet(ctx)
	if err != nil {
		reason := "StatefulSetUnavailable"
		if errors.Is(err, errResourceNameConflict) {
			reason = "ResourceNameConflict"
		}
		for _, definition := range persistenceVolumeDefinitions(&ledger) {
			setStorageCondition(&ledger, definition.Name, metav1.ConditionFalse, reason, err.Error())
		}
		for _, definition := range definitions {
			r.recordWarningf(&ledger, "VolumeExpansionPending", "%s auto-expansion is waiting for the live StatefulSet: %v", definition.Name, err)
			setVolumeExpansionCondition(&ledger, definition.Name, metav1.ConditionFalse, reason, err.Error())
		}
		if len(definitions) > 0 {
			volumeExpansionErrorsMetric.WithLabelValues("statefulset", "cluster").Inc()
		}

		return ctrl.Result{RequeueAfter: volumeExpansionRetryInterval}, nil
	}
	storage.statefulSet = statefulSet
	liveReplicas := int32(1)
	if statefulSet.Spec.Replicas != nil {
		liveReplicas = *statefulSet.Spec.Replicas
	}
	if liveReplicas < 1 {
		volumeExpansionErrorsMetric.WithLabelValues("statefulset", "cluster").Inc()
		for _, definition := range persistenceVolumeDefinitions(&ledger) {
			setStorageCondition(&ledger, definition.Name, metav1.ConditionFalse, "StatefulSetInvalid", fmt.Sprintf("live StatefulSet has %d replicas", liveReplicas))
		}
		for _, definition := range definitions {
			setVolumeExpansionCondition(&ledger, definition.Name, metav1.ConditionFalse, "StatefulSetInvalid", fmt.Sprintf("live StatefulSet has %d replicas", liveReplicas))
		}

		return ctrl.Result{RequeueAfter: volumeExpansionRetryInterval}, fmt.Errorf("invariant: live StatefulSet %s/%s has %d replicas", statefulSet.Namespace, statefulSet.Name, liveReplicas)
	}
	tlsMode := currentTLSModeFromStatefulSet(statefulSet)

	nextRequeue := volumeExpansionRequeueInterval
	var reconcileErrors []error
	usage := &reconcileDiskUsage{statefulSet: statefulSet}
	for _, definition := range persistenceVolumeDefinitions(&ledger) {
		retrySoon, err := storage.reconcileVolume(ctx, definition, liveReplicas)
		if retrySoon {
			nextRequeue = volumeExpansionRetryInterval
		}
		if err != nil {
			reconcileErrors = append(reconcileErrors, err)
		}
	}
	// Explicit requests can still be pending while the independent automatic
	// policy runs. It reloads the PVCs after any successful floor patch.
	for _, definition := range definitions {
		retrySoon, err := r.reconcileVolume(ctx, &ledger, definition, tlsMode, liveReplicas, statefulSet, usage)
		conditionType := dataStorageCondition
		if definition.Name == "wal" {
			conditionType = walStorageCondition
		}
		if condition := meta.FindStatusCondition(ledger.Status.Conditions, conditionType); condition != nil &&
			(condition.Reason == "Ready" || condition.Reason == "StorageUpdatePending") {
			if storage.refreshCondition(ctx, definition, liveReplicas) {
				retrySoon = true
			}
		}
		if retrySoon {
			nextRequeue = volumeExpansionRetryInterval
		}
		if err != nil {
			reconcileErrors = append(reconcileErrors, err)
		}
	}
	if len(reconcileErrors) > 0 {
		return ctrl.Result{RequeueAfter: nextRequeue}, errors.Join(reconcileErrors...)
	}

	return ctrl.Result{RequeueAfter: nextRequeue}, nil
}

func enabledVolumeExpansionDefinitions(ledger *ledgerv1alpha1.Cluster) []persistenceVolumeDefinition {
	var enabled []persistenceVolumeDefinition
	for _, definition := range persistenceVolumeDefinitions(ledger) {
		auto := definition.Spec.AutoExpansion
		if definition.AutoExpansionAllowed && auto != nil && auto.Enabled {
			enabled = append(enabled, definition)
		}
	}

	return enabled
}

func (r *VolumeExpansionReconciler) reconcileVolume(
	ctx context.Context,
	ledger *ledgerv1alpha1.Cluster,
	definition persistenceVolumeDefinition,
	tlsMode string,
	replicas int32,
	statefulSet *appsv1.StatefulSet,
	usage *reconcileDiskUsage,
) (bool, error) {
	logger := ctrl.LoggerFrom(ctx).WithValues("volume", definition.Name)
	policy, err := validateAndResolveVolumeSpec(
		definition.Field,
		definition.Spec,
		definition.DefaultSize,
		definition.AutoExpansionAllowed,
	)
	if err != nil {
		r.recordWarningf(ledger, "VolumeExpansionUnsupported", "%s auto-expansion policy is invalid: %v", definition.Name, err)
		setVolumeExpansionCondition(ledger, definition.Name, metav1.ConditionFalse, "PolicyInvalid", err.Error())
		volumeExpansionErrorsMetric.WithLabelValues("policy", definition.Name).Inc()

		return false, nil
	}
	if policy == nil {
		setVolumeExpansionCondition(ledger, definition.Name, metav1.ConditionFalse, "InvariantViolation", "enabled auto-expansion did not resolve a policy")

		return false, fmt.Errorf("invariant: enabled %s auto-expansion did not resolve a policy", definition.Name)
	}

	pvcs, states, err := r.loadVolumePVCs(ctx, ledger, definition.Name, replicas)
	if err != nil {
		volumeExpansionErrorsMetric.WithLabelValues("pvc", definition.Name).Inc()
		r.recordWarningf(ledger, "VolumeExpansionPending", "%s PVC group is not ready: %v", definition.Name, err)
		setVolumeExpansionCondition(ledger, definition.Name, metav1.ConditionFalse, "PVCGroupNotReady", err.Error())

		return true, nil
	}
	storage := persistenceStorageReconciler{client: r.Client, reader: r.APIReader, ledger: ledger, statefulSet: statefulSet}
	if err := storage.validatePVCGroup(ctx, definition, pvcs); err != nil {
		setVolumeExpansionCondition(ledger, definition.Name, metav1.ConditionFalse, "StorageUnsupported", err.Error())

		return true, nil
	}
	if err := r.validateExpandableStorageClasses(ctx, pvcs); err != nil {
		volumeExpansionErrorsMetric.WithLabelValues("storage-class", definition.Name).Inc()
		r.recordWarningf(ledger, "VolumeExpansionUnsupported", "%s PVC group cannot expand: %v", definition.Name, err)
		setVolumeExpansionCondition(ledger, definition.Name, metav1.ConditionFalse, "StorageClassUnsupported", err.Error())

		return true, nil
	}

	// Let the pure policy resolve convergence, pending resize and cooldown first.
	// Those states do not need a pod exec and should not turn an unrelated
	// ledgerctl failure into measurement noise.
	decision := decideVolumeExpansion(*policy, states, nil, r.now())
	var measurements []podVolumeMeasurement
	if decision.Kind == volumeExpansionDecisionIncomplete {
		usage.once.Do(func() {
			usage.results = r.collectDiskUsage(ctx, ledger, usage.statefulSet, tlsMode, replicas)
		})
		measurements = r.measurementsForVolume(usage.results, definition.Name)
		decision = decideVolumeExpansion(*policy, states, measurements, r.now())
	}
	volumeRequestedBytesMetric.WithLabelValues(ledger.Namespace, ledger.Name, definition.Name).
		Set(float64(decision.LargestRequestBytes))
	for _, measurement := range measurements {
		if measurement.Err == nil && measurement.TotalBytes > 0 {
			volumeUsageRatioMetric.WithLabelValues(ledger.Namespace, ledger.Name, measurement.Pod, definition.Name).
				Set(float64(measurement.UsedBytes) / float64(measurement.TotalBytes))
			volumeUsageSampleAgeMetric.WithLabelValues(ledger.Namespace, ledger.Name, measurement.Pod, definition.Name).
				Set(measurement.SampleAge.Seconds())
		}
	}

	logger = logger.WithValues(
		"decision", decision.Kind,
		"currentBytes", decision.LargestRequestBytes,
		"targetBytes", decision.TargetBytes,
		"maximumBytes", policy.MaximumSize.Value(),
		"maxUsageRatio", decision.MaxUsageRatio,
		"failedMeasurements", decision.FailedMeasurements,
	)
	if decision.FailedMeasurements > 0 &&
		(decision.Kind == volumeExpansionDecisionExpand || decision.Kind == volumeExpansionDecisionLimit) {
		r.recordWarningf(ledger, "VolumeExpansionMeasurementFailed", "%s usage failed on %d replica(s); continuing because another replica crossed the threshold", definition.Name, decision.FailedMeasurements)
	}

	switch decision.Kind {
	case volumeExpansionDecisionConverge:
		if err := r.patchPVCGroup(ctx, pvcs, decision.TargetBytes, decision.LastExpansionAt, &storage, definition); err != nil {
			volumeExpansionErrorsMetric.WithLabelValues("patch", definition.Name).Inc()
			setVolumeExpansionCondition(ledger, definition.Name, metav1.ConditionFalse, "PatchFailed", err.Error())

			return true, fmt.Errorf("converging %s PVCs: %w", definition.Name, err)
		}
		logger.Info("converged partially-expanded PVC group")
		volumeExpansionsMetric.WithLabelValues(ledger.Namespace, ledger.Name, definition.Name, "converged").Inc()
		setVolumeExpansionCondition(ledger, definition.Name, metav1.ConditionFalse, "ExpansionPending", "PVC requests converged; waiting for Kubernetes and CSI to finish the resize")

		return true, nil
	case volumeExpansionDecisionPending:
		logger.Info("volume expansion is pending")
		r.recordNormalf(ledger, "VolumeExpansionPending", "%s PVC expansion is still pending", definition.Name)
		volumeExpansionsMetric.WithLabelValues(ledger.Namespace, ledger.Name, definition.Name, "pending").Inc()
		setVolumeExpansionCondition(ledger, definition.Name, metav1.ConditionFalse, "ExpansionPending", "Kubernetes or CSI is still resizing at least one PVC")

		return true, nil
	case volumeExpansionDecisionCooldown:
		logger.Info("volume expansion is in cooldown", "cooldownUntil", decision.LastExpansionAt.Add(policy.Cooldown))
		volumeExpansionsMetric.WithLabelValues(ledger.Namespace, ledger.Name, definition.Name, "cooldown").Inc()
		setVolumeExpansionCondition(ledger, definition.Name, metav1.ConditionTrue, "Ready", "PVC group is healthy and observing the expansion cooldown")

		return false, nil
	case volumeExpansionDecisionIncomplete:
		logger.Info("volume usage measurement is incomplete")
		r.recordWarningf(ledger, "VolumeExpansionMeasurementFailed", "%s usage could not be measured on every replica; no threshold crossing was observed", definition.Name)
		volumeExpansionsMetric.WithLabelValues(ledger.Namespace, ledger.Name, definition.Name, "measurement-incomplete").Inc()
		setVolumeExpansionCondition(ledger, definition.Name, metav1.ConditionFalse, "MeasurementFailed", "usage could not be measured on every replica and no threshold crossing was observed")

		return true, nil
	case volumeExpansionDecisionLimit:
		logger.Info("volume expansion maximum reached")
		r.recordWarningf(ledger, "VolumeExpansionLimitReached", "%s PVCs reached maximumSize %s at %.1f%% usage", definition.Name, policy.MaximumSize.String(), decision.MaxUsageRatio*100)
		volumeExpansionsMetric.WithLabelValues(ledger.Namespace, ledger.Name, definition.Name, "limit-reached").Inc()
		setVolumeExpansionCondition(ledger, definition.Name, metav1.ConditionFalse, "LimitReached", fmt.Sprintf("PVCs reached maximumSize %s at %.1f%% usage", policy.MaximumSize.String(), decision.MaxUsageRatio*100))

		return false, nil
	case volumeExpansionDecisionAboveMax:
		logger.Info("volume request exceeds the configured maximum")
		r.recordWarningf(
			ledger,
			"VolumeExpansionUnsupported",
			"%s PVC request %s exceeds maximumSize %s; refusing to propagate it to the remaining replicas",
			definition.Name,
			formatBytesAsQuantity(decision.LargestRequestBytes),
			policy.MaximumSize.String(),
		)
		volumeExpansionsMetric.WithLabelValues(ledger.Namespace, ledger.Name, definition.Name, "above-maximum").Inc()
		setVolumeExpansionCondition(ledger, definition.Name, metav1.ConditionFalse, "RequestAboveMaximum", "a live PVC request exceeds maximumSize")

		return false, nil
	case volumeExpansionDecisionExpand:
		now := r.now()
		if err := r.patchPVCGroup(ctx, pvcs, decision.TargetBytes, now, &storage, definition); err != nil {
			volumeExpansionErrorsMetric.WithLabelValues("patch", definition.Name).Inc()
			setVolumeExpansionCondition(ledger, definition.Name, metav1.ConditionFalse, "PatchFailed", err.Error())

			return true, fmt.Errorf("expanding %s PVCs: %w", definition.Name, err)
		}
		target := *resource.NewQuantity(decision.TargetBytes, resource.BinarySI)
		logger.Info("requested PVC expansion", "target", target.String())
		r.recordNormalf(ledger, "VolumeExpansionRequested", "%s PVCs expanding from %s to %s after reaching %.1f%% usage", definition.Name, formatBytesAsQuantity(decision.LargestRequestBytes), target.String(), decision.MaxUsageRatio*100)
		volumeRequestedBytesMetric.WithLabelValues(ledger.Namespace, ledger.Name, definition.Name).Set(float64(decision.TargetBytes))
		volumeExpansionsMetric.WithLabelValues(ledger.Namespace, ledger.Name, definition.Name, "requested").Inc()
		setVolumeExpansionCondition(ledger, definition.Name, metav1.ConditionFalse, "ExpansionPending", "requested expansion to "+target.String())

		return true, nil
	case volumeExpansionDecisionNone:
		logger.Info("volume expansion not required")
		volumeExpansionsMetric.WithLabelValues(ledger.Namespace, ledger.Name, definition.Name, "unchanged").Inc()
		setVolumeExpansionCondition(ledger, definition.Name, metav1.ConditionTrue, "Ready", "PVC group is below the expansion threshold")

		return false, nil
	default:
		setVolumeExpansionCondition(ledger, definition.Name, metav1.ConditionFalse, "InvariantViolation", fmt.Sprintf("unknown decision %q", decision.Kind))

		return false, fmt.Errorf("invariant: unknown volume expansion decision %q", decision.Kind)
	}
}

func (r *VolumeExpansionReconciler) loadVolumePVCs(
	ctx context.Context,
	ledger *ledgerv1alpha1.Cluster,
	volume string,
	replicas int32,
) ([]*corev1.PersistentVolumeClaim, []volumePVCState, error) {
	if r.APIReader == nil {
		return nil, nil, errors.New("invariant: APIReader is required for direct PVC reads")
	}

	pvcs := make([]*corev1.PersistentVolumeClaim, 0, replicas)
	states := make([]volumePVCState, 0, replicas)
	now := r.now()
	for ordinal := range replicas {
		name := fmt.Sprintf("%s-%s-%d", volume, resourceName(ledger.Name), ordinal)
		var pvc corev1.PersistentVolumeClaim
		// PVCs are intentionally read through the uncached APIReader. The
		// controller only has get/list/patch RBAC for PVCs (no watch), so the
		// manager cache cannot establish an informer for this resource.
		if err := r.APIReader.Get(ctx, types.NamespacedName{Namespace: ledger.Namespace, Name: name}, &pvc); err != nil {
			return nil, nil, fmt.Errorf("getting PVC %s: %w", name, err)
		}

		requested := pvc.Spec.Resources.Requests[corev1.ResourceStorage]
		capacity := pvc.Status.Capacity[corev1.ResourceStorage]
		annotationValue := pvc.Annotations[annotationLastExpansionAt]
		lastExpansion, err := parseExpansionTime(annotationValue)
		if err != nil {
			r.recordWarningf(
				ledger,
				"VolumeExpansionAnnotationInvalid",
				"PVC %s has invalid %s value %q; ignoring it for cooldown",
				name,
				annotationLastExpansionAt,
				annotationValue,
			)
			ctrl.LoggerFrom(ctx).WithValues(
				"pvc", name,
				"annotation", annotationLastExpansionAt,
				"value", annotationValue,
			).Info("ignoring invalid volume expansion timestamp", "error", err)
			lastExpansion = time.Time{}
		}
		if lastExpansion.After(now) {
			r.recordWarningf(
				ledger,
				"VolumeExpansionAnnotationInvalid",
				"PVC %s has future %s value %s; ignoring it for cooldown",
				name,
				annotationLastExpansionAt,
				lastExpansion.Format(time.RFC3339),
			)
			ctrl.LoggerFrom(ctx).WithValues(
				"pvc", name,
				"annotation", annotationLastExpansionAt,
				"value", lastExpansion.Format(time.RFC3339),
			).Info("ignoring future volume expansion timestamp")
			lastExpansion = time.Time{}
		}

		pvcs = append(pvcs, pvc.DeepCopy())
		states = append(states, volumePVCState{
			Name:            name,
			RequestedBytes:  requested.Value(),
			CapacityBytes:   capacity.Value(),
			Bound:           pvc.Status.Phase == corev1.ClaimBound && pvc.Spec.VolumeName != "",
			ResizePending:   pvcResizePending(&pvc),
			LastExpansionAt: lastExpansion,
		})
	}

	return pvcs, states, nil
}

func (r *VolumeExpansionReconciler) validateExpandableStorageClasses(ctx context.Context, pvcs []*corev1.PersistentVolumeClaim) error {
	return validateExpandableStorageClasses(ctx, r.APIReader, pvcs)
}

func validateExpandableStorageClasses(ctx context.Context, reader client.Reader, pvcs []*corev1.PersistentVolumeClaim) error {
	if reader == nil {
		return errors.New("invariant: APIReader is required for direct StorageClass reads")
	}
	checked := map[string]struct{}{}
	for _, pvc := range pvcs {
		if pvc.Spec.StorageClassName == nil || *pvc.Spec.StorageClassName == "" {
			return fmt.Errorf("PVC %s has no StorageClass", pvc.Name)
		}
		name := *pvc.Spec.StorageClassName
		if _, ok := checked[name]; ok {
			continue
		}
		var storageClass storagev1.StorageClass
		if err := reader.Get(ctx, types.NamespacedName{Name: name}, &storageClass); err != nil {
			return fmt.Errorf("getting StorageClass %s: %w", name, err)
		}
		if storageClass.AllowVolumeExpansion == nil || !*storageClass.AllowVolumeExpansion {
			return fmt.Errorf("StorageClass %s does not set allowVolumeExpansion: true", name)
		}
		checked[name] = struct{}{}
	}

	return nil
}

func (r *VolumeExpansionReconciler) collectDiskUsage(
	ctx context.Context,
	ledger *ledgerv1alpha1.Cluster,
	statefulSet *appsv1.StatefulSet,
	tlsMode string,
	replicas int32,
) []podDiskUsageResult {
	read := r.ReadDiskUsage
	if read == nil {
		read = func(ctx context.Context, ledger *ledgerv1alpha1.Cluster, pod, tlsMode string) (podDiskUsage, error) {
			return r.readPodDiskUsage(ctx, ledger, statefulSet, pod, tlsMode)
		}
	}

	results := make([]podDiskUsageResult, replicas)
	var waitGroup sync.WaitGroup
	for ordinal := range replicas {
		waitGroup.Go(func() {
			pod := podName(ledger.Name, int(ordinal))
			usage, err := read(ctx, ledger, pod, tlsMode)
			results[ordinal] = podDiskUsageResult{Pod: pod, Usage: usage, Err: err}
		})
	}
	waitGroup.Wait()

	return results
}

func (r *VolumeExpansionReconciler) measurementsForVolume(results []podDiskUsageResult, volume string) []podVolumeMeasurement {
	measurements := make([]podVolumeMeasurement, 0, len(results))
	for _, result := range results {
		measurement := podVolumeMeasurement{Pod: result.Pod, Err: result.Err}
		if measurement.Err == nil {
			var selected measuredVolume
			switch volume {
			case "wal":
				selected = result.Usage.WAL
			case "data":
				selected = result.Usage.Data
			default:
				measurement.Err = fmt.Errorf("invariant: unsupported volume kind %q", volume)
			}
			if measurement.Err == nil {
				measurement.Err = validateMeasuredVolume(selected)
				measurement.UsedBytes = selected.UsedBytes
				measurement.TotalBytes = selected.TotalBytes
				measurement.SampleAge = selected.SampleAge
			}
		}
		if measurement.Err != nil {
			volumeExpansionErrorsMetric.WithLabelValues("measurement", volume).Inc()
		}
		measurements = append(measurements, measurement)
	}

	return measurements
}

func volumeExpansionConditionType(volume string) string {
	if volume == "wal" {
		return walVolumeExpansionCondition
	}

	return dataVolumeExpansionCondition
}

func setVolumeExpansionCondition(ledger *ledgerv1alpha1.Cluster, volume string, status metav1.ConditionStatus, reason, message string) {
	meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{
		Type:               volumeExpansionConditionType(volume),
		Status:             status,
		ObservedGeneration: ledger.Generation,
		Reason:             reason,
		Message:            message,
	})
}

func removeVolumeExpansionConditions(ledger *ledgerv1alpha1.Cluster) {
	meta.RemoveStatusCondition(&ledger.Status.Conditions, walVolumeExpansionCondition)
	meta.RemoveStatusCondition(&ledger.Status.Conditions, dataVolumeExpansionCondition)
	meta.RemoveStatusCondition(&ledger.Status.Conditions, walStorageCondition)
	meta.RemoveStatusCondition(&ledger.Status.Conditions, dataStorageCondition)
}

func removeDisabledVolumeExpansionConditions(ledger *ledgerv1alpha1.Cluster, definitions []persistenceVolumeDefinition) {
	enabled := make(map[string]struct{}, len(definitions))
	for _, definition := range definitions {
		enabled[volumeExpansionConditionType(definition.Name)] = struct{}{}
	}
	for _, conditionType := range []string{walVolumeExpansionCondition, dataVolumeExpansionCondition} {
		if _, ok := enabled[conditionType]; !ok {
			meta.RemoveStatusCondition(&ledger.Status.Conditions, conditionType)
		}
	}
}

func isVolumeExpansionCondition(condition metav1.Condition) bool {
	return condition.Type == walVolumeExpansionCondition || condition.Type == dataVolumeExpansionCondition ||
		condition.Type == walStorageCondition || condition.Type == dataStorageCondition
}

func (r *VolumeExpansionReconciler) persistVolumeExpansionConditions(ctx context.Context, desired *ledgerv1alpha1.Cluster) error {
	desiredConditions := make([]metav1.Condition, 0, 4)
	for _, condition := range desired.Status.Conditions {
		if isVolumeExpansionCondition(condition) {
			desiredConditions = append(desiredConditions, condition)
		}
	}

	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest := &ledgerv1alpha1.Cluster{}
		if err := r.Get(ctx, client.ObjectKeyFromObject(desired), latest); err != nil {
			return client.IgnoreNotFound(err)
		}
		before := append([]metav1.Condition(nil), latest.Status.Conditions...)
		removeVolumeExpansionConditions(latest)
		for _, condition := range desiredConditions {
			meta.SetStatusCondition(&latest.Status.Conditions, condition)
		}
		if apiequality.Semantic.DeepEqual(before, latest.Status.Conditions) {
			return nil
		}

		return r.Status().Update(ctx, latest)
	})
}

// readPodDiskUsage execs the disk-usage probe into pod, only when statefulSet,
// the Cluster's own StatefulSet, controls that pod (ownedPodExec).
func (r *VolumeExpansionReconciler) readPodDiskUsage(
	ctx context.Context,
	ledger *ledgerv1alpha1.Cluster,
	statefulSet *appsv1.StatefulSet,
	pod, tlsMode string,
) (podDiskUsage, error) {
	command, err := volumeDiskUsageCommand(ledger.Name, tlsMode)
	if err != nil {
		return podDiskUsage{}, err
	}
	result, err := ownedPodExec(statefulSet, podExecWithTimeout)(ctx, r.Config, r.Clientset, ledger.Namespace, pod, ledgerContainer, command)
	if err != nil {
		return podDiskUsage{}, fmt.Errorf("reading disk usage from %s: %w", pod, err)
	}

	usage, err := parsePodDiskUsage([]byte(result.Stdout))
	if err != nil {
		return podDiskUsage{}, fmt.Errorf("parsing disk usage from %s: %w", pod, err)
	}

	return usage, nil
}

func volumeDiskUsageCommand(ledgerName, tlsMode string) ([]string, error) {
	// The command runs inside the target pod. Its GRPC_PORT is the actual
	// listener port, even when a rejected Cluster spec or a partial rollout
	// differs from the pod that is still serving.
	serverAddr := fmt.Sprintf("$POD_NAME.%s.$POD_NAMESPACE.svc.cluster.local:$GRPC_PORT", headlessServiceName(ledgerName))

	return ledgerctlCommand(serverAddr, tlsMode, ledgerctlInvocation{
		Args:   []string{"cluster", "disk-usage", "--json"},
		Scopes: []string{"ledger:ReadCluster"},
	})
}

func (r *VolumeExpansionReconciler) patchPVCGroup(
	ctx context.Context,
	pvcs []*corev1.PersistentVolumeClaim,
	targetBytes int64,
	expansionTime time.Time,
	storage *persistenceStorageReconciler,
	definition persistenceVolumeDefinition,
) error {
	if expansionTime.IsZero() {
		expansionTime = r.now()
	}
	target := *resource.NewQuantity(targetBytes, resource.BinarySI)
	for _, pvc := range pvcs {
		err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			var latest corev1.PersistentVolumeClaim
			if r.APIReader == nil {
				return errors.New("invariant: APIReader is required for direct PVC patch reads")
			}
			if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(pvc), &latest); err != nil {
				return err
			}
			if latest.UID != pvc.UID {
				return fmt.Errorf("PVC %s was replaced during expansion", pvc.Name)
			}
			if err := storage.validateCurrentPVC(ctx, definition, &latest); err != nil {
				return err
			}
			current := latest.Spec.Resources.Requests[corev1.ResourceStorage]
			if current.Cmp(target) >= 0 {
				return nil
			}
			base := latest.DeepCopy()
			if latest.Spec.Resources.Requests == nil {
				latest.Spec.Resources.Requests = corev1.ResourceList{}
			}
			latest.Spec.Resources.Requests[corev1.ResourceStorage] = target
			if latest.Annotations == nil {
				latest.Annotations = map[string]string{}
			}
			latest.Annotations[annotationLastExpansionAt] = expansionTime.UTC().Format(time.RFC3339)
			latest.Annotations[annotationLastExpansionTarget] = target.String()

			return r.Patch(ctx, &latest, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
		})
		if err != nil {
			return fmt.Errorf("patching PVC %s to %s: %w", pvc.Name, target.String(), err)
		}
	}

	return nil
}

func (r *VolumeExpansionReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&ledgerv1alpha1.Cluster{}).
		Named("volume-expansion").
		WithOptions(controller.Options{MaxConcurrentReconciles: 4}).
		Complete(r)
}

func (r *VolumeExpansionReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}

	return time.Now()
}

func (r *VolumeExpansionReconciler) recordNormalf(object runtime.Object, reason, format string, args ...any) {
	if r.Recorder != nil {
		r.Recorder.Eventf(object, corev1.EventTypeNormal, reason, format, args...)
	}
}

func (r *VolumeExpansionReconciler) recordWarningf(object runtime.Object, reason, format string, args ...any) {
	if r.Recorder != nil {
		r.Recorder.Eventf(object, corev1.EventTypeWarning, reason, format, args...)
	}
}

func pvcResizePending(pvc *corev1.PersistentVolumeClaim) bool {
	for _, condition := range pvc.Status.Conditions {
		if condition.Status != corev1.ConditionTrue {
			continue
		}
		if condition.Type == corev1.PersistentVolumeClaimResizing ||
			condition.Type == corev1.PersistentVolumeClaimFileSystemResizePending {
			return true
		}
	}

	return false
}

func parseExpansionTime(value string) (time.Time, error) {
	if value == "" {
		return time.Time{}, nil
	}

	return time.Parse(time.RFC3339, value)
}

func formatBytesAsQuantity(value int64) string {
	return resource.NewQuantity(value, resource.BinarySI).String()
}

type podDiskUsageVolumeJSON struct {
	UsedBytes   protoJSONUint64 `json:"usedBytes"`
	TotalBytes  protoJSONUint64 `json:"totalBytes"`
	ObservedAt  protoJSONUint64 `json:"observedAtUs"`
	SampleAgeMS protoJSONUint64 `json:"sampleAgeMs"`
	Valid       bool            `json:"valid"`
	Error       string          `json:"error"`
}

func measuredVolumeFromJSON(volume podDiskUsageVolumeJSON) (measuredVolume, error) {
	observedAtUs := uint64(volume.ObservedAt)
	if observedAtUs > math.MaxInt64 {
		return measuredVolume{}, errors.New("reported observedAtUs exceeds int64")
	}
	sampleAgeMS := uint64(volume.SampleAgeMS)
	if sampleAgeMS > uint64(math.MaxInt64/int64(time.Millisecond)) {
		return measuredVolume{}, errors.New("reported sampleAgeMs exceeds time.Duration")
	}

	var observedAt time.Time
	if observedAtUs > 0 {
		observedAt = time.UnixMicro(int64(observedAtUs)).UTC()
	}

	return measuredVolume{
		UsedBytes:  uint64(volume.UsedBytes),
		TotalBytes: uint64(volume.TotalBytes),
		ObservedAt: observedAt,
		SampleAge:  time.Duration(sampleAgeMS) * time.Millisecond,
		Valid:      volume.Valid,
		Error:      volume.Error,
	}, nil
}

func validateMeasuredVolume(volume measuredVolume) error {
	// This mirrors diskusage.SampleUsable in the root module. The operator is a
	// separate Go module and deliberately trusts the server-computed SampleAge
	// instead of recomputing age from ObservedAt across node clocks.
	if !volume.Valid {
		if volume.Error != "" {
			return fmt.Errorf("latest collection attempt failed: %s", volume.Error)
		}

		return errors.New("latest collection attempt failed")
	}
	if volume.TotalBytes == 0 {
		return errors.New("reported totalBytes is zero")
	}
	if volume.ObservedAt.IsZero() {
		return errors.New("reported observedAtUs is zero")
	}
	if volume.SampleAge > maximumDiskUsageSampleAge {
		return fmt.Errorf("disk usage sample is stale: age %s exceeds %s", volume.SampleAge, maximumDiskUsageSampleAge)
	}

	return nil
}

func resetVolumeGaugeMetrics(namespace, cluster string) {
	labels := prometheus.Labels{"namespace": namespace, "cluster": cluster}
	volumeUsageRatioMetric.DeletePartialMatch(labels)
	volumeUsageSampleAgeMetric.DeletePartialMatch(labels)
	volumeRequestedBytesMetric.DeletePartialMatch(labels)
}

func deleteVolumeMetrics(namespace, cluster string) {
	resetVolumeGaugeMetrics(namespace, cluster)
	volumeExpansionsMetric.DeletePartialMatch(prometheus.Labels{"namespace": namespace, "cluster": cluster})
}

func parsePodDiskUsage(data []byte) (podDiskUsage, error) {
	var payload struct {
		WALVolume  podDiskUsageVolumeJSON `json:"walVolume"`
		DataVolume podDiskUsageVolumeJSON `json:"dataVolume"`
	}
	if err := json.Unmarshal(data, &payload); err != nil {
		return podDiskUsage{}, err
	}
	wal, err := measuredVolumeFromJSON(payload.WALVolume)
	if err != nil {
		return podDiskUsage{}, fmt.Errorf("parsing WAL volume: %w", err)
	}
	dataVolume, err := measuredVolumeFromJSON(payload.DataVolume)
	if err != nil {
		return podDiskUsage{}, fmt.Errorf("parsing data volume: %w", err)
	}

	return podDiskUsage{
		WAL:  wal,
		Data: dataVolume,
	}, nil
}
