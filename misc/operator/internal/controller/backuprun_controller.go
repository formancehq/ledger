package controller

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

// +kubebuilder:rbac:groups=ledger.formance.com,resources=backupruns,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=ledger.formance.com,resources=backupruns/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=ledger.formance.com,resources=backupruns/finalizers,verbs=update
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods/log,verbs=get

// BackupRunReconciler reconciles a BackupRun object.
//
// A BackupRun represents a single backup execution. It is created either:
//   - by the BackupReconciler when a cron schedule fires, or
//   - manually (e.g. by the kubectl-ledger plugin or directly with kubectl apply).
//
// The reconciler enforces a Forbid concurrency policy: if another run for the
// same parent Backup is in the Running phase, this run stays Pending and
// is re-enqueued until the in-flight run terminates.
//
// Backups themselves are delegated to a dedicated batchv1.Job per run; the
// reconciler does not block the controller while ledgerctl uploads to S3 — it
// creates the Job, watches its status, parses the JSON summary from the pod
// logs on success, and surfaces failures on the run status.
type BackupRunReconciler struct {
	client.Client

	// APIReader reads the Cluster Service directly from the API server, so a
	// Service replaced before Job creation is not hidden by a stale cache.
	APIReader client.Reader
	Scheme    *runtime.Scheme
	Clientset kubernetes.Interface
}

// concurrencyRequeue is how long to wait before re-checking when another run
// is in flight for the same Backup.
const concurrencyRequeue = 10 * time.Second

func (r *BackupRunReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var run ledgerv1alpha1.BackupRun
	if err := r.Get(ctx, req.NamespacedName, &run); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	if !run.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	if run.IsTerminal() {
		return ctrl.Result{}, r.releaseClusterBackupReservation(ctx, &run)
	}

	var backup ledgerv1alpha1.Backup
	if err := r.Get(ctx, types.NamespacedName{
		Name:      run.Spec.BackupRef,
		Namespace: run.Namespace,
	}, &backup); err != nil {
		if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, fmt.Errorf("reading Backup %q: %w", run.Spec.BackupRef, err)
		}

		return r.setRunFailed(ctx, &run, fmt.Sprintf("Backup %q not found: %v", run.Spec.BackupRef, err))
	}

	var cluster ledgerv1alpha1.Cluster
	reader := r.APIReader
	if reader == nil {
		reader = r.Client
	}
	if err := reader.Get(ctx, types.NamespacedName{
		Name:      backup.Spec.ClusterRef,
		Namespace: backup.Namespace,
	}, &cluster); err != nil {
		if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, fmt.Errorf("reading Cluster %q: %w", backup.Spec.ClusterRef, err)
		}

		return r.setRunFailed(ctx, &run, fmt.Sprintf("Cluster %q not found: %v", backup.Spec.ClusterRef, err))
	}
	if suspensionActive(&cluster) && !backupRunReserved(&cluster, &run) && run.Status.Phase != ledgerv1alpha1.BackupRunPhaseRunning {
		if run.Status.Phase != ledgerv1alpha1.BackupRunPhasePending || run.Status.Message != "waiting for Cluster resume" {
			run.Status.Phase = ledgerv1alpha1.BackupRunPhasePending
			run.Status.Message = "waiting for Cluster resume"
			if err := r.Status().Update(ctx, &run); err != nil {
				return ctrl.Result{}, err
			}
		}

		return ctrl.Result{RequeueAfter: concurrencyRequeue}, nil
	}

	// Forbid concurrency: any sibling already Running blocks this one.
	if blocking, err := r.findBlockingSibling(ctx, &run); err != nil {
		return ctrl.Result{}, fmt.Errorf("listing sibling runs: %w", err)
	} else if blocking != "" {
		if run.Status.Phase != ledgerv1alpha1.BackupRunPhasePending {
			run.Status.Phase = ledgerv1alpha1.BackupRunPhasePending
			run.Status.Message = fmt.Sprintf("waiting for run %q to complete", blocking)
			if err := r.Status().Update(ctx, &run); err != nil {
				return ctrl.Result{}, err
			}
		}

		return ctrl.Result{RequeueAfter: concurrencyRequeue}, nil
	}
	if run.Status.Phase != ledgerv1alpha1.BackupRunPhaseRunning {
		admitted, err := r.reserveClusterBackup(ctx, backup.Spec.ClusterRef, &run)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("reserving Cluster backup admission: %w", err)
		}
		if !admitted {
			return ctrl.Result{RequeueAfter: concurrencyRequeue}, nil
		}
	}

	if err := r.reserveBackupRun(ctx, &run); err != nil {
		return ctrl.Result{}, err
	}

	return r.reconcileReservedRun(ctx, &run, &backup, &cluster)
}

// reserveBackupRun persists the sibling exclusion before any Job write. An
// uncertain Create outcome can then be retried under the same reservation.
func (r *BackupRunReconciler) reserveBackupRun(ctx context.Context, run *ledgerv1alpha1.BackupRun) error {
	if run.Status.Phase == ledgerv1alpha1.BackupRunPhaseRunning {
		return nil
	}

	run.Status.Phase = ledgerv1alpha1.BackupRunPhaseRunning
	run.Status.Message = ""
	if run.Status.StartTime == nil {
		now := metav1.Now()
		run.Status.StartTime = &now
	}

	return r.Status().Update(ctx, run)
}

func (r *BackupRunReconciler) reconcileReservedRun(
	ctx context.Context,
	run *ledgerv1alpha1.BackupRun,
	backup *ledgerv1alpha1.Backup,
	cluster *ledgerv1alpha1.Cluster,
) (ctrl.Result, error) {
	job, err := r.ensureBackupJob(ctx, run, backup, cluster)
	if err != nil {
		if _, ok := errors.AsType[*permanentBackupJobError](err); ok {
			return r.setRunFailed(ctx, run, fmt.Sprintf("provisioning backup Job: %v", err))
		}
		// A transport error does not prove Create failed. Keep the reservation
		// and retry the deterministic name, including after AlreadyExists.
		return r.retryRun(ctx, run, fmt.Errorf("provisioning backup Job: %w", err))
	}

	action, message := nextBackupRunJobAction(job)
	switch action {
	case backupRunWaitForJob:
		// Clear a previous diagnostic once the owned Job is available and running.
		if run.Status.Message != "" {
			run.Status.Message = ""
			if err := r.Status().Update(ctx, run); err != nil {
				return ctrl.Result{}, err
			}
		}

		// Wait for the next status update via the Owns watch.
		log.FromContext(ctx).V(1).Info("backup Job still in progress", "job", job.Name, "active", job.Status.Active)

		return ctrl.Result{}, nil
	case backupRunRecordJobFailure:
		return r.setRunFailed(ctx, run, cmp.Or(message, "backup Job failed without a status message"))
	case backupRunRecoverJobResult:
		return r.completeRunFromJob(ctx, run, job)
	default:
		return ctrl.Result{}, fmt.Errorf("unknown BackupRun Job action %d", action)
	}
}

func (r *BackupRunReconciler) completeRunFromJob(ctx context.Context, run *ledgerv1alpha1.BackupRun, job *batchv1.Job) (ctrl.Result, error) {
	// A completed Job's result may be temporarily unavailable. Retry observation
	// without releasing the reservation or misclassifying the execution outcome.
	if err := r.applyJobResult(ctx, run, job); err != nil {
		if _, ok := errors.AsType[*backupResultReadError](err); ok {
			return r.retryRun(ctx, run, fmt.Errorf("reading backup result: %w", err))
		}

		return r.setRunFailed(ctx, run, fmt.Sprintf("reading backup result: %v", err))
	}

	completedAt := time.Now()
	completion := metav1.NewTime(completedAt)
	run.Status.Phase = ledgerv1alpha1.BackupRunPhaseSucceeded
	run.Status.Message = ""
	run.Status.CompletionTime = &completion
	run.Status.Result.Time = &completion
	run.Status.Result.CompletionUnixNano = completedAt.UnixNano()
	meta.SetStatusCondition(&run.Status.Conditions, metav1.Condition{
		Type:               "BackupCompleted",
		Status:             metav1.ConditionTrue,
		Reason:             "Succeeded",
		ObservedGeneration: run.Generation,
	})
	if err := r.Status().Update(ctx, run); err != nil {
		return ctrl.Result{}, err
	}

	return ctrl.Result{}, nil
}

func backupRunReserved(cluster *ledgerv1alpha1.Cluster, run *ledgerv1alpha1.BackupRun) bool {
	uid, exists := cluster.Status.BackupReservations[run.Name]

	return exists && uid == string(run.UID)
}

// reserveClusterBackup uses the Cluster status resourceVersion as the common
// fence with suspension intent. Whichever status update wins forces the other
// controller to retry against the winner before it can start a Job or stop Pods.
func (r *BackupRunReconciler) reserveClusterBackup(ctx context.Context, clusterName string, run *ledgerv1alpha1.BackupRun) (bool, error) {
	reader := r.APIReader
	if reader == nil {
		reader = r.Client
	}
	admitted := false
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		// Re-read suspension on every conflict: a competing status writer may
		// have started quiescing after the previous reservation attempt.
		cluster := &ledgerv1alpha1.Cluster{}
		if err := reader.Get(ctx, types.NamespacedName{Name: clusterName, Namespace: run.Namespace}, cluster); err != nil {
			return err
		}
		if backupRunReserved(cluster, run) {
			admitted = true

			return nil
		}
		if suspensionActive(cluster) {
			return nil
		}
		if cluster.Status.BackupReservations == nil {
			cluster.Status.BackupReservations = make(map[string]string)
		}
		cluster.Status.BackupReservations[run.Name] = string(run.UID)
		if err := r.Status().Update(ctx, cluster); err != nil {
			return err
		}
		admitted = true

		return nil
	})

	return admitted, err
}

func (r *BackupRunReconciler) releaseClusterBackupReservation(ctx context.Context, run *ledgerv1alpha1.BackupRun) error {
	backup := &ledgerv1alpha1.Backup{}
	if err := r.Get(ctx, types.NamespacedName{Name: run.Spec.BackupRef, Namespace: run.Namespace}, backup); err != nil {
		return client.IgnoreNotFound(err)
	}
	reader := r.APIReader
	if reader == nil {
		reader = r.Client
	}

	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		cluster := &ledgerv1alpha1.Cluster{}
		if err := reader.Get(ctx, types.NamespacedName{Name: backup.Spec.ClusterRef, Namespace: run.Namespace}, cluster); err != nil {
			return client.IgnoreNotFound(err)
		}
		if !backupRunReserved(cluster, run) {
			return nil
		}
		delete(cluster.Status.BackupReservations, run.Name)

		return r.Status().Update(ctx, cluster)
	})
}

// permanentBackupJobError identifies a definitive validation failure before
// execution, rather than an unknown outcome of an API operation.
type permanentBackupJobError struct {
	error
}

// ensureBackupJob creates the Job for the run on first reconcile and returns
// the live Job afterwards. The Job is owner-referenced by the BackupRun
// so deletion cascades.
func (r *BackupRunReconciler) ensureBackupJob(
	ctx context.Context,
	run *ledgerv1alpha1.BackupRun,
	backup *ledgerv1alpha1.Backup,
	ls *ledgerv1alpha1.Cluster,
) (*batchv1.Job, error) {
	existing := &batchv1.Job{}
	err := r.Get(ctx, types.NamespacedName{Name: backupJobName(run), Namespace: run.Namespace}, existing)
	if err == nil {
		if !metav1.IsControlledBy(existing, run) {
			return nil, fmt.Errorf("job %q is not controlled by BackupRun %q (UID %s)", existing.Name, run.Name, run.UID)
		}

		return existing, nil
	}

	if !apierrors.IsNotFound(err) {
		return nil, fmt.Errorf("looking up Job: %w", err)
	}
	// Desired spec may already omit TLS while the live workload is optional.
	// Resolve both transport and trust from the same owned workload snapshot.
	// Absence during orphan/recreate is retryable, never a plaintext fallback.
	sts := &appsv1.StatefulSet{}
	if err := r.Get(ctx, types.NamespacedName{Name: resourceName(ls.Name), Namespace: ls.Namespace}, sts); err != nil {
		return nil, fmt.Errorf("resolving TLS workload for Cluster %q: %w", ls.Name, err)
	}
	if !metav1.IsControlledBy(sts, ls) {
		return nil, fmt.Errorf("StatefulSet %q is not controlled by Cluster %q (UID %s)", sts.Name, ls.Name, ls.UID)
	}
	ledgerImage, err := backupLedgerImage(sts)
	if err != nil {
		return nil, fmt.Errorf("resolving Ledger image for Cluster %q: %w", ls.Name, err)
	}
	// The Job dials the ClusterIP Service backupServerAddr names, not the
	// StatefulSet, so that Service must be the Cluster's too. Checking it,
	// rather than dialing a pod address, keeps the Service's routing to any pod
	// (the leader proxies the backup) and its certificate SAN; the ownership of
	// its endpoints follows from the operator writing its selector. The read is
	// uncached so a replacement that already happened is seen; a Service
	// replaced after this check, while the Job starts, is not detected.
	if r.APIReader == nil {
		return nil, errors.New("APIReader not configured")
	}
	if err := requireClusterService(ctx, r.APIReader, ls); err != nil {
		return nil, fmt.Errorf("resolving the Service of Cluster %q: %w", ls.Name, err)
	}
	tlsMode := currentTLSModeFromStatefulSet(sts)
	effective := ls.DeepCopy()
	if tlsMode == tlsModeRequired || tlsMode == tlsModeOptional {
		effective.Spec.TLS = tlsConfigFromStatefulSet(sts)
		if effective.Spec.TLS == nil {
			return nil, fmt.Errorf("TLS workload %q has no certificate Secret reference", sts.Name)
		}
	} else if tlsMode != tlsModeDisabled {
		return nil, fmt.Errorf("workload %q has invalid TLS mode %q", sts.Name, tlsMode)
	}

	desired, err := buildBackupJob(run, backup, effective, tlsMode, ledgerImage)
	if err != nil {
		return nil, &permanentBackupJobError{err}
	}

	if err := controllerutil.SetControllerReference(run, desired, r.Scheme); err != nil {
		return nil, &permanentBackupJobError{fmt.Errorf("setting owner reference on Job: %w", err)}
	}

	if err := r.Create(ctx, desired); err != nil {
		if apierrors.IsInvalid(err) || apierrors.IsBadRequest(err) {
			return nil, &permanentBackupJobError{fmt.Errorf("creating Job: %w", err)}
		}

		return nil, fmt.Errorf("creating Job: %w", err)
	}

	return desired, nil
}

func backupLedgerImage(sts *appsv1.StatefulSet) (string, error) {
	for _, container := range sts.Spec.Template.Spec.Containers {
		if container.Name != ledgerContainer {
			continue
		}
		if container.Image == "" {
			return "", fmt.Errorf("StatefulSet %q has an empty Ledger container image", sts.Name)
		}

		return container.Image, nil
	}

	return "", fmt.Errorf("StatefulSet %q has no Ledger container", sts.Name)
}

// applyJobResult fetches the JSON summary produced by the Job's ledgerctl
// invocation and stamps the corresponding status sub-object on the
// BackupRun. The summary is read from
// ContainerStatus.State.Terminated.Message (populated from the container's
// terminationMessagePath when ledgerctl --json finishes cleanly) and falls
// back to the merged stdout+stderr log stream if the structured field is
// missing — e.g. the container died before writing the file.
func (r *BackupRunReconciler) applyJobResult(
	ctx context.Context,
	run *ledgerv1alpha1.BackupRun,
	job *batchv1.Job,
) error {
	payload, err := fetchJobResultPayload(ctx, r.Clientset, job.Namespace, job.Name)
	if err != nil {
		return &backupResultReadError{err}
	}

	now := metav1.Now()

	var result checkpointResult
	if err := parseBackupResult(payload, &result); err != nil {
		return err
	}
	run.Status.Result = backupResult(result, &now)

	return nil
}

func backupResult(result checkpointResult, now *metav1.Time) *ledgerv1alpha1.BackupResult {
	return &ledgerv1alpha1.BackupResult{
		Time:              now,
		FilesUploaded:     result.FilesUploaded,
		FilesDeleted:      result.FilesDeleted,
		OrphansDeleted:    result.OrphansDeleted,
		TotalFiles:        result.TotalFiles,
		DurationMs:        result.DurationMs,
		LastLogSequence:   result.LastLogSequence,
		LastAuditSequence: result.LastAuditSequence,
		LastAppliedIndex:  result.LastAppliedIndex,
	}
}

// backupResultReadError distinguishes unavailable evidence from an acquired
// payload that definitively cannot be interpreted as a backup summary.
type backupResultReadError struct {
	error
}

func (e *backupResultReadError) Unwrap() error { return e.error }

// retryRun preserves the execution reservation and records changed diagnostics.
// Returning the cause asks controller-runtime to retry with its error backoff.
func (r *BackupRunReconciler) retryRun(ctx context.Context, run *ledgerv1alpha1.BackupRun, cause error) (ctrl.Result, error) {
	if run.Status.Message != cause.Error() {
		run.Status.Message = cause.Error()
		if err := r.Status().Update(ctx, run); err != nil {
			return ctrl.Result{}, errors.Join(cause, fmt.Errorf("recording retry error: %w", err))
		}
	}

	return ctrl.Result{}, cause
}

// setRunFailed transitions the run to Failed with the given message and returns a terminal result.
func (r *BackupRunReconciler) setRunFailed(ctx context.Context, run *ledgerv1alpha1.BackupRun, message string) (ctrl.Result, error) {
	completion := metav1.Now()
	run.Status.Phase = ledgerv1alpha1.BackupRunPhaseFailed
	run.Status.Message = message
	run.Status.CompletionTime = &completion
	meta.SetStatusCondition(&run.Status.Conditions, metav1.Condition{
		Type:               "BackupCompleted",
		Status:             metav1.ConditionFalse,
		Reason:             "Failed",
		Message:            message,
		ObservedGeneration: run.Generation,
	})
	if err := r.Status().Update(ctx, run); err != nil {
		return ctrl.Result{}, err
	}

	return ctrl.Result{}, nil
}

// findBlockingSibling returns the name of an in-flight sibling BackupRun
// (same parent backup, Running phase) that blocks the current run, or "" if
// none. Self is excluded.
func (r *BackupRunReconciler) findBlockingSibling(ctx context.Context, run *ledgerv1alpha1.BackupRun) (string, error) {
	runs, err := listBackupRuns(ctx, r.Client, client.ObjectKey{Namespace: run.Namespace, Name: run.Spec.BackupRef})
	if err != nil {
		return "", err
	}

	for i := range runs {
		s := &runs[i]
		if s.UID == run.UID {
			continue
		}

		if s.Status.Phase == ledgerv1alpha1.BackupRunPhaseRunning {
			return s.Name, nil
		}
	}

	return "", nil
}

func (r *BackupRunReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := indexBackupRunParent(context.Background(), mgr.GetFieldIndexer()); err != nil {
		return err
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&ledgerv1alpha1.BackupRun{}).
		Owns(&batchv1.Job{}).
		Named("backuprun").
		Complete(r)
}
