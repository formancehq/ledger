package controller

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/robfig/cron/v3"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

// +kubebuilder:rbac:groups=ledger.formance.com,resources=backups,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=ledger.formance.com,resources=backups/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=ledger.formance.com,resources=backups/finalizers,verbs=update

const (
	defaultSuccessfulRunsHistoryLimit int32 = 3
	defaultFailedRunsHistoryLimit     int32 = 1
)

// BackupReconciler reconciles a Backup object.
//
// The reconciler acts as a scheduler/template: it does NOT run backups itself.
// When a cron schedule fires, it creates a BackupRun whose own reconciler
// performs the actual ledgerctl invocation. It also maintains Backup status
// summaries from the latest Succeeded child runs and prunes runs in excess of the
// configured history limits. Completion cursors survive pruning; parent and child
// reads bypass informer caches to avoid restoring stale scheduling/status data.
type BackupReconciler struct {
	client.Client

	// APIReader reads Backups and child runs directly from the API server.
	// Independent informer lag must not rewind durable cursors or summaries.
	APIReader client.Reader

	Scheme    *runtime.Scheme
	Config    *rest.Config
	Clientset kubernetes.Interface
}

func (r *BackupReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	return r.reconcile(ctx, req, time.Now())
}

func (r *BackupReconciler) reconcile(ctx context.Context, req ctrl.Request, now time.Time) (ctrl.Result, error) {
	if r.APIReader == nil {
		return ctrl.Result{}, errors.New("APIReader not configured")
	}

	var backup ledgerv1alpha1.Backup
	if err := r.APIReader.Get(ctx, req.NamespacedName, &backup); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	if !backup.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	// Validate that the referenced Cluster exists.
	var cluster ledgerv1alpha1.Cluster
	if err := r.APIReader.Get(ctx, types.NamespacedName{
		Name:      backup.Spec.ClusterRef,
		Namespace: backup.Namespace,
	}, &cluster); err != nil {
		return r.setFailed(ctx, &backup, fmt.Sprintf("Cluster %q not found: %v", backup.Spec.ClusterRef, err))
	}

	parser := cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)

	var schedule cron.Schedule
	if backup.Spec.Schedule != "" {
		var err error
		schedule, err = parser.Parse(backup.Spec.Schedule)
		if err != nil {
			return r.setFailed(ctx, &backup, fmt.Sprintf("invalid backup schedule: %v", err))
		}
	}

	meta.SetStatusCondition(&backup.Status.Conditions, metav1.Condition{
		Type:               "ConfigValid",
		Status:             metav1.ConditionTrue,
		Reason:             "Valid",
		ObservedGeneration: backup.Generation,
	})

	runs, err := r.listChildRuns(ctx, &backup)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("listing child runs: %w", err)
	}

	// Capture terminal progress before history can be pruned, even with schedules
	// disabled. Successful summaries remain distinct from scheduling cursors.
	r.refreshStatusSummaries(&backup, runs)
	r.refreshCompletionCursors(&backup, runs)
	if err := r.reclaimBackupReservations(ctx, &cluster); err != nil {
		return ctrl.Result{}, fmt.Errorf("reclaiming BackupRun reservations: %w", err)
	}
	if suspensionActive(&cluster) {
		backup.Status.Phase = ledgerv1alpha1.BackupPhasePending
		backup.Status.Message = "waiting for Cluster suspension or resume to finish"
		backup.Status.NextBackupTime = nil
		if err := r.Status().Update(ctx, &backup); err != nil {
			return ctrl.Result{}, err
		}

		return ctrl.Result{RequeueAfter: concurrencyRequeue}, nil
	}

	var nextRequeue time.Duration

	if schedule != nil {
		next, err := r.scheduleRun(ctx, &backup, runs, schedule, now)
		if err != nil {
			return ctrl.Result{}, err
		}
		backup.Status.NextBackupTime = &metav1.Time{Time: next}
		nextRequeue = minDuration(nextRequeue, next.Sub(now))
	} else {
		backup.Status.NextBackupTime = nil
	}

	backup.Status.Phase = ledgerv1alpha1.BackupPhaseReady
	backup.Status.Message = ""
	if err := r.Status().Update(ctx, &backup); err != nil {
		return ctrl.Result{}, err
	}

	// Persist cursors and summaries before deleting their source evidence. If
	// the status write fails, terminal children must remain available on retry.
	if err := r.pruneRuns(ctx, &backup, runs); err != nil {
		return ctrl.Result{}, fmt.Errorf("pruning runs: %w", err)
	}

	if nextRequeue > 0 {
		nextRequeue += time.Second
	}

	return ctrl.Result{RequeueAfter: nextRequeue}, nil
}

// reclaimBackupReservations removes entries whose run is gone or terminal.
// Read the Cluster before the runs so a concurrent admission status update
// conflicts with this cleanup rather than losing the new reservation.
func (r *BackupReconciler) reclaimBackupReservations(ctx context.Context, cluster *ledgerv1alpha1.Cluster) error {
	if len(cluster.Status.BackupReservations) == 0 {
		return nil
	}
	runs := &ledgerv1alpha1.BackupRunList{}
	if err := r.APIReader.List(ctx, runs, client.InNamespace(cluster.Namespace)); err != nil {
		return fmt.Errorf("listing BackupRuns: %w", err)
	}
	active := make(map[string]string, len(runs.Items))
	for i := range runs.Items {
		run := &runs.Items[i]
		if !run.IsTerminal() {
			active[run.Name] = string(run.UID)
		}
	}
	changed := false
	for name, uid := range cluster.Status.BackupReservations {
		if active[name] != uid {
			delete(cluster.Status.BackupReservations, name)
			changed = true
		}
	}
	if !changed {
		return nil
	}

	return r.Status().Update(ctx, cluster)
}

// scheduleRun creates a BackupRun if the schedule is due and no run is in flight.
// It returns the next scheduled time.
func (r *BackupReconciler) scheduleRun(
	ctx context.Context,
	backup *ledgerv1alpha1.Backup,
	runs []ledgerv1alpha1.BackupRun,
	sched cron.Schedule,
	now time.Time,
) (time.Time, error) {
	logger := log.FromContext(ctx)

	if hasRunningRun(runs) {
		// Concurrency Forbid: defer scheduling until the in-flight run finishes.
		return sched.Next(now), nil
	}

	nextTime := nextRunTime(sched, backup.Status.LastRunCompletionTime)

	if now.Before(nextTime) {
		return nextTime, nil
	}

	if err := r.createRun(ctx, backup); err != nil {
		return time.Time{}, fmt.Errorf("creating BackupRun: %w", err)
	}
	logger.Info("scheduled backup run", "backup", backup.Name)

	return sched.Next(now), nil
}

// createRun creates a new BackupRun owned by the given Backup.
func (r *BackupReconciler) createRun(
	ctx context.Context,
	backup *ledgerv1alpha1.Backup,
) error {
	run := &ledgerv1alpha1.BackupRun{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:    backup.Namespace,
			GenerateName: backup.Name + "-run-",
			Labels: map[string]string{
				ledgerv1alpha1.LabelBackup: backup.Name,
			},
		},
		Spec: ledgerv1alpha1.BackupRunSpec{
			BackupRef: backup.Name,
		},
	}
	if err := controllerutil.SetControllerReference(backup, run, r.Scheme); err != nil {
		return fmt.Errorf("setting owner reference: %w", err)
	}

	return r.Create(ctx, run)
}

// refreshCompletionCursors preserves the latest observed terminal completion of
// all runs, including failures. Older retained runs must not rewind progress.
func (r *BackupReconciler) refreshCompletionCursors(backup *ledgerv1alpha1.Backup, runs []ledgerv1alpha1.BackupRun) {
	if latest := lastRunTime(runs); latest != nil && (backup.Status.LastRunCompletionTime == nil || latest.After(backup.Status.LastRunCompletionTime.Time)) {
		backup.Status.LastRunCompletionTime = latest.DeepCopy()
	}
}

// refreshStatusSummaries preserves the last successful result and reports the
// latest terminal outcome, even when older runs remain after history pruning.
func (r *BackupReconciler) refreshStatusSummaries(
	backup *ledgerv1alpha1.Backup,
	runs []ledgerv1alpha1.BackupRun,
) {
	latestSuccess := latestResultRun(runs)
	if latestSuccess != nil && (backup.Status.LastBackup == nil || backup.Status.LastBackup.Time == nil ||
		completionOrCreation(latestSuccess).After(backup.Status.LastBackup.Time.Time) ||
		(completionOrCreation(latestSuccess).Time.Equal(backup.Status.LastBackup.Time.Time) &&
			latestSuccess.Status.Result.CompletionUnixNano > backup.Status.LastBackup.CompletionUnixNano)) {
		backup.Status.LastBackup = latestSuccess.Status.Result.DeepCopy()
	}
	latestFailure := latestFailedRun(runs)
	var latestTerminal *ledgerv1alpha1.BackupRun
	if latestSuccess != nil {
		latestTerminal = latestSuccess
	}
	if latestFailure != nil && (latestTerminal == nil || !completionOrCreation(latestFailure).Time.Before(completionOrCreation(latestTerminal).Time)) {
		latestTerminal = latestFailure
	}
	if latestTerminal == nil {
		return
	}
	if cursor := backup.Status.LastRunCompletionTime; cursor != nil {
		completed := completionOrCreation(latestTerminal).Time
		if completed.Before(cursor.Time) {
			return
		}
		// CompletionTime can tie across runs. A recorded failure wins the tie
		// even after that run is pruned; otherwise a retained success would
		// incorrectly make the parent healthy again.
		if completed.Equal(cursor.Time) {
			previous := meta.FindStatusCondition(backup.Status.Conditions, "BackupHealthy")
			if previous != nil && (previous.Status == metav1.ConditionFalse ||
				latestTerminal.Status.Phase == ledgerv1alpha1.BackupRunPhaseSucceeded) {
				return
			}
		}
	}
	if latestTerminal.Status.Phase == ledgerv1alpha1.BackupRunPhaseSucceeded {
		meta.SetStatusCondition(&backup.Status.Conditions, metav1.Condition{
			Type:               "BackupHealthy",
			Status:             metav1.ConditionTrue,
			Reason:             "BackupSucceeded",
			ObservedGeneration: backup.Generation,
		})
	} else {
		meta.SetStatusCondition(&backup.Status.Conditions, metav1.Condition{
			Type:               "BackupHealthy",
			Status:             metav1.ConditionFalse,
			Reason:             "BackupFailed",
			Message:            latestTerminal.Status.Message,
			ObservedGeneration: backup.Generation,
		})
	}
}

// pruneRuns deletes runs in excess of the history limits, oldest first.
func (r *BackupReconciler) pruneRuns(
	ctx context.Context,
	backup *ledgerv1alpha1.Backup,
	runs []ledgerv1alpha1.BackupRun,
) error {
	logger := log.FromContext(ctx)
	successLimit := defaultSuccessfulRunsHistoryLimit
	if backup.Spec.SuccessfulRunsHistoryLimit != nil {
		successLimit = *backup.Spec.SuccessfulRunsHistoryLimit
	}
	failLimit := defaultFailedRunsHistoryLimit
	if backup.Spec.FailedRunsHistoryLimit != nil {
		failLimit = *backup.Spec.FailedRunsHistoryLimit
	}
	if successLimit < 0 || failLimit < 0 {
		return fmt.Errorf("backup history limits must be non-negative: successful=%d, failed=%d", successLimit, failLimit)
	}

	toDelete := excessRuns(runs, ledgerv1alpha1.BackupRunPhaseSucceeded, successLimit)
	toDelete = append(toDelete, excessRuns(runs, ledgerv1alpha1.BackupRunPhaseFailed, failLimit)...)
	for i := range toDelete {
		run := toDelete[i]
		if err := r.Delete(ctx, &run); err != nil && !kerrors.IsNotFound(err) {
			return fmt.Errorf("deleting run %s: %w", run.Name, err)
		}
		logger.V(1).Info("pruned old run", "name", run.Name)
	}

	return nil
}

func (r *BackupReconciler) listChildRuns(
	ctx context.Context,
	backup *ledgerv1alpha1.Backup,
) ([]ledgerv1alpha1.BackupRun, error) {
	return listBackupRuns(ctx, r.APIReader, client.ObjectKeyFromObject(backup))
}

func (r *BackupReconciler) setFailed(ctx context.Context, backup *ledgerv1alpha1.Backup, message string) (ctrl.Result, error) {
	backup.Status.Phase = ledgerv1alpha1.BackupPhaseFailed
	backup.Status.Message = message
	if err := r.Status().Update(ctx, backup); err != nil {
		return ctrl.Result{}, err
	}

	return ctrl.Result{}, nil
}

func (r *BackupReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&ledgerv1alpha1.Backup{}).
		Watches(&ledgerv1alpha1.BackupRun{}, handler.EnqueueRequestsFromMapFunc(r.runToBackup)).
		Named("backup").
		Complete(r)
}

// runToBackup also routes events from unowned manual runs. The map handler
// enqueues both references on updates defensively; admission prevents parent edits.
func (r *BackupReconciler) runToBackup(_ context.Context, obj client.Object) []ctrl.Request {
	run, ok := obj.(*ledgerv1alpha1.BackupRun)
	if !ok || run.Spec.BackupRef == "" {
		return nil
	}

	return []ctrl.Request{{NamespacedName: client.ObjectKey{Namespace: run.Namespace, Name: run.Spec.BackupRef}}}
}

// nextRunTime returns the next scheduled time after lastRun, or zero time if lastRun is nil (run immediately).
func nextRunTime(sched cron.Schedule, lastRun *metav1.Time) time.Time {
	if lastRun != nil {
		return sched.Next(lastRun.Time)
	}

	return time.Time{}
}

func minDuration(current, candidate time.Duration) time.Duration {
	if current == 0 || candidate < current {
		return candidate
	}

	return current
}

// hasRunningRun reports whether any run is currently Running or Pending.
// A Pending run also blocks scheduling (Forbid concurrency includes queued runs).
func hasRunningRun(runs []ledgerv1alpha1.BackupRun) bool {
	for i := range runs {
		switch runs[i].Status.Phase {
		case ledgerv1alpha1.BackupRunPhaseRunning, ledgerv1alpha1.BackupRunPhasePending, "":
			return true
		}
	}

	return false
}

// lastRunTime returns the CompletionTime of the most recent terminal run, or nil.
func lastRunTime(runs []ledgerv1alpha1.BackupRun) *metav1.Time {
	var latest *metav1.Time
	for i := range runs {
		if !runs[i].IsTerminal() {
			continue
		}
		t := runs[i].Status.CompletionTime
		if t == nil {
			continue
		}
		if latest == nil || t.After(latest.Time) {
			latest = t
		}
	}

	return latest
}

func latestResultRun(runs []ledgerv1alpha1.BackupRun) *ledgerv1alpha1.BackupRun {
	var latest *ledgerv1alpha1.BackupRun
	for i := range runs {
		if runs[i].Status.Phase != ledgerv1alpha1.BackupRunPhaseSucceeded || runs[i].Status.Result == nil {
			continue
		}
		if latest == nil || completionOrCreation(&runs[i]).After(completionOrCreation(latest).Time) ||
			(completionOrCreation(&runs[i]).Time.Equal(completionOrCreation(latest).Time) &&
				runs[i].Status.Result.CompletionUnixNano > latest.Status.Result.CompletionUnixNano) {
			latest = &runs[i]
		}
	}

	return latest
}

func latestFailedRun(runs []ledgerv1alpha1.BackupRun) *ledgerv1alpha1.BackupRun {
	return latestRunInPhase(runs, ledgerv1alpha1.BackupRunPhaseFailed)
}

func latestRunInPhase(runs []ledgerv1alpha1.BackupRun, phase ledgerv1alpha1.BackupRunPhase) *ledgerv1alpha1.BackupRun {
	var latest *ledgerv1alpha1.BackupRun
	for i := range runs {
		if runs[i].Status.Phase != phase {
			continue
		}
		if latest == nil || completionOrCreation(&runs[i]).After(completionOrCreation(latest).Time) {
			latest = &runs[i]
		}
	}

	return latest
}

func completionOrCreation(run *ledgerv1alpha1.BackupRun) metav1.Time {
	if run.Status.CompletionTime != nil {
		return *run.Status.CompletionTime
	}

	return run.CreationTimestamp
}

// excessRuns returns runs of the given phase beyond `limit`, oldest first.
func excessRuns(
	runs []ledgerv1alpha1.BackupRun,
	phase ledgerv1alpha1.BackupRunPhase,
	limit int32,
) []ledgerv1alpha1.BackupRun {
	keep := int(limit)
	var filtered []ledgerv1alpha1.BackupRun
	for i := range runs {
		if runs[i].Status.Phase == phase {
			filtered = append(filtered, runs[i])
		}
	}
	if len(filtered) <= keep {
		return nil
	}
	sort.Slice(filtered, func(i, j int) bool {
		return completionOrCreation(&filtered[i]).Time.Before(completionOrCreation(&filtered[j]).Time)
	})

	return filtered[:len(filtered)-keep]
}
