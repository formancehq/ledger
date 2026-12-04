package controller

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

// Each fixture owns its API state and supplies reconciliation time explicitly.
// A fresh reconciler must recover exclusively from the persisted objects.
type backupSchedulingFixture struct {
	client client.WithWatch
	scheme *runtime.Scheme
	key    types.NamespacedName
}

func newBackupSchedulingFixture(t *testing.T) *backupSchedulingFixture {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, ledgerv1alpha1.AddToScheme(scheme))
	zero := int32(0)
	backup := &ledgerv1alpha1.Backup{
		ObjectMeta: metav1.ObjectMeta{Name: "daily", Namespace: "test", UID: "backup-uid"},
		Spec: ledgerv1alpha1.BackupSpec{
			ClusterRef:                 "ledger",
			Schedule:                   "CRON_TZ=UTC 0 2 * * *",
			SuccessfulRunsHistoryLimit: &zero,
			FailedRunsHistoryLimit:     &zero,
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithIndex(&ledgerv1alpha1.BackupRun{}, backupRunParentField, backupRunParentIndex).
		WithStatusSubresource(&ledgerv1alpha1.Backup{}, &ledgerv1alpha1.BackupRun{}, &ledgerv1alpha1.Cluster{}).
		WithObjects(backup, &ledgerv1alpha1.Cluster{ObjectMeta: metav1.ObjectMeta{Name: "ledger", Namespace: "test"}}).Build()

	return &backupSchedulingFixture{client: c, scheme: scheme, key: client.ObjectKeyFromObject(backup)}
}

func (f *backupSchedulingFixture) reconcile(t *testing.T, now time.Time) {
	t.Helper()
	r := &BackupReconciler{Client: f.client, APIReader: f.client, Scheme: f.scheme}
	_, err := r.reconcile(context.Background(), ctrl.Request{NamespacedName: f.key}, now)
	require.NoError(t, err)
}

func (f *backupSchedulingFixture) runs(t *testing.T) []ledgerv1alpha1.BackupRun {
	t.Helper()
	var runs ledgerv1alpha1.BackupRunList
	require.NoError(t, f.client.List(context.Background(), &runs, client.InNamespace(f.key.Namespace)))

	return runs.Items
}

func (f *backupSchedulingFixture) backup(t *testing.T) *ledgerv1alpha1.Backup {
	t.Helper()
	var backup ledgerv1alpha1.Backup
	require.NoError(t, f.client.Get(context.Background(), f.key, &backup))

	return &backup
}

func (f *backupSchedulingFixture) complete(t *testing.T, run ledgerv1alpha1.BackupRun, phase ledgerv1alpha1.BackupRunPhase, at time.Time) {
	t.Helper()
	completion := metav1.NewTime(at)
	run.Status.Phase = phase
	run.Status.CompletionTime = &completion
	if phase == ledgerv1alpha1.BackupRunPhaseSucceeded {
		run.Status.Result = &ledgerv1alpha1.BackupResult{Time: &completion, FilesUploaded: 7}
	}
	require.NoError(t, f.client.Status().Update(context.Background(), &run))
}

func TestBackupScheduling_PruneReclaimsReservationBeforeRunReconcile(t *testing.T) {
	t.Parallel()
	f := newBackupSchedulingFixture(t)
	ctx := t.Context()
	now := time.Date(2026, 9, 10, 2, 0, 0, 0, time.UTC)
	f.reconcile(t, now)
	runs := f.runs(t)
	require.Len(t, runs, 1)
	run := runs[0]
	run.UID = "run-uid"
	require.NoError(t, f.client.Update(ctx, &run))
	cluster := &ledgerv1alpha1.Cluster{}
	key := types.NamespacedName{Name: "ledger", Namespace: f.key.Namespace}
	require.NoError(t, f.client.Get(ctx, key, cluster))
	cluster.Status.BackupReservations = map[string]string{run.Name: string(run.UID)}
	require.NoError(t, f.client.Status().Update(ctx, cluster))

	// The Backup controller observes the terminal run and prunes it before the
	// BackupRun controller gets a chance to release the reservation.
	f.complete(t, run, ledgerv1alpha1.BackupRunPhaseSucceeded, now.Add(time.Minute))
	f.reconcile(t, now.Add(2*time.Minute))
	require.Empty(t, f.runs(t))
	require.NoError(t, f.client.Get(ctx, key, cluster))
	require.Empty(t, cluster.Status.BackupReservations)
	cluster.Status.BackupReservations = map[string]string{"pruned-before-upgrade": "old-run-uid"}
	require.NoError(t, f.client.Status().Update(ctx, cluster))
	f.reconcile(t, now.Add(3*time.Minute))
	require.NoError(t, f.client.Get(ctx, key, cluster))
	require.Empty(t, cluster.Status.BackupReservations, "a previously orphaned reservation must also be reclaimed")

	replacement := &ledgerv1alpha1.BackupRun{
		ObjectMeta: metav1.ObjectMeta{Name: run.Name, Namespace: run.Namespace, UID: "replacement-uid"},
		Spec:       ledgerv1alpha1.BackupRunSpec{BackupRef: f.key.Name},
	}
	require.NoError(t, f.client.Create(ctx, replacement))
	cluster.Status.BackupReservations = map[string]string{run.Name: string(run.UID)}
	require.NoError(t, f.client.Status().Update(ctx, cluster))
	f.reconcile(t, now.Add(4*time.Minute))
	require.NoError(t, f.client.Get(ctx, key, cluster))
	require.Empty(t, cluster.Status.BackupReservations, "a replacement run must not keep the old UID's reservation")
	cluster.Status.BackupReservations = map[string]string{run.Name: string(replacement.UID)}
	require.NoError(t, f.client.Status().Update(ctx, cluster))
	f.reconcile(t, now.Add(5*time.Minute))
	require.NoError(t, f.client.Get(ctx, key, cluster))
	require.Equal(t, string(replacement.UID), cluster.Status.BackupReservations[run.Name], "an active replacement must keep its own reservation")
}

func TestBackupScheduling_ZeroRetentionRestart(t *testing.T) {
	t.Parallel()
	for _, phase := range []ledgerv1alpha1.BackupRunPhase{ledgerv1alpha1.BackupRunPhaseSucceeded, ledgerv1alpha1.BackupRunPhaseFailed} {
		t.Run(string(phase), func(t *testing.T) {
			t.Parallel()
			f := newBackupSchedulingFixture(t)
			now := time.Date(2026, 9, 10, 2, 0, 0, 0, time.UTC)
			for range 2 {
				f.reconcile(t, now)
				runs := f.runs(t)
				require.Len(t, runs, 1, "initial execution or due cron must create exactly one run")
				f.complete(t, runs[0], phase, now.Add(time.Minute))
				f.reconcile(t, now.Add(2*time.Minute))
				require.Empty(t, f.runs(t), "zero retention must prune the terminal run")
				backup := f.backup(t)
				next := now.Add(24 * time.Hour)
				require.NotNil(t, backup.Status.NextBackupTime)
				require.True(t, next.Equal(backup.Status.NextBackupTime.Time))
				if phase == ledgerv1alpha1.BackupRunPhaseSucceeded {
					require.NotNil(t, backup.Status.LastBackup)
					require.EqualValues(t, 7, backup.Status.LastBackup.FilesUploaded)
				} else {
					require.Nil(t, backup.Status.LastBackup, "failed-only runs must not fabricate a success summary")
				}
				f.reconcile(t, now.Add(3*time.Minute))
				require.Empty(t, f.runs(t), "restart after pruning must not recreate a run before the persisted deadline")
				f.reconcile(t, next.Add(-time.Second))
				require.Empty(t, f.runs(t))
				now = next
			}
		})
	}
}

func TestBackupScheduling_NegativeHistoryLimitPreservesRuns(t *testing.T) {
	t.Parallel()

	for _, phase := range []ledgerv1alpha1.BackupRunPhase{ledgerv1alpha1.BackupRunPhaseSucceeded, ledgerv1alpha1.BackupRunPhaseFailed} {
		t.Run(string(phase), func(t *testing.T) {
			t.Parallel()
			f := newBackupSchedulingFixture(t)
			now := time.Date(2026, 9, 10, 2, 0, 0, 0, time.UTC)
			f.reconcile(t, now)
			runs := f.runs(t)
			require.Len(t, runs, 1)
			f.complete(t, runs[0], phase, now.Add(time.Minute))
			backup := f.backup(t)
			if phase == ledgerv1alpha1.BackupRunPhaseSucceeded {
				backup.Spec.SuccessfulRunsHistoryLimit = new(int32(-1))
			} else {
				backup.Spec.FailedRunsHistoryLimit = new(int32(-1))
			}
			require.NoError(t, f.client.Update(t.Context(), backup))

			r := &BackupReconciler{Client: f.client, APIReader: f.client, Scheme: f.scheme}
			_, err := r.reconcile(t.Context(), ctrl.Request{NamespacedName: f.key}, now.Add(2*time.Minute))
			require.ErrorContains(t, err, "pruning runs: backup history limits must be non-negative")
			require.Len(t, f.runs(t), 1)
		})
	}
}

func TestBackupScheduling_PersistBeforePruning(t *testing.T) {
	t.Parallel()
	for _, operation := range []string{"status", "delete"} {
		t.Run(operation, func(t *testing.T) {
			t.Parallel()
			f := newBackupSchedulingFixture(t)
			now := time.Date(2026, 9, 10, 2, 0, 0, 0, time.UTC)
			f.reconcile(t, now)
			run := f.runs(t)[0]
			completion := now.Add(time.Minute)
			f.complete(t, run, ledgerv1alpha1.BackupRunPhaseSucceeded, completion)
			failure := errors.New("injected API failure")
			statusAttempts, deleteAttempts := 0, 0
			f.client = interceptor.NewClient(f.client, interceptor.Funcs{
				SubResourceUpdate: func(ctx context.Context, c client.Client, subResource string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
					if _, ok := obj.(*ledgerv1alpha1.Backup); ok && subResource == "status" {
						statusAttempts++
						if operation == "status" && statusAttempts == 1 {
							return failure
						}
					}

					return c.SubResource(subResource).Update(ctx, obj, opts...)
				},
				Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
					deleteAttempts++
					// Every delete must follow a durable status write, never just an in-memory update.
					backup := f.backup(t)
					require.NotNil(t, backup.Status.LastRunCompletionTime)
					require.True(t, completion.Equal(backup.Status.LastRunCompletionTime.Time))
					require.NotNil(t, backup.Status.LastBackup)
					if operation == "delete" && deleteAttempts == 1 {
						return failure
					}

					return c.Delete(ctx, obj, opts...)
				},
			})
			r := &BackupReconciler{Client: f.client, APIReader: f.client, Scheme: f.scheme}
			_, err := r.reconcile(context.Background(), ctrl.Request{NamespacedName: f.key}, now.Add(2*time.Minute))
			require.ErrorIs(t, err, failure)
			require.Len(t, f.runs(t), 1, "failed status/pruning attempt preserves the terminal child")
			if operation == "status" {
				require.Zero(t, deleteAttempts)
				require.Nil(t, f.backup(t).Status.LastRunCompletionTime)
				require.Nil(t, f.backup(t).Status.LastBackup)
			} else {
				require.Equal(t, 1, deleteAttempts)
				require.NotNil(t, f.backup(t).Status.LastRunCompletionTime)
			}
			f.reconcile(t, now.Add(3*time.Minute))
			require.Equal(t, 2, statusAttempts, "retry must persist status successfully")
			expectedDeletes := 1
			if operation == "delete" {
				expectedDeletes = 2
			}
			require.Equal(t, expectedDeletes, deleteAttempts)
			require.Empty(t, f.runs(t))
			f.reconcile(t, now.Add(4*time.Minute))
			require.Empty(t, f.runs(t), "restart after retry/pruning must retain scheduling progress")
		})
	}
}

func TestBackupScheduling_ActiveRunBlocksAfterRestart(t *testing.T) {
	t.Parallel()
	for _, phase := range []ledgerv1alpha1.BackupRunPhase{"", ledgerv1alpha1.BackupRunPhasePending, ledgerv1alpha1.BackupRunPhaseRunning} {
		t.Run(string(phase), func(t *testing.T) {
			t.Parallel()
			f := newBackupSchedulingFixture(t)
			now := time.Date(2026, 9, 10, 2, 0, 0, 0, time.UTC)
			f.reconcile(t, now)
			run := f.runs(t)[0]
			f.complete(t, run, ledgerv1alpha1.BackupRunPhaseSucceeded, now.Add(time.Minute))
			f.reconcile(t, now.Add(2*time.Minute))
			require.Empty(t, f.runs(t))
			f.reconcile(t, now.Add(24*time.Hour))
			runs := f.runs(t)
			require.Len(t, runs, 1)
			run = runs[0]
			run.Status.Phase = phase
			require.NoError(t, f.client.Status().Update(context.Background(), &run))
			// The completion cursor is overdue, but this active run still forbids another.
			f.reconcile(t, now.Add(48*time.Hour))
			runs = f.runs(t)
			require.Len(t, runs, 1)
			require.Equal(t, run.Name, runs[0].Name)
			require.True(t, now.Add(time.Minute).Equal(f.backup(t).Status.LastRunCompletionTime.Time))
		})
	}
}

func TestBackupScheduling_DisabledScheduleAndOlderHistory(t *testing.T) {
	t.Parallel()
	f := newBackupSchedulingFixture(t)
	now := time.Date(2026, 9, 10, 2, 0, 0, 0, time.UTC)
	f.reconcile(t, now)
	runs := f.runs(t)
	require.Len(t, runs, 1)
	// Keep an older successful child while pruning the latest failed child.
	older := runs[0].DeepCopy()
	older.Name = "older-success"
	older.ResourceVersion = ""
	require.NoError(t, f.client.Create(context.Background(), older))
	f.complete(t, *older, ledgerv1alpha1.BackupRunPhaseSucceeded, now.Add(-24*time.Hour))
	f.complete(t, runs[0], ledgerv1alpha1.BackupRunPhaseFailed, now.Add(time.Minute))
	backup := f.backup(t)
	one := int32(1)
	backup.Spec.SuccessfulRunsHistoryLimit = &one
	backup.Spec.Schedule = ""
	require.NoError(t, f.client.Update(context.Background(), backup))
	f.reconcile(t, now.Add(2*time.Minute))
	backup = f.backup(t)
	require.Nil(t, backup.Status.NextBackupTime)
	require.True(t, now.Add(time.Minute).Equal(backup.Status.LastRunCompletionTime.Time))
	require.Len(t, f.runs(t), 1)
	// Changing/enabling the schedule uses the completion cursor, not a stored next deadline.
	backup.Spec.Schedule = "CRON_TZ=UTC 0 4 * * *"
	require.NoError(t, f.client.Update(context.Background(), backup))
	f.reconcile(t, now.Add(3*time.Minute))
	require.Len(t, f.runs(t), 1, "older retained success must not rewind the failure cursor")
	backup = f.backup(t)
	require.True(t, now.Add(2*time.Hour).Equal(backup.Status.NextBackupTime.Time))
	require.True(t, now.Add(time.Minute).Equal(backup.Status.LastRunCompletionTime.Time))
	f.reconcile(t, now.Add(2*time.Hour))
	require.Len(t, f.runs(t), 2, "new cron deadline must create a run alongside retained history")
}

func TestBackupScheduling_StaleParentCacheAfterPruning(t *testing.T) {
	t.Parallel()
	for _, phase := range []ledgerv1alpha1.BackupRunPhase{ledgerv1alpha1.BackupRunPhaseSucceeded, ledgerv1alpha1.BackupRunPhaseFailed} {
		t.Run(string(phase), func(t *testing.T) {
			t.Parallel()
			f := newBackupSchedulingFixture(t)
			now := time.Date(2026, 9, 10, 2, 0, 0, 0, time.UTC)
			f.reconcile(t, now)
			staleBackup := f.backup(t)
			f.complete(t, f.runs(t)[0], phase, now.Add(time.Minute))
			f.reconcile(t, now.Add(2*time.Minute))
			require.Empty(t, f.runs(t))
			// Child deletion has reached its informer, but the Backup informer still
			// exposes the object from before the completion cursor was persisted.
			staleClient := interceptor.NewClient(f.client, interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if backup, ok := obj.(*ledgerv1alpha1.Backup); ok {
						*backup = *staleBackup.DeepCopy()

						return nil
					}

					return c.Get(ctx, key, obj, opts...)
				},
			})
			r := &BackupReconciler{Client: staleClient, APIReader: f.client, Scheme: f.scheme}
			_, err := r.reconcile(context.Background(), ctrl.Request{NamespacedName: f.key}, now.Add(3*time.Minute))
			require.Empty(t, f.runs(t), "a stale parent cache must not create a run before discovering the status conflict")
			require.NoError(t, err)
		})
	}
}

func TestBackupScheduling_APIReadFailureDoesNotSchedule(t *testing.T) {
	t.Parallel()
	f := newBackupSchedulingFixture(t)
	failure := errors.New("injected uncached read failure")
	attempts := 0
	reader := interceptor.NewClient(f.client, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			attempts++
			if attempts == 1 {
				return failure
			}

			return c.Get(ctx, key, obj, opts...)
		},
	})
	r := &BackupReconciler{Client: f.client, APIReader: reader, Scheme: f.scheme}
	now := time.Date(2026, 9, 10, 2, 0, 0, 0, time.UTC)
	_, err := r.reconcile(context.Background(), ctrl.Request{NamespacedName: f.key}, now)
	require.ErrorIs(t, err, failure)
	require.Empty(t, f.runs(t), "must not fall back to cached state on an API read failure")
	_, err = r.reconcile(context.Background(), ctrl.Request{NamespacedName: f.key}, now)
	require.NoError(t, err)
	require.Equal(t, 3, attempts, "the scheduler re-reads the Cluster directly before creating a run")
	require.Len(t, f.runs(t), 1)
}

func TestBackupScheduling_ManualRunAdvancesCursor(t *testing.T) {
	t.Parallel()
	for _, phase := range []ledgerv1alpha1.BackupRunPhase{ledgerv1alpha1.BackupRunPhaseSucceeded, ledgerv1alpha1.BackupRunPhaseFailed} {
		t.Run(string(phase), func(t *testing.T) {
			t.Parallel()
			f := newBackupSchedulingFixture(t)
			now := time.Date(2026, 9, 10, 3, 0, 0, 0, time.UTC)
			// Match kubectl-ledger backup trigger: the parent label and BackupRef
			// associate the run; a scheduler-created owner reference is not required.
			manual := &ledgerv1alpha1.BackupRun{
				ObjectMeta: metav1.ObjectMeta{Name: "manual-full", Namespace: f.key.Namespace, Labels: map[string]string{
					ledgerv1alpha1.LabelBackup: f.key.Name,
				}},
				Spec: ledgerv1alpha1.BackupRunSpec{BackupRef: f.key.Name},
			}
			require.NoError(t, f.client.Create(context.Background(), manual))
			f.complete(t, *manual, phase, now)
			f.reconcile(t, now.Add(time.Minute))
			require.Empty(t, f.runs(t), "manual terminal run is pruned without scheduling another run")
			backup := f.backup(t)
			require.NotNil(t, backup.Status.LastRunCompletionTime)
			require.True(t, now.Equal(backup.Status.LastRunCompletionTime.Time))
			next := time.Date(2026, 9, 11, 2, 0, 0, 0, time.UTC)
			require.True(t, next.Equal(backup.Status.NextBackupTime.Time))
			f.reconcile(t, next.Add(-time.Second))
			require.Empty(t, f.runs(t), "manual completion survives pruning and restart")
			f.reconcile(t, next)
			require.Len(t, f.runs(t), 1, "next scheduled execution remains due at the cron deadline")
		})
	}
}

func TestBackupScheduling_ManualAssociationUsesSpec(t *testing.T) {
	t.Parallel()
	for _, label := range []string{"", "another-backup"} {
		t.Run("label="+label, func(t *testing.T) {
			t.Parallel()
			f := newBackupSchedulingFixture(t)
			now := time.Date(2026, 9, 10, 3, 0, 0, 0, time.UTC)
			backup := f.backup(t)
			backup.Spec.Schedule = "CRON_TZ=UTC 0 4 * * *"
			require.NoError(t, f.client.Update(t.Context(), backup))
			manual := &ledgerv1alpha1.BackupRun{
				ObjectMeta: metav1.ObjectMeta{Name: "manual", Namespace: f.key.Namespace},
				Spec:       ledgerv1alpha1.BackupRunSpec{BackupRef: f.key.Name},
			}
			if label != "" {
				manual.Labels = map[string]string{ledgerv1alpha1.LabelBackup: label}
			}
			require.NoError(t, f.client.Create(t.Context(), manual))
			f.complete(t, *manual, ledgerv1alpha1.BackupRunPhaseSucceeded, now)
			f.reconcile(t, now)
			backup = f.backup(t)
			require.NotNil(t, backup.Status.LastBackup, "manual full result must update the backup summary")
			require.EqualValues(t, 7, backup.Status.LastBackup.FilesUploaded)
			require.NotNil(t, backup.Status.LastRunCompletionTime)
			require.True(t, now.Equal(backup.Status.LastRunCompletionTime.Time))
			require.NotNil(t, backup.Status.NextBackupTime)
			var retained ledgerv1alpha1.BackupRun
			err := f.client.Get(t.Context(), client.ObjectKeyFromObject(manual), &retained)
			require.True(t, apierrors.IsNotFound(err), "zero retention must prune the accounted manual run: %v", err)
		})
	}
}

func TestBackupScheduling_AssociationIgnoresOtherParentsAndNamespaces(t *testing.T) {
	t.Parallel()
	for _, different := range []string{"parent", "namespace"} {
		t.Run(different, func(t *testing.T) {
			t.Parallel()
			f := newBackupSchedulingFixture(t)
			now := time.Date(2026, 9, 10, 3, 0, 0, 0, time.UTC)
			unrelated := &ledgerv1alpha1.BackupRun{
				ObjectMeta: metav1.ObjectMeta{
					Name: "unrelated", Namespace: f.key.Namespace,
					Labels: map[string]string{ledgerv1alpha1.LabelBackup: f.key.Name},
				},
				Spec: ledgerv1alpha1.BackupRunSpec{BackupRef: f.key.Name},
			}
			if different == "parent" {
				unrelated.Spec.BackupRef = "another-backup"
			} else {
				unrelated.Namespace = "another-namespace"
			}
			require.NoError(t, f.client.Create(t.Context(), unrelated))
			f.complete(t, *unrelated, ledgerv1alpha1.BackupRunPhaseSucceeded, now)
			f.reconcile(t, now)
			backup := f.backup(t)
			require.Nil(t, backup.Status.LastBackup, "unrelated result must not transfer through a label")
			require.Nil(t, backup.Status.LastRunCompletionTime)
			require.NoError(t, f.client.Get(t.Context(), client.ObjectKeyFromObject(unrelated), unrelated), "unrelated run must not be pruned")
			var runs ledgerv1alpha1.BackupRunList
			require.NoError(t, f.client.List(t.Context(), &runs))
			require.Len(t, runs.Items, 2, "parent must schedule its own first run")
		})
	}
}

func TestBackupScheduling_StaleChildCacheDoesNotRewindSummaries(t *testing.T) {
	t.Parallel()
	f := newBackupSchedulingFixture(t)
	now := time.Date(2026, 9, 10, 2, 0, 0, 0, time.UTC)
	older := metav1.NewTime(now.Add(-24 * time.Hour))
	latest := metav1.NewTime(now)
	backup := f.backup(t)
	backup.Spec.Schedule = ""
	require.NoError(t, f.client.Update(context.Background(), backup))
	backup.Status.LastBackup = &ledgerv1alpha1.BackupResult{Time: &latest, FilesUploaded: 7}
	require.NoError(t, f.client.Status().Update(context.Background(), backup))
	stale := ledgerv1alpha1.BackupRun{
		ObjectMeta: metav1.ObjectMeta{Name: "already-pruned", Namespace: f.key.Namespace},
		Spec:       ledgerv1alpha1.BackupRunSpec{BackupRef: f.key.Name},
		Status: ledgerv1alpha1.BackupRunStatus{Phase: ledgerv1alpha1.BackupRunPhaseSucceeded, CompletionTime: &older,
			Result: &ledgerv1alpha1.BackupResult{Time: &older, FilesUploaded: 1}},
	}
	cached := interceptor.NewClient(f.client, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if runs, ok := list.(*ledgerv1alpha1.BackupRunList); ok {
				runs.Items = []ledgerv1alpha1.BackupRun{stale}

				return nil
			}

			return c.List(ctx, list, opts...)
		},
	})
	r := &BackupReconciler{Client: cached, APIReader: f.client, Scheme: f.scheme}
	_, err := r.reconcile(context.Background(), ctrl.Request{NamespacedName: f.key}, now.Add(time.Minute))
	require.NoError(t, err)
	persisted := f.backup(t)
	require.True(t, latest.Equal(persisted.Status.LastBackup.Time), "checkpoint summary must retain its latest timestamp")
	require.Equal(t, int64(7), int64(persisted.Status.LastBackup.FilesUploaded))
}
