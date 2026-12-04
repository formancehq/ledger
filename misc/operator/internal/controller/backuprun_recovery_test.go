package controller

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

func backupRunRecoveryFixture(t *testing.T) (client.WithWatch, *ledgerv1alpha1.BackupRun) {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, ledgerv1alpha1.AddToScheme(scheme))
	run := &ledgerv1alpha1.BackupRun{
		ObjectMeta: metav1.ObjectMeta{Name: "run", Namespace: "test", UID: "run-uid", Labels: map[string]string{ledgerv1alpha1.LabelBackup: "backup"}},
		Spec:       ledgerv1alpha1.BackupRunSpec{BackupRef: "backup"},
	}
	backup := &ledgerv1alpha1.Backup{
		ObjectMeta: metav1.ObjectMeta{Name: "backup", Namespace: run.Namespace},
		Spec:       ledgerv1alpha1.BackupSpec{ClusterRef: "cluster", Destination: ledgerv1alpha1.BackupDestination{Driver: "s3", S3: &ledgerv1alpha1.S3Config{Bucket: "bucket"}}},
	}
	cluster := &ledgerv1alpha1.Cluster{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster", Namespace: run.Namespace, UID: "cluster-uid"},
		Spec: ledgerv1alpha1.ClusterSpec{Image: ledgerv1alpha1.ImageSpec{
			Repository: "ghcr.io/formancehq/ledger", Tag: "v3.0.0-rc.3",
		}},
	}

	return fake.NewClientBuilder().WithScheme(scheme).
		WithIndex(&ledgerv1alpha1.BackupRun{}, backupRunParentField, backupRunParentIndex).WithStatusSubresource(run, &batchv1.Job{}, &ledgerv1alpha1.Backup{}, &ledgerv1alpha1.Cluster{}).WithObjects(run, backup, cluster, backupTLSWorkload(cluster, tlsModeDisabled), backupClusterService(cluster)).Build(), run
}

func TestBackupRunUsesOwnedWorkloadImage(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		desiredTag string
	}{
		{name: "omitted Cluster tag"},
		{name: "new tag pending rollout", desiredTag: "v3.0.0-rc.4"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			c, run := backupRunRecoveryFixture(t)
			cluster := &ledgerv1alpha1.Cluster{}
			key := client.ObjectKey{Name: "cluster", Namespace: run.Namespace}
			require.NoError(t, c.Get(ctx, key, cluster))
			cluster.Spec.Image.Tag = tc.desiredTag
			require.NoError(t, c.Update(ctx, cluster))

			r := &BackupRunReconciler{Client: c, APIReader: c, Scheme: c.Scheme()}
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(run)})
			require.NoError(t, err)

			job := &batchv1.Job{}
			require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: run.Namespace, Name: backupJobName(run)}, job))
			require.Equal(t, "ghcr.io/formancehq/ledger:v3.0.0-rc.3", job.Spec.Template.Spec.Containers[0].Image)
		})
	}
}

func TestBackupRunCommittedCreateLostResponse(t *testing.T) {
	t.Parallel()
	for _, dependency := range []string{"none", "Backup", "Cluster"} {
		t.Run(dependency, func(t *testing.T) {
			t.Parallel()
			testBackupRunCommittedCreateLostResponse(t, dependency)
		})
	}
}

func testBackupRunCommittedCreateLostResponse(t *testing.T, dependency string) {
	t.Helper()
	ctx := t.Context()
	c, run := backupRunRecoveryFixture(t)
	creates, failedWrites := 0, 0
	dependencyFailures := 0
	wrapped := interceptor.NewClient(c, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			_, isBackup := obj.(*ledgerv1alpha1.Backup)
			_, isCluster := obj.(*ledgerv1alpha1.Cluster)
			if creates == 1 && dependencyFailures == 0 && ((dependency == "Backup" && isBackup) || (dependency == "Cluster" && isCluster)) {
				dependencyFailures++

				return context.DeadlineExceeded
			}

			return c.Get(ctx, key, obj, opts...)
		},
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if _, ok := obj.(*batchv1.Job); !ok {
				return c.Create(ctx, obj, opts...)
			}
			creates++
			if err := c.Create(ctx, obj, opts...); err != nil {
				return err
			}
			if creates == 1 {
				return context.DeadlineExceeded
			}

			return nil
		},
		SubResourceUpdate: func(ctx context.Context, c client.Client, name string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			err := c.SubResource(name).Update(ctx, obj, opts...)
			if r, ok := obj.(*ledgerv1alpha1.BackupRun); ok && r.Status.Phase == ledgerv1alpha1.BackupRunPhaseFailed && err == nil {
				failedWrites++
			}

			return err
		},
	})
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(run)}
	r := &BackupRunReconciler{Client: wrapped, APIReader: wrapped, Scheme: c.Scheme()}
	_, err := r.Reconcile(ctx, req)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NoError(t, c.Get(ctx, req.NamespacedName, run))
	require.Zero(t, failedWrites)
	require.Equal(t, ledgerv1alpha1.BackupRunPhaseRunning, run.Status.Phase)
	require.Nil(t, run.Status.CompletionTime)
	if dependency != "none" {
		_, err = r.Reconcile(ctx, req)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, 1, dependencyFailures)
		require.NoError(t, c.Get(ctx, req.NamespacedName, run))
		require.Equal(t, ledgerv1alpha1.BackupRunPhaseRunning, run.Status.Phase)
		require.Nil(t, run.Status.CompletionTime)
		require.Zero(t, failedWrites)
	}
	job := &batchv1.Job{}
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: run.Namespace, Name: backupJobName(run)}, job))
	require.True(t, metav1.IsControlledBy(job, run))
	job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
	require.NoError(t, c.Status().Update(ctx, job))
	pods := k8sfake.NewClientset(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "result", Namespace: run.Namespace, Labels: map[string]string{"batch.kubernetes.io/job-name": job.Name}},
		Status:     corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: backupJobContainerName, State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Message: `{"filesUploaded":7,"totalFiles":7,"lastAppliedIndex":42}`}}}}},
	})
	r = &BackupRunReconciler{Client: wrapped, APIReader: wrapped, Scheme: c.Scheme(), Clientset: pods}
	_, err = r.Reconcile(ctx, req)
	require.NoError(t, err)
	require.NoError(t, c.Get(ctx, req.NamespacedName, run))
	require.Equal(t, ledgerv1alpha1.BackupRunPhaseSucceeded, run.Status.Phase)
	require.NotNil(t, run.Status.CompletionTime)
	require.NotNil(t, run.Status.Result)
	require.EqualValues(t, 7, run.Status.Result.FilesUploaded)
	require.EqualValues(t, 42, run.Status.Result.LastAppliedIndex)
	var jobs batchv1.JobList
	require.NoError(t, c.List(ctx, &jobs))
	require.Len(t, jobs.Items, 1)
	require.Equal(t, 1, creates)
}

func TestBackupRunCreateFailureClassification(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name     string
		err      error
		terminal bool
	}{
		{"timeout", context.DeadlineExceeded, false},
		{"lost connection", io.EOF, false},
		{"server timeout", apierrors.NewServerTimeout(schema.GroupResource{Group: "batch", Resource: "jobs"}, "create", 1), false},
		{"quota or RBAC", apierrors.NewForbidden(schema.GroupResource{Group: "batch", Resource: "jobs"}, "run", errors.New("temporarily denied")), false},
		{"invalid", apierrors.NewInvalid(schema.GroupKind{Group: "batch", Kind: "Job"}, "run", field.ErrorList{field.Invalid(field.NewPath("spec"), "bad", "invalid spec")}), true},
		{"bad request", apierrors.NewBadRequest("invalid request"), true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			c, run := backupRunRecoveryFixture(t)
			attempts := 0
			wrapped := interceptor.NewClient(c, interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				attempts++
				if attempts == 1 {
					return tt.err
				}

				return c.Create(ctx, obj, opts...)
			}})
			r := &BackupRunReconciler{Client: wrapped, APIReader: wrapped, Scheme: c.Scheme()}
			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(run)}
			_, err := r.Reconcile(ctx, req)
			if tt.terminal {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tt.err)
			}
			require.NoError(t, c.Get(ctx, req.NamespacedName, run))
			require.Equal(t, tt.terminal, run.IsTerminal())
			var jobs batchv1.JobList
			require.NoError(t, c.List(ctx, &jobs))
			require.Empty(t, jobs.Items)
			_, err = r.Reconcile(ctx, req)
			require.NoError(t, err)
			require.NoError(t, c.List(ctx, &jobs))
			if tt.terminal {
				require.Equal(t, ledgerv1alpha1.BackupRunPhaseFailed, run.Status.Phase)
				require.NotNil(t, run.Status.CompletionTime)
				require.Equal(t, 1, attempts)
				require.Empty(t, jobs.Items)
			} else {
				require.Equal(t, 2, attempts)
				require.Len(t, jobs.Items, 1)
				require.True(t, metav1.IsControlledBy(&jobs.Items[0], run))
				require.NoError(t, c.Get(ctx, req.NamespacedName, run))
				require.Equal(t, ledgerv1alpha1.BackupRunPhaseRunning, run.Status.Phase)
			}
		})
	}
}

func TestBackupRunReservationMustPersistBeforeCreate(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, run := backupRunRecoveryFixture(t)
	attempts := 0
	wrapped := interceptor.NewClient(c, interceptor.Funcs{SubResourceUpdate: func(ctx context.Context, c client.Client, name string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
		attempts++
		if attempts == 1 {
			return context.DeadlineExceeded
		}

		return c.SubResource(name).Update(ctx, obj, opts...)
	}})
	r := &BackupRunReconciler{Client: wrapped, APIReader: wrapped, Scheme: c.Scheme()}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(run)}
	_, err := r.Reconcile(ctx, req)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	var jobs batchv1.JobList
	require.NoError(t, c.List(ctx, &jobs))
	require.Empty(t, jobs.Items)
	_, err = r.Reconcile(ctx, req)
	require.NoError(t, err)
	require.Equal(t, 3, attempts, "Cluster admission and BackupRun execution both persist before Job creation")
	require.NoError(t, c.List(ctx, &jobs))
	require.Len(t, jobs.Items, 1)
}

func TestBackupRunReservationRechecksConcurrentClusterUpdate(t *testing.T) {
	t.Parallel()
	for _, disabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("disabled=%t", disabled), func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			c, run := backupRunRecoveryFixture(t)
			updates := 0
			wrapped := interceptor.NewClient(c, interceptor.Funcs{SubResourceUpdate: func(ctx context.Context, inner client.Client, name string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if _, ok := obj.(*ledgerv1alpha1.Cluster); ok {
					updates++
					if updates == 1 {
						latest := &ledgerv1alpha1.Cluster{}
						require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(obj), latest))
						if disabled {
							latest.Spec.Disabled = true
							require.NoError(t, c.Update(ctx, latest))
						} else {
							latest.Status.Phase = "concurrent Cluster update"
							require.NoError(t, c.Status().Update(ctx, latest))
						}
					}
				}

				return inner.SubResource(name).Update(ctx, obj, opts...)
			}})
			r := &BackupRunReconciler{Client: wrapped, APIReader: wrapped}
			admitted, err := r.reserveClusterBackup(ctx, "cluster", run)
			require.NoError(t, err)
			require.Equal(t, !disabled, admitted)
			latest := &ledgerv1alpha1.Cluster{}
			require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: run.Namespace, Name: "cluster"}, latest))
			require.Equal(t, disabled, latest.Spec.Disabled)
			if disabled {
				require.Empty(t, latest.Status.BackupReservations)
				require.Equal(t, 1, updates)
			} else {
				require.Equal(t, string(run.UID), latest.Status.BackupReservations[run.Name])
				require.Equal(t, "concurrent Cluster update", latest.Status.Phase)
				require.Equal(t, 2, updates)
			}
		})
	}
}

func TestBackupRunRejectsForeignJob(t *testing.T) {
	t.Parallel()
	for _, owner := range []string{"", "previous-run-uid"} {
		t.Run("owner="+owner, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			c, run := backupRunRecoveryFixture(t)
			job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: backupJobName(run), Namespace: run.Namespace}}
			if owner != "" {
				other := run.DeepCopy()
				other.UID = types.UID(owner)
				job.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(other, ledgerv1alpha1.GroupVersion.WithKind("BackupRun"))}
			}
			job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
			require.NoError(t, c.Create(ctx, job))
			r := &BackupRunReconciler{Client: c, APIReader: c, Scheme: c.Scheme()}
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(run)})
			require.ErrorContains(t, err, "is not controlled by BackupRun")
			require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(run), run))
			require.False(t, run.IsTerminal())
			require.Contains(t, run.Status.Message, "is not controlled by BackupRun")
			require.Nil(t, run.Status.Result)
			var jobs batchv1.JobList
			require.NoError(t, c.List(ctx, &jobs))
			require.Len(t, jobs.Items, 1)
			require.Equal(t, job.OwnerReferences, jobs.Items[0].OwnerReferences)
			// Repeating the same error must not continuously update status.
			version := run.ResourceVersion
			_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(run)})
			require.ErrorContains(t, err, "is not controlled by BackupRun")
			require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(run), run))
			require.Equal(t, version, run.ResourceVersion)

			// An operator clears the conflict; reconciliation creates our Job
			// and removes the stale diagnostic while retaining the reservation.
			require.NoError(t, c.Delete(ctx, job))
			_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(run)})
			require.NoError(t, err)
			require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(run), run))
			require.Empty(t, run.Status.Message)
			require.Equal(t, ledgerv1alpha1.BackupRunPhaseRunning, run.Status.Phase)
			require.Nil(t, run.Status.Result)
			require.NoError(t, c.List(ctx, &jobs))
			require.Len(t, jobs.Items, 1)
			require.True(t, metav1.IsControlledBy(&jobs.Items[0], run))
		})
	}
}

func TestBackupRunCommittedCreateCacheLag(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, run := backupRunRecoveryFixture(t)
	creates, commits, jobReads := 0, 0, 0
	wrapped := interceptor.NewClient(c, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*batchv1.Job); ok {
				jobReads++
				if jobReads == 2 {
					return apierrors.NewNotFound(schema.GroupResource{Group: "batch", Resource: "jobs"}, key.Name)
				}
			}

			return c.Get(ctx, key, obj, opts...)
		},
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if _, ok := obj.(*batchv1.Job); !ok {
				return c.Create(ctx, obj, opts...)
			}
			creates++
			if err := c.Create(ctx, obj, opts...); err != nil {
				return err
			}
			commits++
			if creates == 1 {
				return context.DeadlineExceeded
			}

			return nil
		},
	})
	r := &BackupRunReconciler{Client: wrapped, APIReader: wrapped, Scheme: c.Scheme()}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(run)}
	_, err := r.Reconcile(ctx, req)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	sibling := run.DeepCopy()
	sibling.Name, sibling.UID = "sibling", "sibling-uid"
	sibling.ResourceVersion = ""
	require.NoError(t, c.Create(ctx, sibling))
	result, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(sibling)})
	require.NoError(t, err)
	require.Equal(t, concurrencyRequeue, result.RequeueAfter)
	require.Equal(t, 1, creates)
	_, err = r.Reconcile(ctx, req)
	require.True(t, apierrors.IsAlreadyExists(err), "stale NotFound must encounter the committed deterministic Job: %v", err)
	_, err = r.Reconcile(ctx, req)
	require.NoError(t, err)
	require.NoError(t, c.Get(ctx, req.NamespacedName, run))
	require.Equal(t, ledgerv1alpha1.BackupRunPhaseRunning, run.Status.Phase)
	require.Equal(t, 2, creates)
	require.Equal(t, 1, commits)
	var jobs batchv1.JobList
	require.NoError(t, c.List(ctx, &jobs))
	require.Len(t, jobs.Items, 1)
	require.True(t, metav1.IsControlledBy(&jobs.Items[0], run))
}

func TestBackupRunProvisioningMessageWriteRetry(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, run := backupRunRecoveryFixture(t)
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: backupJobName(run), Namespace: run.Namespace}}
	require.NoError(t, c.Create(ctx, job))
	writes := 0
	wrapped := interceptor.NewClient(c, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, name string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if r, ok := obj.(*ledgerv1alpha1.BackupRun); ok && r.Status.Message != "" {
				writes++
				if writes == 1 {
					return io.ErrUnexpectedEOF
				}
			}

			return c.SubResource(name).Update(ctx, obj, opts...)
		},
	})
	r := &BackupRunReconciler{Client: wrapped, APIReader: wrapped, Scheme: c.Scheme()}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(run)}
	_, err := r.Reconcile(ctx, req)
	require.ErrorContains(t, err, "is not controlled by BackupRun")
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.NoError(t, c.Get(ctx, req.NamespacedName, run))
	require.Equal(t, ledgerv1alpha1.BackupRunPhaseRunning, run.Status.Phase)
	require.Empty(t, run.Status.Message)
	_, err = r.Reconcile(ctx, req)
	require.ErrorContains(t, err, "is not controlled by BackupRun")
	require.NoError(t, c.Get(ctx, req.NamespacedName, run))
	require.Contains(t, run.Status.Message, "is not controlled by BackupRun")
	require.Equal(t, 2, writes)
	require.False(t, run.IsTerminal())
	var jobs batchv1.JobList
	require.NoError(t, c.List(ctx, &jobs))
	require.Len(t, jobs.Items, 1)
	require.Empty(t, jobs.Items[0].OwnerReferences)
}
