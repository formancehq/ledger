package controller

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

func TestBackupServerAddr(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		ls   *ledgerv1alpha1.Cluster
		want string
	}{
		{
			name: "default port",
			ls: &ledgerv1alpha1.Cluster{
				ObjectMeta: metav1.ObjectMeta{Name: "ledger", Namespace: "ledger-v3"},
			},
			want: "ledger-ledger.ledger-v3.svc.cluster.local:8888",
		},
		{
			name: "custom port",
			ls: &ledgerv1alpha1.Cluster{
				ObjectMeta: metav1.ObjectMeta{Name: "lgr", Namespace: "ns"},
				Spec:       ledgerv1alpha1.ClusterSpec{GrpcPort: 9999},
			},
			want: "ledger-lgr.ns.svc.cluster.local:9999",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tt.want, backupServerAddr(tt.ls))
		})
	}
}

func TestBuildBackupJobAzureCredentials(t *testing.T) {
	t.Parallel()
	cluster := &ledgerv1alpha1.Cluster{ObjectMeta: metav1.ObjectMeta{Name: "ledger", Namespace: "test"},
		Spec: ledgerv1alpha1.ClusterSpec{Image: ledgerv1alpha1.ImageSpec{Repository: "ledger", Tag: "test"}}}
	backup := &ledgerv1alpha1.Backup{ObjectMeta: metav1.ObjectMeta{Name: "backup", Namespace: "test"},
		Spec: ledgerv1alpha1.BackupSpec{ClusterRef: "ledger", Destination: ledgerv1alpha1.BackupDestination{
			Driver: "azure", Azure: &ledgerv1alpha1.AzureBackupConfig{AccountName: "account", Container: "container", Endpoint: "http://azurite/account"},
			AzureAccountKeyFrom: &ledgerv1alpha1.SecretKeyRef{Name: "azure-key", Key: "key"},
		}}}
	run := &ledgerv1alpha1.BackupRun{ObjectMeta: metav1.ObjectMeta{Name: "run", Namespace: "test"}}
	job, err := buildBackupJob(run, backup, cluster, tlsModeDisabled, "ledger:test")
	require.NoError(t, err)
	container := job.Spec.Template.Spec.Containers[0]
	require.Contains(t, container.Command[2], "'--driver' 'azure'")
	require.Contains(t, container.Command[2], "'--sync'")
	require.Contains(t, container.Command[2], "'--azure-account-name' 'account'")
	require.Contains(t, container.Command[2], "'--azure-container' 'container'")
	require.Contains(t, container.Command[2], "'--azure-endpoint' 'http://azurite/account'")
	require.NotContains(t, container.Command[2], "--azure-account-key")
	require.Contains(t, container.Env, secretKeyEnv("LEDGERCTL_AZURE_ACCOUNT_KEY", "azure-key", "key"))
	backupCopy := backup.DeepCopy()
	backupCopy.Spec.Destination.Azure.AccountName = "changed"
	backupCopy.Spec.Destination.AzureAccountKeyFrom.Key = "changed"
	require.Equal(t, "account", backup.Spec.Destination.Azure.AccountName)
	require.Equal(t, "key", backup.Spec.Destination.AzureAccountKeyFrom.Key)
}

func TestBuildBackupJob_CheckpointWithTLS(t *testing.T) {
	t.Parallel()
	enabled := true

	ls := &ledgerv1alpha1.Cluster{
		ObjectMeta: metav1.ObjectMeta{Name: "ledger", Namespace: "ledger-v3"},
		Spec: ledgerv1alpha1.ClusterSpec{
			Image: ledgerv1alpha1.ImageSpec{Repository: "ghcr.io/formancehq/ledger", Tag: "v0.0.8"},
			TLS:   &ledgerv1alpha1.TLSConfig{Enabled: true, SecretName: "ledger-tls", CASecretKey: "ca.crt"},
			Auth:  &ledgerv1alpha1.AuthorizationConfig{Enabled: &enabled},
		},
	}
	backup := &ledgerv1alpha1.Backup{
		ObjectMeta: metav1.ObjectMeta{Name: "blockchains", Namespace: "ledger-v3"},
		Spec: ledgerv1alpha1.BackupSpec{
			ClusterRef: "ledger",
			Destination: ledgerv1alpha1.BackupDestination{
				Driver: "s3",
				S3:     &ledgerv1alpha1.S3Config{Bucket: "my-bucket", Region: "eu-west-1"},
			},
		},
	}
	run := &ledgerv1alpha1.BackupRun{
		ObjectMeta: metav1.ObjectMeta{Name: "blockchains-manual-abc", Namespace: "ledger-v3"},
		Spec:       ledgerv1alpha1.BackupRunSpec{BackupRef: "blockchains"},
	}

	job, err := buildBackupJob(run, backup, ls, tlsModeRequired, "ghcr.io/formancehq/ledger:v0.0.8")
	require.NoError(t, err)

	require.Equal(t, "ledger-blockchains-manual-abc", job.Name)
	require.Equal(t, "ledger-v3", job.Namespace)
	require.Equal(t, "blockchains", job.Labels[ledgerv1alpha1.LabelBackup])
	require.Equal(t, "blockchains-manual-abc", job.Labels[backupJobLabelRun])

	require.NotNil(t, job.Spec.BackoffLimit)
	require.Equal(t, int32(0), *job.Spec.BackoffLimit)
	require.Equal(t, corev1.RestartPolicyNever, job.Spec.Template.Spec.RestartPolicy)

	require.Len(t, job.Spec.Template.Spec.Containers, 1)
	c := job.Spec.Template.Spec.Containers[0]
	require.Equal(t, backupJobContainerName, c.Name)
	require.Equal(t, "ghcr.io/formancehq/ledger:v0.0.8", c.Image)

	require.Equal(t, "/bin/sh", c.Command[0])
	require.Equal(t, "-c", c.Command[1])
	shell := c.Command[2]
	require.Equal(t, []string{"ledger:WriteCluster", "ledger:ReadCluster"}, tokenScopes(t, shell))
	requireTokenScopesWithin(t, shell, rc5OperatorCredentialScopes)
	// Caller-supplied args are single-quoted by ledgerctlCommand to neutralize
	// shell metacharacters from CRD fields or Secret values.
	require.Contains(t, shell, "./ledgerctl 'store' 'backup'")
	require.Contains(t, shell, "'--sync'")
	require.Contains(t, shell, `--server "ledger-ledger.ledger-v3.svc.cluster.local:8888"`)
	require.Contains(t, shell, `--tls-ca-cert "$TLS_CA_CERT_FILE"`)
	require.Contains(t, shell, `auth generate-token --signing-key "$OPERATOR_SIGNING_KEY"`)
	require.Contains(t, shell, "'--driver' 's3'")
	require.Contains(t, shell, "'--s3-bucket' 'my-bucket'")
	require.Contains(t, shell, "'--s3-region' 'eu-west-1'")
	require.Contains(t, shell, "'--json'")

	// TLS volume must be present with the ledger-tls secret.
	require.Len(t, job.Spec.Template.Spec.Volumes, 2)
	require.Equal(t, "operator-credentials", job.Spec.Template.Spec.Volumes[0].Name)
	require.Equal(t, operatorCredentialsSecretName(operatorCredentialsName(ls)), job.Spec.Template.Spec.Volumes[0].Secret.SecretName)
	require.Equal(t, "tls-certs", job.Spec.Template.Spec.Volumes[1].Name)
	require.NotNil(t, job.Spec.Template.Spec.Volumes[1].Secret)
	require.Equal(t, "ledger-tls", job.Spec.Template.Spec.Volumes[1].Secret.SecretName)
	require.Len(t, c.VolumeMounts, 2)
	require.Equal(t, "/operator-credentials", c.VolumeMounts[0].MountPath)

	// TLS_CA_CERT_FILE env must point inside the mounted volume.
	envByName := func(name string) (corev1.EnvVar, bool) {
		for _, e := range c.Env {
			if e.Name == name {
				return e, true
			}
		}

		return corev1.EnvVar{}, false
	}
	tlsCA, ok := envByName("TLS_CA_CERT_FILE")
	require.True(t, ok)
	require.Equal(t, "/tls/ca.crt", tlsCA.Value)

	podName, ok := envByName("POD_NAME")
	require.True(t, ok)
	require.NotNil(t, podName.ValueFrom)

	podNs, ok := envByName("POD_NAMESPACE")
	require.True(t, ok)
	require.NotNil(t, podNs.ValueFrom)

	signingKey, ok := envByName("OPERATOR_SIGNING_KEY")
	require.True(t, ok, "operator signing key must be injected when auth is active")
	require.Equal(t, "/operator-credentials/seed.hex", signingKey.Value)
	keyID, ok := envByName("OPERATOR_SIGNING_KEY_ID")
	require.True(t, ok)
	require.NotNil(t, keyID.ValueFrom)
	require.NotNil(t, keyID.ValueFrom.SecretKeyRef)
	require.Equal(t, operatorCredentialsSecretName(operatorCredentialsName(ls)), keyID.ValueFrom.SecretKeyRef.Name)
}

func TestBuildBackupJob_DisabledTLS_NoClusterSecret(t *testing.T) {
	t.Parallel()

	ls := &ledgerv1alpha1.Cluster{
		ObjectMeta: metav1.ObjectMeta{Name: "ledger", Namespace: "ns"},
		Spec:       ledgerv1alpha1.ClusterSpec{Image: ledgerv1alpha1.ImageSpec{Repository: "r", Tag: "t"}},
	}
	backup := &ledgerv1alpha1.Backup{
		ObjectMeta: metav1.ObjectMeta{Name: "b", Namespace: "ns"},
		Spec:       ledgerv1alpha1.BackupSpec{Destination: ledgerv1alpha1.BackupDestination{Driver: "s3"}},
	}
	run := &ledgerv1alpha1.BackupRun{
		ObjectMeta: metav1.ObjectMeta{Name: "r", Namespace: "ns"},
		Spec:       ledgerv1alpha1.BackupRunSpec{},
	}

	job, err := buildBackupJob(run, backup, ls, tlsModeDisabled, "ledger:test")
	require.NoError(t, err)
	for _, e := range job.Spec.Template.Spec.Containers[0].Env {
		require.NotEqual(t, "CLUSTER_SECRET", e.Name,
			"CLUSTER_SECRET must not be injected when TLS is disabled — the operator deletes the Secret in that mode")
	}
}

func TestBuildBackupJob_Timeout(t *testing.T) {
	t.Parallel()

	ls := &ledgerv1alpha1.Cluster{
		ObjectMeta: metav1.ObjectMeta{Name: "ledger", Namespace: "ns"},
		Spec:       ledgerv1alpha1.ClusterSpec{Image: ledgerv1alpha1.ImageSpec{Repository: "r", Tag: "t"}},
	}
	run := &ledgerv1alpha1.BackupRun{
		ObjectMeta: metav1.ObjectMeta{Name: "r", Namespace: "ns"},
		Spec:       ledgerv1alpha1.BackupRunSpec{},
	}

	t.Run("explicit timeout is forwarded as --timeout", func(t *testing.T) {
		t.Parallel()
		backup := &ledgerv1alpha1.Backup{
			ObjectMeta: metav1.ObjectMeta{Name: "b", Namespace: "ns"},
			Spec: ledgerv1alpha1.BackupSpec{
				Destination: ledgerv1alpha1.BackupDestination{Driver: "s3"},
				Timeout:     &metav1.Duration{Duration: 30 * time.Minute},
			},
		}
		job, err := buildBackupJob(run, backup, ls, tlsModeDisabled, "ledger:test")
		require.NoError(t, err)
		require.Contains(t, job.Spec.Template.Spec.Containers[0].Command[2], "'--timeout' '30m0s'")
	})

	t.Run("missing timeout means no --timeout flag", func(t *testing.T) {
		t.Parallel()
		backup := &ledgerv1alpha1.Backup{
			ObjectMeta: metav1.ObjectMeta{Name: "b", Namespace: "ns"},
			Spec:       ledgerv1alpha1.BackupSpec{Destination: ledgerv1alpha1.BackupDestination{Driver: "s3"}},
		}
		job, err := buildBackupJob(run, backup, ls, tlsModeDisabled, "ledger:test")
		require.NoError(t, err)
		require.NotContains(t, job.Spec.Template.Spec.Containers[0].Command[2], "--timeout")
	})

	t.Run("zero timeout is omitted", func(t *testing.T) {
		t.Parallel()
		backup := &ledgerv1alpha1.Backup{
			ObjectMeta: metav1.ObjectMeta{Name: "b", Namespace: "ns"},
			Spec: ledgerv1alpha1.BackupSpec{
				Destination: ledgerv1alpha1.BackupDestination{Driver: "s3"},
				Timeout:     &metav1.Duration{Duration: 0},
			},
		}
		job, err := buildBackupJob(run, backup, ls, tlsModeDisabled, "ledger:test")
		require.NoError(t, err)
		require.NotContains(t, job.Spec.Template.Spec.Containers[0].Command[2], "--timeout")
	})
}

func TestNextBackupRunJobAction(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		conditions []batchv1.JobCondition
		action     backupRunJobAction
		message    string
	}{
		{
			name:   "no conditions",
			action: backupRunWaitForJob,
		},
		{
			name:       "complete",
			conditions: []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue, Message: "done"}},
			action:     backupRunRecoverJobResult,
		},
		{
			name:       "success criteria met",
			conditions: []batchv1.JobCondition{{Type: batchv1.JobSuccessCriteriaMet, Status: corev1.ConditionTrue}},
			action:     backupRunRecoverJobResult,
		},
		{
			name:       "failed",
			conditions: []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Reason: "BackoffLimitExceeded", Message: "too many attempts"}},
			action:     backupRunRecordJobFailure,
			message:    "BackoffLimitExceeded: too many attempts",
		},
		{
			name:       "false complete keeps waiting",
			conditions: []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionFalse}},
			action:     backupRunWaitForJob,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			action, message := nextBackupRunJobAction(&batchv1.Job{Status: batchv1.JobStatus{Conditions: tt.conditions}})
			require.Equal(t, tt.action, action)
			require.Equal(t, tt.message, message)
		})
	}
}

func TestParseBackupResult_Checkpoint(t *testing.T) {
	t.Parallel()

	logs := strings.Join([]string{
		"2026-06-05T10:00:00 INFO starting backup",
		"2026-06-05T10:00:01 INFO uploading files",
		`{"filesUploaded":42,"filesDeleted":3,"totalFiles":1500,"durationMs":12345,"lastLogSequence":987,"lastAuditSequence":654,"lastAppliedIndex":1000}`,
	}, "\n")

	var result checkpointResult
	require.NoError(t, parseBackupResult(logs, &result))
	require.Equal(t, uint32(42), result.FilesUploaded)
	require.Equal(t, uint32(3), result.FilesDeleted)
	require.Equal(t, uint32(1500), result.TotalFiles)
	require.Equal(t, int64(12345), result.DurationMs)
	require.Equal(t, uint64(987), result.LastLogSequence)
	require.Equal(t, uint64(1000), result.LastAppliedIndex)
}

func TestParseBackupResult_NoJSON(t *testing.T) {
	t.Parallel()

	logs := "INFO no json line here\nfail"
	var result checkpointResult
	require.Error(t, parseBackupResult(logs, &result))
}

// Regression: ledgerctl emits its --json output via json.MarshalIndent, so
// the summary spans multiple lines. The previous parser only matched a
// single-line "{…}" anchor, missed the multi-line object, and surfaced "no
// JSON summary found" even though the backup actually completed and pushed
// 2900+ objects to S3 (observed on eks-acme-dev-euw1-01).
func TestParseBackupResult_PrettyPrinted(t *testing.T) {
	t.Parallel()

	payload := `{
  "filesUploaded": 130,
  "filesDeleted": 45,
  "totalFiles": 2853,
  "durationMs": 386536,
  "lastLogSequence": 758348596,
  "lastAuditSequence": 363944,
  "lastAppliedIndex": 372123
}
`
	var result checkpointResult
	require.NoError(t, parseBackupResult(payload, &result))
	require.Equal(t, uint32(130), result.FilesUploaded)
	require.Equal(t, uint32(2853), result.TotalFiles)
	require.Equal(t, uint64(372123), result.LastAppliedIndex)
}

// A non-JSON preamble (e.g. a stray log line that landed before --json
// took effect on the fallback log path) must not block extraction.
func TestParseBackupResult_PrettyPrintedWithPreamble(t *testing.T) {
	t.Parallel()

	payload := `INFO some preamble that is not JSON
WARN another log line
{
  "filesUploaded": 7,
  "filesDeleted": 0,
  "totalFiles": 7,
  "durationMs": 1234,
  "lastLogSequence": 42,
  "lastAuditSequence": 0,
  "lastAppliedIndex": 100
}

`
	var result checkpointResult
	require.NoError(t, parseBackupResult(payload, &result))
	require.Equal(t, uint32(7), result.FilesUploaded)
}

func TestTerminatedMessage(t *testing.T) {
	t.Parallel()

	t.Run("returns State.Terminated.Message", func(t *testing.T) {
		t.Parallel()
		pod := &corev1.Pod{Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: backupJobContainerName,
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
					Message: `{"filesUploaded":1}`,
				}},
			}},
		}}
		require.Equal(t, `{"filesUploaded":1}`, terminatedMessage(pod))
	})

	t.Run("falls back to LastTerminationState", func(t *testing.T) {
		t.Parallel()
		pod := &corev1.Pod{Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: backupJobContainerName,
				LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
					Message: `{"filesUploaded":2}`,
				}},
			}},
		}}
		require.Equal(t, `{"filesUploaded":2}`, terminatedMessage(pod))
	})

	t.Run("ignores other container", func(t *testing.T) {
		t.Parallel()
		pod := &corev1.Pod{Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: "sidecar",
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
					Message: `{"oops":true}`,
				}},
			}},
		}}
		require.Empty(t, terminatedMessage(pod))
	})

	t.Run("empty when not terminated", func(t *testing.T) {
		t.Parallel()
		pod := &corev1.Pod{}
		require.Empty(t, terminatedMessage(pod))
	})
}

// Regression: the backup Job must declare terminationMessagePath AND pass
// --result-file=/dev/termination-log to ledgerctl. Both halves are required
// for the kubelet to surface the JSON summary on pod.status; dropping
// either side silently sends us back to log scraping.
func TestBuildBackupJob_DeclaresTerminationMessagePath(t *testing.T) {
	t.Parallel()

	ls := &ledgerv1alpha1.Cluster{
		ObjectMeta: metav1.ObjectMeta{Name: "ledger", Namespace: "ns"},
		Spec:       ledgerv1alpha1.ClusterSpec{Image: ledgerv1alpha1.ImageSpec{Repository: "r", Tag: "t"}},
	}
	backup := &ledgerv1alpha1.Backup{
		ObjectMeta: metav1.ObjectMeta{Name: "b", Namespace: "ns"},
		Spec:       ledgerv1alpha1.BackupSpec{Destination: ledgerv1alpha1.BackupDestination{Driver: "s3"}},
	}
	run := &ledgerv1alpha1.BackupRun{
		ObjectMeta: metav1.ObjectMeta{Name: "r", Namespace: "ns"},
		Spec:       ledgerv1alpha1.BackupRunSpec{},
	}

	job, err := buildBackupJob(run, backup, ls, tlsModeDisabled, "ledger:test")
	require.NoError(t, err)

	c := job.Spec.Template.Spec.Containers[0]
	require.Equal(t, corev1.TerminationMessagePathDefault, c.TerminationMessagePath)
	require.Equal(t, corev1.TerminationMessageFallbackToLogsOnError, c.TerminationMessagePolicy)

	require.Len(t, c.Command, 3)
	require.Equal(t, "/bin/sh", c.Command[0])
	require.Equal(t, "-c", c.Command[1])
	require.Contains(t, c.Command[2], "'--result-file' '"+corev1.TerminationMessagePathDefault+"'",
		"ledgerctl must mirror the JSON to terminationMessagePath; otherwise the kubelet never sees the result")
}
