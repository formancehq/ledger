package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"unicode"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/client"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

const (
	// backupJobContainerName is the single container running ledgerctl in the backup Job.
	backupJobContainerName = "ledgerctl"

	// backupJobLabelRun carries the owning BackupRun name so we can find
	// the Job and its pod from the reconciler.
	backupJobLabelRun = "ledger.formance.com/backup-run"
)

// checkpointResult holds the parsed JSON output from `ledgerctl store backup`.
type checkpointResult struct {
	FilesUploaded     uint32 `json:"filesUploaded"`
	FilesDeleted      uint32 `json:"filesDeleted"`
	OrphansDeleted    uint32 `json:"orphansDeleted"`
	TotalFiles        uint32 `json:"totalFiles"`
	DurationMs        int64  `json:"durationMs"`
	LastLogSequence   uint64 `json:"lastLogSequence"`
	LastAuditSequence uint64 `json:"lastAuditSequence"`
	LastAppliedIndex  uint64 `json:"lastAppliedIndex"`
}

// backupFlags builds the common ledgerctl flags for backup commands.
func backupFlags(dest *ledgerv1alpha1.BackupDestination) []string {
	args := []string{"--driver", dest.Driver}
	if dest.BucketID != "" {
		args = append(args, "--bucket-id", dest.BucketID)
	}

	if dest.Driver == "s3" && dest.S3 != nil {
		if dest.S3.Bucket != "" {
			args = append(args, "--s3-bucket", dest.S3.Bucket)
		}

		if dest.S3.Region != "" {
			args = append(args, "--s3-region", dest.S3.Region)
		}

		if dest.S3.Endpoint != "" {
			args = append(args, "--s3-endpoint", dest.S3.Endpoint)
		}
	}
	if dest.Driver == "azure" && dest.Azure != nil {
		args = append(args, "--azure-account-name", dest.Azure.AccountName, "--azure-container", dest.Azure.Container)
		if dest.Azure.Endpoint != "" {
			args = append(args, "--azure-endpoint", dest.Azure.Endpoint)
		}
	}

	return args
}

// backupServerAddr is the host:port a backup Job dials. The Cluster
// Service routes to any pod; the leader proxies the backup internally so we
// don't need to target a specific pod. Using the cluster-internal service
// DNS keeps the TLS SNI inside the server certificate's SAN coverage.
func backupServerAddr(ls *ledgerv1alpha1.Cluster) string {
	port := ls.Spec.GrpcPort
	if port == 0 {
		port = 8888
	}

	return fmt.Sprintf("%s.%s.svc.cluster.local:%d", resourceName(ls.Name), ls.Namespace, port)
}

// errClusterServiceAbsent signals that the Cluster has no ClusterIP Service
// yet, so a backup Job has nothing of this Cluster's to dial.
var errClusterServiceAbsent = errors.New("cluster Service does not exist")

// requireClusterService checks that the ClusterIP Service backupServerAddr
// dials exists and is controlled by the Cluster. It returns
// errClusterServiceAbsent when it does not exist and errResourceNameConflict
// when it is not controlled by the Cluster (no controller reference, or
// another one).
func requireClusterService(ctx context.Context, c client.Reader, ls *ledgerv1alpha1.Cluster) error {
	svc := &corev1.Service{}
	key := types.NamespacedName{Name: resourceName(ls.Name), Namespace: ls.Namespace}
	if err := c.Get(ctx, key, svc); err != nil {
		if apierrors.IsNotFound(err) {
			return fmt.Errorf("%w: %s", errClusterServiceAbsent, key)
		}

		return fmt.Errorf("getting Service %s: %w", key, err)
	}
	if notControlledBy(svc, ls) {
		return nameConflictError("Service", svc, ls)
	}

	return nil
}

// backupJobName returns the Job name for a given BackupRun.
func backupJobName(run *ledgerv1alpha1.BackupRun) string {
	return prefixedName(run.Name)
}

// buildBackupJob renders the desired batchv1.Job for a BackupRun. The
// Job runs `ledgerctl store backup` in a one-shot
// pod that connects to the Cluster over its cluster DNS.
//
// tlsMode mirrors the running pod's TLS_MODE so the Job's ledgerctl negotiates
// the same transport. Pre-existing volumes/secrets from the ledger StatefulSet
// are reused (TLS secret, operator Credentials); the Job uses the same
// ServiceAccount. Ambient S3 authentication is resolved on the Ledger server,
// which performs the upload.
//
// The caller is expected to set the owner reference on the returned Job
// (BackupRun → Job) for cascade deletion.
func buildBackupJob(
	run *ledgerv1alpha1.BackupRun,
	backup *ledgerv1alpha1.Backup,
	ls *ledgerv1alpha1.Cluster,
	tlsMode string,
	ledgerImage string,
) (*batchv1.Job, error) {
	// BackupRun completion is tied to the Job's terminal result. Keep the
	// operator in polling mode while the interactive CLI defaults to async.
	args := []string{"store", "backup", "--sync"}
	args = append(args, backupFlags(&backup.Spec.Destination)...)
	args = append(args, "--json")
	// Mirror the JSON result to /dev/termination-log so the kubelet surfaces
	// it on ContainerStatus.State.Terminated.Message (≤4 KiB, structured) —
	// the operator reads it back from pod.status rather than scraping
	// merged stdout+stderr. --result-file is a generic ledgerctl flag; the
	// Kubernetes-specific path lives only here.
	args = append(args, "--result-file", corev1.TerminationMessagePathDefault)
	if backup.Spec.Timeout != nil && backup.Spec.Timeout.Duration > 0 {
		args = append(args, "--timeout", backup.Spec.Timeout.Duration.String())
	}
	// --sync starts the backup, then reads its status until completion.
	cmd, err := ledgerctlCommand(backupServerAddr(ls), tlsMode, ledgerctlInvocation{
		Args:   args,
		Scopes: []string{"ledger:WriteCluster", "ledger:ReadCluster"},
	})
	if err != nil {
		return nil, err
	}

	env := []corev1.EnvVar{
		{Name: "POD_NAME", ValueFrom: &corev1.EnvVarSource{
			FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"},
		}},
		{Name: "POD_NAMESPACE", ValueFrom: &corev1.EnvVarSource{
			FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.namespace"},
		}},
	}

	// ledgerctl binds these environment variables to its storage flags before
	// building the backup RPC. Keep credentials out of shell text and argv;
	// kubelet resolves the references without the operator reading Secret data.
	if ref := backup.Spec.Destination.S3AccessKeyIDFrom; ref != nil && backup.Spec.Destination.Driver == "s3" {
		env = append(env, secretKeyEnv("S3_ACCESS_KEY_ID", ref.Name, ref.Key))
	}
	if ref := backup.Spec.Destination.S3SecretAccessKeyFrom; ref != nil && backup.Spec.Destination.Driver == "s3" {
		env = append(env, secretKeyEnv("S3_SECRET_ACCESS_KEY", ref.Name, ref.Key))
	}
	if ref := backup.Spec.Destination.AzureAccountKeyFrom; ref != nil && backup.Spec.Destination.Driver == "azure" {
		env = append(env, secretKeyEnv("LEDGERCTL_AZURE_ACCOUNT_KEY", ref.Name, ref.Key))
	}

	var (
		volumes []corev1.Volume
		mounts  []corev1.VolumeMount
	)

	if tlsMode == tlsModeRequired || tlsMode == tlsModeOptional {
		if ls.Spec.Auth != nil && ls.Spec.Auth.Enabled != nil && *ls.Spec.Auth.Enabled {
			credentialsName := operatorCredentialsName(ls)
			volumes = append(volumes, corev1.Volume{
				Name: "operator-credentials",
				VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{
					SecretName: operatorCredentialsSecretName(credentialsName),
				}},
			})
			mounts = append(mounts, corev1.VolumeMount{
				Name: "operator-credentials", MountPath: "/operator-credentials", ReadOnly: true,
			})
			env = append(env,
				strEnv("OPERATOR_SIGNING_KEY", "/operator-credentials/seed.hex"),
				secretKeyEnv("OPERATOR_SIGNING_KEY_ID", operatorCredentialsSecretName(credentialsName), "key-id"),
			)
		}

		if ls.Spec.TLS != nil && ls.Spec.TLS.SecretName != "" {
			volumes = append(volumes, corev1.Volume{
				Name: "tls-certs",
				VolumeSource: corev1.VolumeSource{
					Secret: &corev1.SecretVolumeSource{SecretName: ls.Spec.TLS.SecretName},
				},
			})
			mounts = append(mounts, corev1.VolumeMount{
				Name:      "tls-certs",
				MountPath: "/tls",
				ReadOnly:  true,
			})

			if ls.Spec.TLS.CASecretKey != "" {
				env = append(env, corev1.EnvVar{
					Name:  "TLS_CA_CERT_FILE",
					Value: "/tls/" + ls.Spec.TLS.CASecretKey,
				})
			}
		}
	}

	labels := map[string]string{
		ledgerv1alpha1.LabelBackup: backup.Name,
		backupJobLabelRun:          run.Name,
	}

	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      backupJobName(run),
			Namespace: run.Namespace,
			Labels:    labels,
		},
		Spec: batchv1.JobSpec{
			BackoffLimit: new(int32),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec: corev1.PodSpec{
					ServiceAccountName: serviceAccountName(ls),
					RestartPolicy:      corev1.RestartPolicyNever,
					Containers: []corev1.Container{{
						Name:         backupJobContainerName,
						Image:        ledgerImage,
						Command:      cmd,
						Env:          env,
						VolumeMounts: mounts,
						// ledgerctl mirrors its --json summary into
						// /dev/termination-log; the kubelet then surfaces it
						// on ContainerStatus.State.Terminated.Message. We
						// read that field first (see applyJobResult) to skip
						// the merged stdout+stderr scrape entirely.
						// FallbackToLogsOnError keeps the existing log-based
						// path usable when the container exits before
						// writing the message (e.g. early crash).
						TerminationMessagePath:   corev1.TerminationMessagePathDefault,
						TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
					}},
					Volumes:          volumes,
					ImagePullSecrets: ls.Spec.ImagePullSecrets,
					NodeSelector:     ls.Spec.NodeSelector,
					Tolerations:      ls.Spec.Tolerations,
				},
			},
		},
	}

	return job, nil
}

// backupRunJobAction is a decision from the owned Job's current conditions.
// It is derived on each reconcile, never persisted as a BackupRun phase.
type backupRunJobAction uint8

const (
	backupRunWaitForJob backupRunJobAction = iota
	backupRunRecordJobFailure
	backupRunRecoverJobResult
)

func nextBackupRunJobAction(job *batchv1.Job) (backupRunJobAction, string) {
	for _, c := range job.Status.Conditions {
		if c.Status != corev1.ConditionTrue {
			continue
		}

		switch c.Type {
		case batchv1.JobComplete, batchv1.JobSuccessCriteriaMet:
			return backupRunRecoverJobResult, ""
		case batchv1.JobFailed:
			msg := c.Message
			if c.Reason != "" {
				msg = c.Reason + ": " + msg
			}

			return backupRunRecordJobFailure, msg
		}
	}

	return backupRunWaitForJob, ""
}

// fetchJobResultPayload returns the bytes the operator should hand to
// parseBackupResult to extract the ledgerctl --json summary.
//
// Preferred source is ContainerStatus.State.Terminated.Message, populated by
// the kubelet from the container's terminationMessagePath when ledgerctl
// mirrors its summary into /dev/termination-log. That gives us a bounded
// (≤4 KiB), purely structured payload — no log scraping needed.
//
// If the field is empty (older ledgerctl, container died early, ...) we fall
// back to streaming the pod logs and let parseBackupResult find the JSON
// suffix in the merged stdout+stderr.
func fetchJobResultPayload(ctx context.Context, clientset kubernetes.Interface, namespace, jobName string) (string, error) {
	pod, err := mostRecentJobPod(ctx, clientset, namespace, jobName)
	if err != nil {
		return "", err
	}

	if msg := terminatedMessage(pod); msg != "" {
		return msg, nil
	}

	return fetchPodLogs(ctx, clientset, namespace, pod.Name)
}

// terminatedMessage returns the kubelet-populated terminated message of the
// backup container if it exited cleanly (in either State.Terminated or
// LastTerminationState — the latter covers retried pods). Empty string when
// no terminated container has produced a message yet.
func terminatedMessage(pod *corev1.Pod) string {
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name != backupJobContainerName {
			continue
		}

		if cs.State.Terminated != nil && cs.State.Terminated.Message != "" {
			return cs.State.Terminated.Message
		}

		if cs.LastTerminationState.Terminated != nil && cs.LastTerminationState.Terminated.Message != "" {
			return cs.LastTerminationState.Terminated.Message
		}
	}

	return ""
}

// mostRecentJobPod returns the most recently created pod owned by the named
// Job. Job pods are labeled by the Job controller; the canonical label changed
// names between Kubernetes versions so the lookup tries the modern label
// first and falls back to the legacy one.
func mostRecentJobPod(ctx context.Context, clientset kubernetes.Interface, namespace, jobName string) (*corev1.Pod, error) {
	pods, err := clientset.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{
		LabelSelector: "batch.kubernetes.io/job-name=" + jobName,
	})
	if err != nil {
		return nil, fmt.Errorf("listing pods for Job %q: %w", jobName, err)
	}

	if len(pods.Items) == 0 {
		// Fallback to the legacy label selector for older Kubernetes versions.
		pods, err = clientset.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{
			LabelSelector: "job-name=" + jobName,
		})
		if err != nil {
			return nil, fmt.Errorf("listing pods (legacy label) for Job %q: %w", jobName, err)
		}
	}

	if len(pods.Items) == 0 {
		return nil, fmt.Errorf("no pod found for Job %q", jobName)
	}

	// Pick the most recent pod by CreationTimestamp.
	target := &pods.Items[0]
	for i := range pods.Items[1:] {
		if pods.Items[i+1].CreationTimestamp.After(target.CreationTimestamp.Time) {
			target = &pods.Items[i+1]
		}
	}

	return target, nil
}

// fetchPodLogs streams the container's merged stdout+stderr log for the
// named pod and returns it as a string. Used as a fallback when
// terminationMessage is not available.
func fetchPodLogs(ctx context.Context, clientset kubernetes.Interface, namespace, podName string) (string, error) {
	req := clientset.CoreV1().Pods(namespace).GetLogs(podName, &corev1.PodLogOptions{
		Container: backupJobContainerName,
	})

	stream, err := req.Stream(ctx)
	if err != nil {
		return "", fmt.Errorf("opening logs for pod %q: %w", podName, err)
	}
	defer func() {
		_ = stream.Close()
	}()

	data, err := io.ReadAll(stream)
	if err != nil {
		return "", fmt.Errorf("reading logs for pod %q: %w", podName, err)
	}

	return string(data), nil
}

// parseBackupResult extracts the JSON summary from a payload produced by
// `ledgerctl --json` and unmarshals it into a checkpoint result.
//
// The payload is typically the kubelet-captured terminationMessage (a
// standalone JSON object), but may also be the merged stdout+stderr log
// stream when we fall back from the structured field. In both cases the
// summary is the last JSON object in the payload — scan candidate "{"
// anchors from right to left and unmarshal from the first one whose suffix
// parses cleanly. This handles both compact and pretty-printed JSON
// (ledgerctl uses json.MarshalIndent) and tolerates any non-JSON preamble.
func parseBackupResult(payload string, out any) error {
	trimmed := strings.TrimRightFunc(payload, unicode.IsSpace)

	for end := len(trimmed); end > 0; {
		idx := strings.LastIndex(trimmed[:end], "{")
		if idx < 0 {
			break
		}

		candidate := trimmed[idx:]
		if err := json.Unmarshal([]byte(candidate), out); err == nil {
			return nil
		}

		end = idx
	}

	return errors.New("no JSON summary found in backup output")
}
