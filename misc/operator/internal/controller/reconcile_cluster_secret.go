package controller

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

const clusterSecretKey = "cluster-secret"
const backupCredentialsKeySecretDataKey = "backup-credentials-key" // #nosec G101 -- Kubernetes Secret data field name, not credential material.
const backupCredentialsKeyFingerprintAnnotation = "ledger.formance.com/backup-credentials-key-sha256"

// reconcileBackupCredentialsKey preserves one encryption key for the lifetime
// of the Cluster, including TLS transitions and ordinary pod restarts.
func (r *ClusterReconciler) reconcileBackupCredentialsKey(ctx context.Context, ledger *ledgerv1alpha1.Cluster) error {
	// Do not silently rotate a lost key already referenced by a live workload:
	// in-flight ciphertext in Raft could no longer be decrypted.
	existing := &corev1.Secret{}
	lookup := types.NamespacedName{Name: backupCredentialsKeySecretName(ledger.Name), Namespace: ledger.Namespace}
	fingerprint := ledger.Annotations[backupCredentialsKeyFingerprintAnnotation]
	secretExists := false
	if err := r.Get(ctx, lookup, existing); apierrors.IsNotFound(err) {
		if fingerprint != "" {
			return errors.New("backup credentials key Secret is missing for a cluster with a recorded key; restore the original Secret")
		}
		sts := &appsv1.StatefulSet{}
		if err := r.Get(ctx, types.NamespacedName{Name: resourceName(ledger.Name), Namespace: ledger.Namespace}, sts); err == nil {
			for _, container := range sts.Spec.Template.Spec.Containers {
				for _, env := range container.Env {
					if env.Name == "BACKUP_CREDENTIALS_KEY" && env.ValueFrom != nil && env.ValueFrom.SecretKeyRef != nil && env.ValueFrom.SecretKeyRef.Name == lookup.Name {
						return errors.New("backup credentials key Secret is missing while the StatefulSet references it; restore the original Secret")
					}
				}
			}
		} else if apierrors.IsNotFound(err) {
			// The StatefulSet can be temporarily absent during recreation while
			// its Pods or PVCs still hold Raft state sealed with the old key.
			name := resourceName(ledger.Name)
			pods := &corev1.PodList{}
			if err := r.storageAPIReader().List(ctx, pods, client.InNamespace(ledger.Namespace)); err != nil {
				return fmt.Errorf("listing Pods before creating backup credentials key: %w", err)
			}
			for _, pod := range pods.Items {
				if hasStatefulSetOrdinal(pod.Name, name) {
					return errors.New("backup credentials key Secret is missing while cluster Pods remain; restore the original Secret")
				}
			}
			claims := &corev1.PersistentVolumeClaimList{}
			if err := r.storageAPIReader().List(ctx, claims, client.InNamespace(ledger.Namespace)); err != nil {
				return fmt.Errorf("listing PVCs before creating backup credentials key: %w", err)
			}
			for _, claim := range claims.Items {
				if hasStatefulSetOrdinal(claim.Name, "wal-"+name) || hasStatefulSetOrdinal(claim.Name, "data-"+name) {
					return errors.New("backup credentials key Secret is missing while cluster PVCs remain; restore the original Secret")
				}
			}
		} else {
			return fmt.Errorf("checking StatefulSet before creating backup credentials key: %w", err)
		}
	} else if err != nil {
		return fmt.Errorf("reading backup credentials key Secret: %w", err)
	} else {
		secretExists = true
		if key := existing.Data[backupCredentialsKeySecretDataKey]; len(key) != 64 {
			return errors.New("backup credentials key Secret is missing or malformed; restore the original 64-character hex key")
		} else if decoded, err := hex.DecodeString(string(key)); err != nil || len(decoded) != 32 {
			return errors.New("backup credentials key Secret is malformed; restore the original 64-character hex key")
		}
	}
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
		Name: backupCredentialsKeySecretName(ledger.Name), Namespace: ledger.Namespace,
	}}
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, secret, func() error {
		secret.Labels = commonLabels(ledger)
		if secret.Data == nil {
			secret.Data = make(map[string][]byte)
		}
		if len(secret.Data[backupCredentialsKeySecretDataKey]) == 0 {
			if secretExists {
				return errors.New("backup credentials key disappeared during reconciliation; restore the original Secret")
			}
			key, err := generateRandomToken(32)
			if err != nil {
				return fmt.Errorf("generating backup credentials key: %w", err)
			}
			secret.Data[backupCredentialsKeySecretDataKey] = []byte(key)
		}
		if fingerprint != "" && backupCredentialsKeyFingerprint(secret) != fingerprint {
			return errors.New("backup credentials key Secret differs from the recorded key; restore the original Secret")
		}

		return setOwnedControllerReference(ledger, secret, r.Scheme, "Secret")
	})

	if err != nil || fingerprint != "" {
		return err
	}

	// Record the key before any workload can open retained storage. For an
	// existing Cluster without an annotation, adopt its current Secret. The
	// Cluster survives loss of its StatefulSet, Pods and Secret, while the
	// operator cannot inspect retained Raft state through Kubernetes.
	record := ledger.DeepCopy()
	if record.Annotations == nil {
		record.Annotations = make(map[string]string)
	}
	record.Annotations[backupCredentialsKeyFingerprintAnnotation] = backupCredentialsKeyFingerprint(secret)
	if err := r.Patch(ctx, record, client.MergeFromWithOptions(ledger, client.MergeFromWithOptimisticLock{})); err != nil {
		return fmt.Errorf("recording backup credentials key fingerprint: %w", err)
	}
	ledger.Annotations = record.Annotations
	ledger.ResourceVersion = record.ResourceVersion

	return nil
}

func backupCredentialsKeyFingerprint(secret *corev1.Secret) string {
	return fmt.Sprintf("%x", sha256.Sum256(secret.Data[backupCredentialsKeySecretDataKey]))
}

// reconcileClusterSecret ensures a Secret exists with a random cluster
// secret for inter-node authentication. The caller is expected to invoke
// this only when TLS is at least partially active (the secret is a static
// bearer token and must never be sent in plaintext); see
// shouldInjectClusterSecret.
//
// During a TLS toggle the operator orders things so that the secret
// appears at the same time the StatefulSet moves into the "optional" mode,
// and is symmetrically removed (via deleteClusterSecret) when TLS is
// turned off again.
func (r *ClusterReconciler) reconcileClusterSecret(ctx context.Context, ledger *ledgerv1alpha1.Cluster) error {
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      clusterSecretName(ledger.Name),
			Namespace: ledger.Namespace,
		},
	}

	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, secret, func() error {
		secret.Labels = commonLabels(ledger)

		// Only generate the secret value on creation; preserve it on updates.
		if secret.Data == nil {
			secret.Data = make(map[string][]byte)
		}
		if len(secret.Data[clusterSecretKey]) == 0 {
			token, err := generateRandomToken(32)
			if err != nil {
				return fmt.Errorf("generating cluster secret: %w", err)
			}
			secret.Data[clusterSecretKey] = []byte(token)
		}

		return setOwnedControllerReference(ledger, secret, r.Scheme, "Secret")
	})

	return err
}

// deleteClusterSecret removes the cluster-secret Secret if it exists. Used
// when TLS is turned off (mode=disabled): the secret is no longer needed
// and must not be left around for someone to harvest it from a plaintext
// cluster.
func (r *ClusterReconciler) deleteClusterSecret(ctx context.Context, ledger *ledgerv1alpha1.Cluster) error {
	secret := &corev1.Secret{}

	err := r.Get(ctx, types.NamespacedName{Name: clusterSecretName(ledger.Name), Namespace: ledger.Namespace}, secret)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}

		return err
	}
	if notControlledBy(secret, ledger) {
		// Never delete a Secret under the derived name that this Cluster
		// did not create.
		return nil
	}

	return deleteInspected(ctx, r.Client, secret)
}

// reconcileClusterSecretForTLSState converges the cluster-secret with the TLS
// mode the running StatefulSet is (or is converging) toward. It reads the EXISTING
// StatefulSet for TLS state and never mutates the pod template or triggers a
// rollout, so the CREATE/UPDATE side is safe to run even while the auth-keys
// fail-safe (EN-1487) holds the StatefulSet pass — a pod restarted during a long
// Credentials-non-distribution window must still find the Secret its (frozen)
// pod-template references via CLUSTER_SECRET SecretKeyRef.
//
// The two sides are deliberately ASYMMETRIC around the freeze (EN-1487):
//
//   - CREATE/UPDATE (TLS at least partially active) is always safe — keep the
//     Secret present while any StatefulSet references it — so it runs before the
//     AuthKeysPending gate.
//   - DELETE (TLS disabled) is NOT safe until the StatefulSet has dropped its
//     CLUSTER_SECRET SecretKeyRef. Deleting a Secret still referenced by a
//     StatefulSet we cannot update (frozen, or not yet rolled) would crash pods
//     restarted before the ref is gone. So deletion is gated behind mayDelete,
//     which the caller sets true only AFTER reconcileStatefulSet has run on the
//     non-pending path (targetTLS=disabled drops the ref there, see
//     reconcile_statefulset.go). While pending — or on the pre-gate pass — the
//     residual Secret is harmless (still validly referenced) and is cleaned up on
//     the next non-pending reconcile once the ref is gone.
func (r *ClusterReconciler) reconcileClusterSecretForTLSState(ctx context.Context, ledger *ledgerv1alpha1.Cluster, mayDelete bool) error {
	existingSTS, err := r.fetchExistingStatefulSet(ctx, ledger)
	if err != nil {
		return fmt.Errorf("fetching StatefulSet for TLS state: %w", err)
	}
	targetTLS := computeTargetTLSMode(
		desiredTLSMode(ledger),
		observedTLSMode(ledger, existingSTS),
		rolloutConverged(existingSTS),
	)

	// The secret is a static bearer token; it must never travel in plaintext, so it
	// exists only while TLS is at least partially active. During a TLS toggle the
	// operator orders things so the secret appears as the StatefulSet moves to
	// "optional" and is removed symmetrically when TLS is turned off.
	if shouldInjectClusterSecret(targetTLS) {
		if err := r.reconcileClusterSecret(ctx, ledger); err != nil {
			return fmt.Errorf("reconciling ClusterSecret: %w", err)
		}

		return nil
	}

	// TLS disabled: only delete once the StatefulSet has dropped the SecretKeyRef
	// (mayDelete). Skipping deletion otherwise leaves a harmless, still-referenced
	// Secret that the next non-pending reconcile removes.
	if !mayDelete {
		return nil
	}

	if err := r.deleteClusterSecret(ctx, ledger); err != nil {
		return fmt.Errorf("deleting ClusterSecret: %w", err)
	}

	return nil
}

// generateRandomToken returns a hex-encoded random token of the given byte length.
func generateRandomToken(n int) (string, error) {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}

	return hex.EncodeToString(b), nil
}
