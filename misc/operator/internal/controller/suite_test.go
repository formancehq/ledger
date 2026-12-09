//go:build integration

package controller

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

var (
	testEnv   *envtest.Environment
	k8sClient client.Client
	ctx       context.Context
	cancel    context.CancelFunc
	nsCounter atomic.Int64
)

// testOperatorNamespace is the fixed namespace the Credentials
// reconciler treats as the operator's own — where every canonical seed
// Secret is created. Provisioned once in TestMain.
const testOperatorNamespace = "ledger-operator-system"

func TestMain(m *testing.M) {
	ctrl.SetLogger(zap.New(zap.UseDevMode(true)))

	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		panic(fmt.Sprintf("adding client-go scheme: %v", err))
	}
	if err := ledgerv1alpha1.AddToScheme(scheme); err != nil {
		panic(fmt.Sprintf("adding ledger scheme: %v", err))
	}

	testEnv = &envtest.Environment{
		CRDDirectoryPaths: []string{
			filepath.Join("..", "..", "config", "crd", "bases"),
		},
		Scheme: scheme,
	}

	cfg, err := testEnv.Start()
	if err != nil {
		panic(fmt.Sprintf("starting envtest: %v", err))
	}

	k8sClient, err = client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		panic(fmt.Sprintf("creating client: %v", err))
	}

	ctx, cancel = context.WithCancel(context.Background())

	if err := k8sClient.Create(ctx, &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: testOperatorNamespace},
	}); err != nil {
		panic(fmt.Sprintf("creating operator namespace: %v", err))
	}

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme: scheme,
		Metrics: metricsserver.Options{
			BindAddress: "0",
		},
	})
	if err != nil {
		panic(fmt.Sprintf("creating manager: %v", err))
	}

	if err := (&ClusterReconciler{
		APIReader: mgr.GetAPIReader(),
		Client:    mgr.GetClient(),
		Scheme:    mgr.GetScheme(),
		Recorder:  mgr.GetEventRecorderFor("cluster-controller"),
	}).SetupWithManager(mgr); err != nil {
		panic(fmt.Sprintf("setting up Cluster controller: %v", err))
	}

	if err := (&VolumeExpansionReconciler{
		Client:    mgr.GetClient(),
		APIReader: mgr.GetAPIReader(),
		Recorder:  mgr.GetEventRecorderFor("volume-expansion-controller"),
		ReadDiskUsage: func(context.Context, *ledgerv1alpha1.Cluster, string, string) (podDiskUsage, error) {
			walQuantity := resource.MustParse("5Gi")
			dataQuantity := resource.MustParse("100Gi")
			walTotal := uint64(walQuantity.Value())
			dataTotal := uint64(dataQuantity.Value())

			return podDiskUsage{
				WAL:  freshMeasuredVolume(walTotal/10, walTotal, time.Now()),
				Data: freshMeasuredVolume(dataTotal*8/10, dataTotal, time.Now()),
			}, nil
		},
	}).SetupWithManager(mgr); err != nil {
		panic(fmt.Sprintf("setting up VolumeExpansion controller: %v", err))
	}

	if err := (&CredentialsReconciler{
		Client:            mgr.GetClient(),
		Scheme:            mgr.GetScheme(),
		OperatorNamespace: testOperatorNamespace,
		APIReader:         mgr.GetAPIReader(),
	}).SetupWithManager(mgr); err != nil {
		panic(fmt.Sprintf("setting up Credentials controller: %v", err))
	}

	if err := (&BackupReconciler{
		APIReader: mgr.GetAPIReader(),
		Client:    mgr.GetClient(),
		Scheme:    mgr.GetScheme(),
	}).SetupWithManager(mgr); err != nil {
		panic(fmt.Sprintf("setting up Backup controller: %v", err))
	}

	// NOTE: BackupRunReconciler is intentionally NOT wired into envtest because
	// it would attempt to exec ledgerctl in non-existent pods. Tests in this suite
	// cover Backup → Run creation, scheduling, and retention. End-to-end Run
	// execution is covered by chainsaw e2e tests against a real cluster.

	go func() {
		if err := mgr.Start(ctx); err != nil {
			panic(fmt.Sprintf("running manager: %v", err))
		}
	}()

	code := m.Run()

	cancel()
	if err := testEnv.Stop(); err != nil {
		panic(fmt.Sprintf("stopping envtest: %v", err))
	}

	os.Exit(code)
}

// createTestNamespace creates a unique namespace for test isolation.
func createTestNamespace(t *testing.T) string {
	t.Helper()
	name := fmt.Sprintf("test-%d", nsCounter.Add(1))
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: name},
	}
	require.NoError(t, k8sClient.Create(ctx, ns))
	t.Cleanup(func() {
		_ = k8sClient.Delete(ctx, ns) //nolint:errcheck // best-effort cleanup
	})
	return name
}

// newCluster returns a minimal valid Cluster CR.
func newCluster(name, namespace string) *ledgerv1alpha1.Cluster {
	replicas := int32(3)
	return &ledgerv1alpha1.Cluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
		},
		Spec: ledgerv1alpha1.ClusterSpec{
			Replicas: &replicas,
		},
	}
}

// newCredentials returns a cluster-scoped Credentials with a label selector.
func newCredentials(name string, scopes []string, matchLabels map[string]string) *ledgerv1alpha1.Credentials {
	return &ledgerv1alpha1.Credentials{
		ObjectMeta: metav1.ObjectMeta{
			Name: name,
		},
		Spec: ledgerv1alpha1.CredentialsSpec{
			Scopes: scopes,
			Selector: metav1.LabelSelector{
				MatchLabels: matchLabels,
			},
		},
	}
}

// newCredentialsWithAdditional returns a cluster-scoped Credentials
// that distributes its Secret to the given additional namespaces (regardless of
// matched clusters). Useful for tests that only need a Secret to exist somewhere.
func newCredentialsWithAdditional(name string, scopes []string, matchLabels map[string]string, additional ...string) *ledgerv1alpha1.Credentials {
	credentials := newCredentials(name, scopes, matchLabels)
	credentials.Spec.AdditionalNamespaces = additional

	return credentials
}

// clusterUpdateBackoff bounds conflict retries for test-side Cluster updates.
// Right after Create, the Cluster controller writes the finalizer, the
// generated cluster ID and status in quick succession; on a loaded runner that
// burst outlasts retry.DefaultRetry (~50ms) and the test sees a Conflict
// instead of the admission result it asserts. The interval is fixed: a Cap on
// wait.Backoff zeroes the remaining steps once it is reached, which would end
// the retries long before the intended budget of about five seconds.
var clusterUpdateBackoff = wait.Backoff{Steps: 100, Duration: 50 * time.Millisecond, Factor: 1, Jitter: 0.1}

// updateCluster re-reads the Cluster and applies mutate until the update is
// not rejected by an optimistic-concurrency conflict. It returns the final
// error, including admission rejections, unchanged.
func updateCluster(key client.ObjectKey, mutate func(*ledgerv1alpha1.Cluster)) error {
	return updateClusterWith(ctx, k8sClient, key, mutate)
}

// updateClusterWith is updateCluster against an explicit client, so the retry
// loop can be exercised with injected conflicts.
func updateClusterWith(ctx context.Context, c client.Client, key client.ObjectKey, mutate func(*ledgerv1alpha1.Cluster)) error {
	return retry.RetryOnConflict(clusterUpdateBackoff, func() error {
		current := &ledgerv1alpha1.Cluster{}
		if err := c.Get(ctx, key, current); err != nil {
			return err
		}
		mutate(current)

		return c.Update(ctx, current)
	})
}

// requireEventually wraps require.Eventually with standard timeouts for envtest.
func requireEventually(t *testing.T, condition func() bool, msgAndArgs ...interface{}) {
	t.Helper()
	require.Eventually(t, condition, 10*time.Second, 250*time.Millisecond, msgAndArgs...)
}
