package controller

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

func TestEventSinkReconcileKafkaReceiptInvalidation(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cluster, sts := scaleDownOwnershipFixture()
	sts.Spec.Replicas = cluster.Spec.Replicas
	sts.Status.ReadyReplicas, sts.Status.UpdatedReplicas = 1, 1
	sink, a := kafkaFixture()
	sink.Namespace, a.Namespace = cluster.Namespace, cluster.Namespace
	sink.Spec.ClusterRef.Name = cluster.Name
	sink.Finalizers = []string{eventSinkFinalizer}
	sink.Status.CredentialsSecretUID = string(a.UID)
	sink.Status.CredentialsSecretResourceVersion = a.ResourceVersion
	meta.SetStatusCondition(&sink.Status.Conditions, metav1.Condition{Type: "Synced", Status: metav1.ConditionTrue, Reason: "Configured"})

	// Switching references preserves A's exact UID and resource version. Both
	// Secrets give the same masked list result, even after B has committed.
	b := a.DeepCopy()
	b.Name, b.UID, b.ResourceVersion = "rotated", "secret-b", "456"
	b.Data["password"] = []byte("rotated-password")
	writeErr := errors.New("receipt invalidation failed")
	ackErr := errors.New("writing B receipt failed")
	clears, acknowledgments := 0, 0
	kube := fake.NewClientBuilder().WithScheme(ownershipTestScheme(t)).
		WithObjects(cluster, sts, sink, a, b).WithStatusSubresource(sink).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, c client.Client, name string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				status := obj.(*ledgerv1alpha1.EventSink).Status
				require.Equal(t, "status", name)
				if status.CredentialsSecretUID == string(b.UID) {
					require.Equal(t, b.ResourceVersion, status.CredentialsSecretResourceVersion)
					acknowledgments++
					if acknowledgments == 1 {
						return ackErr
					}
				}
				if status.CredentialsSecretUID == "" && status.CredentialsSecretResourceVersion == "" {
					clears++
					if clears == 1 {
						return writeErr
					}
				}

				return c.SubResource(name).Update(ctx, obj, opts...)
			},
		}).Build()
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(sink)}
	read := func() *ledgerv1alpha1.EventSink {
		current := &ledgerv1alpha1.EventSink{}
		require.NoError(t, kube.Get(ctx, req.NamespacedName, current))

		return current
	}
	selectSecret := func(name string) {
		current := read()
		current.Spec.Kafka.CredentialsSecretRef.Name = name
		require.NoError(t, kube.Update(ctx, current))
	}

	const listed = `{"sinks":[{"name":"primary","controllerId":"sink-uid","kafka":{"brokers":["a:9093","b:9093"],"topic":"ledger","tls":true,"saslMechanism":"PLAIN","saslUsername":"alice","saslPassword":"(set)"}}]}`
	const absent = `{"sinks":[]}`
	reconcile := func(list, mutation string, stdin []byte, wantErr error, synced metav1.ConditionStatus) ledgerv1alpha1.EventSinkStatus {
		t.Helper()
		done := make(chan struct{})
		commands := make(chan string, 2)
		results := make(chan error, 2)
		config := ledgerctlExecServer(t, ownedPod(sts, 0), func(w http.ResponseWriter, r *http.Request) {
			cmd := strings.Join(r.URL.Query()["command"], " ")
			commands <- cmd
			if strings.Contains(cmd, "'events' 'list'") {
				results <- serveLedgerctlExecStreams(w, r, list, false, nil, done)

				return
			}
			results <- serveLedgerctlExecStreams(w, r, "", false, stdin, done)
		})
		clientset, err := kubernetes.NewForConfig(config)
		require.NoError(t, err)
		r := EventSinkReconciler{Client: kube, Config: config, Clientset: clientset}
		_, err = r.Reconcile(ctx, req)
		close(done)
		want := []string{"list"}
		if mutation != "" {
			want = append(want, mutation)
		}
		require.Len(t, commands, len(want))
		require.ErrorIs(t, err, wantErr)
		for _, command := range want {
			cmd := <-commands
			require.Contains(t, cmd, "'events' '"+command+"'")
			if command == "list" {
				require.Contains(t, cmd, "'--consistency' 'linearizable'")
			}
			select {
			case err := <-results:
				require.NoError(t, err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
		status := read().Status
		require.True(t, meta.IsStatusConditionPresentAndEqual(status.Conditions, "Synced", synced))

		return status
	}

	selectSecret(b.Name)
	reconcile(listed, "remove-sink", nil, nil, metav1.ConditionFalse)
	stale := reconcile(absent, "", nil, writeErr, metav1.ConditionFalse)
	require.Equal(t, string(a.UID), stale.CredentialsSecretUID)
	require.Equal(t, a.ResourceVersion, stale.CredentialsSecretResourceVersion)
	cleared := reconcile(absent, "", nil, nil, metav1.ConditionFalse)
	require.Equal(t, 2, clears)
	require.Empty(t, cleared.CredentialsSecretUID)
	require.Empty(t, cleared.CredentialsSecretResourceVersion)

	// Ledger accepted B, but persisting B's receipt failed. The next list shows B.
	unknown := reconcile(absent, "add-sink", []byte(`{"password":"rotated-password","username":"alice"}`), ackErr, metav1.ConditionFalse)
	require.Empty(t, unknown.CredentialsSecretUID)
	require.Empty(t, unknown.CredentialsSecretResourceVersion)
	selectSecret(a.Name)
	reconcile(listed, "remove-sink", nil, nil, metav1.ConditionFalse)
	reconcile(absent, "add-sink", []byte(`{"password":"private\n'secret","username":"alice"}`), nil, metav1.ConditionFalse)
	confirmed := reconcile(listed, "", nil, nil, metav1.ConditionTrue)
	require.Equal(t, 1, acknowledgments)
	require.Equal(t, string(a.UID), confirmed.CredentialsSecretUID)
	require.Equal(t, a.ResourceVersion, confirmed.CredentialsSecretResourceVersion)
}
