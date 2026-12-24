package controller

import (
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

func kafkaFixture() (*ledgerv1alpha1.EventSink, *corev1.Secret) {
	sink := testEventSink()
	sink.Namespace = "test"
	sink.Spec.NATS = nil
	sink.Spec.Kafka = &ledgerv1alpha1.EventSinkKafkaSpec{
		Brokers: []string{"a:9093", "b:9093"}, Topic: "ledger", TLS: true, SASLMechanism: "PLAIN",
		CredentialsSecretRef: &ledgerv1alpha1.EventSinkCredentialsSecretRef{Name: "producer"},
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "producer", Namespace: "test", UID: "secret-uid", ResourceVersion: "123", Annotations: map[string]string{eventSinkSecretAnnotation: sink.Name}},
		Data:       map[string][]byte{"username": []byte("alice"), "password": []byte("private\n'secret")},
	}

	return sink, secret
}

func TestEventSinkKafkaRotation(t *testing.T) {
	t.Parallel()
	sink, secret := kafkaFixture()
	r := EventSinkReconciler{Client: fake.NewClientBuilder().WithObjects(secret).Build()}
	credentials, err := r.kafkaCredentials(t.Context(), sink)
	require.NoError(t, err)
	var calls []ledgerctlInvocation
	exec := func(i ledgerctlInvocation) (string, error) {
		calls = append(calls, i)

		return "", nil
	}
	action, err := reconcileSinkRuntime(sink, credentials, actualEventSink{}, false, exec)
	require.NoError(t, err)
	require.Equal(t, sinkActionAdded, action)
	require.Len(t, calls, 1)
	require.JSONEq(t, `{"username":"alice","password":"private\n'secret"}`, string(calls[0].Stdin))
	require.Equal(t, []string{"events", "add-sink", "--name", "primary", "--kafka-brokers", "a:9093,b:9093", "--kafka-topic=ledger", "--kafka-tls", "--kafka-sasl-mechanism", "PLAIN", "--kafka-sasl-credentials-stdin", "--format", "json", "--batch-size", "0", "--batch-delay-ms", "0", "--controller-id", "sink-uid"}, calls[0].Args)
	require.Equal(t, "secret-uid", sink.Status.CredentialsSecretUID)
	require.Equal(t, "123", sink.Status.CredentialsSecretResourceVersion)
	listed, err := parseActualEventSinks(`{"sinks":[{"name":"primary","controllerId":"sink-uid","kafka":{"brokers":["a:9093","b:9093"],"topic":"ledger","tls":true,"saslMechanism":"PLAIN","saslUsername":"alice","saslPassword":"(set)"}}]}`)
	require.NoError(t, err)
	actual := listed["primary"]
	action, err = reconcileSinkRuntime(sink, credentials, actual, true, exec)
	require.NoError(t, err)
	require.Equal(t, sinkActionSynced, action)
	require.Len(t, calls, 1)

	credentials.version = "124"
	action, err = reconcileSinkRuntime(sink, credentials, actual, true, exec)
	require.NoError(t, err)
	require.Equal(t, sinkActionRemoved, action)
	require.Equal(t, []string{"events", "remove-sink", "--name", "primary", "--controller-id", "sink-uid"}, calls[1].Args)
	require.Nil(t, calls[1].Stdin)
	require.Equal(t, "123", sink.Status.CredentialsSecretResourceVersion)
	sink.Status = ledgerv1alpha1.EventSinkStatus{}
	_, err = reconcileSinkRuntime(sink, credentials, actualEventSink{}, false, func(ledgerctlInvocation) (string, error) { return "", errors.New("response lost") })
	require.Error(t, err)
	require.Empty(t, sink.Status.CredentialsSecretResourceVersion)
	action, err = reconcileSinkRuntime(sink, credentials, actual, true, exec)
	require.NoError(t, err)
	require.Equal(t, sinkActionRemoved, action)
	action, err = reconcileSinkRuntime(sink, credentials, actualEventSink{}, false, exec)
	require.NoError(t, err)
	require.Equal(t, sinkActionAdded, action)
	require.Equal(t, "124", sink.Status.CredentialsSecretResourceVersion)
	credentials.uid = "replacement"
	require.False(t, credentials.matches(sink.Status))
}

func TestEventSinkKafkaSecretValidation(t *testing.T) {
	t.Parallel()
	for name, mutate := range map[string]func(*corev1.Secret){
		"wrong namespace":    func(s *corev1.Secret) { s.Namespace = "other" },
		"missing annotation": func(s *corev1.Secret) { s.Annotations = nil },
		"different sink":     func(s *corev1.Secret) { s.Annotations[eventSinkSecretAnnotation] = "another" },
		"empty password":     func(s *corev1.Secret) { s.Data["password"] = nil },
		"invalid username":   func(s *corev1.Secret) { s.Data["username"] = []byte{0xff} },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			sink, secret := kafkaFixture()
			mutate(secret)
			r := EventSinkReconciler{Client: fake.NewClientBuilder().WithObjects(secret).Build()}
			credentials, err := r.kafkaCredentials(t.Context(), sink)
			require.Error(t, err)
			require.NotContains(t, err.Error(), "private")
			require.NotContains(t, err.Error(), "alice")
			require.Empty(t, credentials)
		})
	}
}

func TestEventSinkKafkaWithoutAuthentication(t *testing.T) {
	t.Parallel()
	sink, _ := kafkaFixture()
	k := sink.Spec.Kafka
	k.TLS, k.SASLMechanism, k.CredentialsSecretRef = false, "", nil
	k.Topic = "--"
	desired := desiredEventSink(sink)
	require.Contains(t, addEventSinkArgs(desired), "--kafka-topic=--")
	args := strings.Join(addEventSinkArgs(desired), " ")
	require.NotContains(t, args, "--kafka-tls")
	require.NotContains(t, args, "--kafka-sasl")
	actual := actualEventSink{kind: "kafka", config: desired}
	require.True(t, eventSinksEqual(desired, actual))
	for _, change := range []func(*managedEventSink){
		func(c *managedEventSink) { c.brokers = []string{"new:9092"} },
		func(c *managedEventSink) { c.tls = true },
		func(c *managedEventSink) { c.mechanism = "PLAIN" },
		func(c *managedEventSink) { c.topic = "changed" },
	} {
		changed := desired
		change(&changed)
		require.False(t, eventSinksEqual(changed, actual))
	}
}
