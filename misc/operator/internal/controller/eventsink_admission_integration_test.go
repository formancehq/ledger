//go:build integration

package controller

import (
	"testing"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

func TestEventSinkAdmission(t *testing.T) {
	t.Parallel()

	nats := &ledgerv1alpha1.EventSinkNATSSpec{URL: "nats://nats:4222", Topic: "ledger.events"}
	kafka := &ledgerv1alpha1.EventSinkKafkaSpec{Brokers: []string{"kafka:9093"}, Topic: "ledger-events"}
	auth := kafka.DeepCopy()
	auth.TLS = true
	auth.SASLMechanism = "SCRAM-SHA-512"
	auth.CredentialsSecretRef = &ledgerv1alpha1.EventSinkCredentialsSecretRef{Name: "kafka-credentials"}
	withoutTLS := auth.DeepCopy()
	withoutTLS.TLS = false
	withoutSecret := auth.DeepCopy()
	withoutSecret.CredentialsSecretRef = nil
	withoutMechanism := auth.DeepCopy()
	withoutMechanism.SASLMechanism = ""
	invalidBroker := kafka.DeepCopy()
	invalidBroker.Brokers = []string{"user:password@broker:9093"}
	for _, tc := range []struct {
		name      string
		nats      *ledgerv1alpha1.EventSinkNATSSpec
		kafka     *ledgerv1alpha1.EventSinkKafkaSpec
		wantError string
	}{
		{"existing NATS", nats, nil, ""},
		{"Kafka", nil, kafka, ""},
		{"Kafka with SASL", nil, auth, ""},
		{"both destinations", nats, kafka, "exactly one of nats or kafka"},
		{"no destination", nil, nil, "exactly one of nats or kafka"},
		{"SASL without TLS", nil, withoutTLS, "SASL requires TLS"},
		{"mechanism alone", nil, withoutSecret, "saslMechanism and credentialsSecretRef must be set together"},
		{"Secret alone", nil, withoutMechanism, "saslMechanism and credentialsSecretRef must be set together"},
		{"embedded credentials", nil, invalidBroker, "spec.kafka.brokers[0]"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			sink := &ledgerv1alpha1.EventSink{
				ObjectMeta: metav1.ObjectMeta{Name: "analytics", Namespace: createTestNamespace(t)},
				Spec: ledgerv1alpha1.EventSinkSpec{
					ClusterRef: ledgerv1alpha1.EventSinkClusterRef{Name: "orders"},
					NATS:       tc.nats.DeepCopy(),
					Kafka:      tc.kafka.DeepCopy(),
				},
			}
			err := k8sClient.Create(ctx, sink)
			if tc.wantError == "" {
				require.NoError(t, err)
				require.Equal(t, "json", sink.Spec.Format)
				return
			}
			require.True(t, apierrors.IsInvalid(err), "admission error: %v", err)
			require.ErrorContains(t, err, tc.wantError)
		})
	}
}
